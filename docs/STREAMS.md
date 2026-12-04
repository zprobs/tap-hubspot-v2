# Streams: tap-hubspot (v1) to tap-hubspot-v2

Every stream [tap-hubspot](https://github.com/singer-io/tap-hubspot) emits, and
what tap-hubspot-v2 emits for it. Where the Webhooks Journal carries the data,
v2 reads it from the journal. Where it doesn't yet, v2 polls the same REST
endpoint v1 uses, with v1's schema and key, so the warehouse columns line up.

Each stream's source is declared once, in `tap_hubspot_v2/sources.py`. When the
journal gains coverage for a REST stream, moving it is a change to its entry
there (plus the journal handling for its events).

| v1 stream | v2 stream | Source | Endpoint | Replication | Key | Notes |
|---|---|---|---|---|---|---|
| `contacts` | `contacts` | Journal | OBJECT `0-1` | LOG_BASED | `id` | Flat columns, partial records (see CONTRACT.md). v1's key is `id` too. |
| `companies` | `companies` | Journal | OBJECT `0-2` | LOG_BASED | `id` | v1 keys on `companyId`. |
| `deals` | `deals` | Journal | OBJECT `0-3` | LOG_BASED | `id` | v1 keys on `dealId`. |
| `tickets` | `tickets` | Journal | OBJECT `0-5` | LOG_BASED | `id` | |
| custom objects | one per custom object | Journal | OBJECT `2-*` | LOG_BASED | `id` | A name that collides with a standard stream becomes `custom_object_<name>`. |
| `engagements` | `notes`, `calls`, `emails`, `meetings`, `tasks`, `communications`, `postal_mail` | Journal | OBJECT `0-46`, `0-48`, `0-49`, `0-47`, `0-27`, `0-18`, `0-116` | LOG_BASED | `id` | See [Engagements](#engagements). |
| `contacts_by_company` | `associations` | Journal | ASSOCIATION | LOG_BASED | `from_object_type_id`, `from_object_id`, `to_object_type_id`, `to_object_id`, `association_type_id` | See [contacts_by_company](#contacts_by_company). |
| `list_memberships` | `list_memberships` | Journal | LIST_MEMBERSHIP (gated) | LOG_BASED | `list_id`, `object_type_id`, `object_id` | Opt-in. Needs `crm.lists.read`. See [list_memberships](#list_memberships). |
| `owners` | `owners` | REST | `GET /crm/v3/owners` (active, then `archived=true`) | FULL_TABLE | `id` | Archived owners get `_sdc_deleted_at`. |
| `deal_pipelines` | `deal_pipelines` | REST | `GET /crm/v3/pipelines/deals` | FULL_TABLE | `id` | v1 reads `/deals/v1/pipelines` and keys on `pipelineId`. |
| — | `ticket_pipelines` | REST | `GET /crm/v3/pipelines/tickets` | FULL_TABLE | `id` | v2 only. |
| `forms` | `forms` | REST | `GET /forms/v2/forms` | FULL_TABLE | `guid` | Opt-in. Needs `forms`. |
| `workflows` | `workflows` | REST | `GET /automation/v3/workflows` | FULL_TABLE | `id` | Opt-in. Needs `automation` (the API asks for `workflows-read`). |
| `campaigns` | `campaigns` | REST | `GET /email/public/v1/campaigns/by-id` (`limit=500`, `offset`), then `GET /email/public/v1/campaigns/{id}` each | FULL_TABLE | `id` | Opt-in. Needs the legacy email scope (see below). No timestamp of its own, so stamped with the read's start. |
| `contact_lists` | `contact_lists` | REST | `POST /crm/v3/lists/search` (`count=250`, `offset`) | FULL_TABLE | `listId` | Opt-in. Needs `crm.lists.read`. See [contact_lists](#contact_lists). |
| `email_events` | `email_events` | REST | `GET /email/public/v1/events` (`startTimestamp`, `endTimestamp`, `limit=1000`, `offset`) | INCREMENTAL | `id` | Opt-in. Needs the legacy email scope. Can be very large. |
| `subscription_changes` | `subscription_changes` | REST | `GET /email/public/v1/subscriptions/timeline` (same paging) | INCREMENTAL | `timestamp`, `portalId`, `recipient` | Opt-in. Needs the legacy email scope. |
| `form_submissions` | `form_submissions` | REST | `GET /form-integrations/v1/submissions/forms/{guid}` (`limit=50`, `after`) for each form in `GET /forms/v2/forms` | INCREMENTAL | `conversionId` | Opt-in. Needs `forms`. Each record carries `formId`. |

The opt-in streams are not selected by default, because they need scopes
beyond the CRM ones. For the three `/email/public/v1` endpoints, HubSpot answers
an app without the scope with "The scope needed for this API call isn't
available for public use" (seen live, 2026-12-03): an app that already holds it,
as Stitch's does, can read them, but a new public app may not be granted it. A selected stream the app's scopes refuse is reported
unavailable in the run summary with a WARNING, and the stream is tried again
once `rest_poll_interval_seconds` has passed. The run still exits 0 when
another selected stream was read; it exits non-zero only when none was, or
when an object stream's baseline couldn't get a bulk snapshot (see
[CONTRACT.md](CONTRACT.md#run-modes)).

The CRM object streams are baselined only with a bulk snapshot, at most 2 per
object type per portal per day. A baseline that can't get one fails the run,
while the stream's journal changes are still emitted, and asks again later (see
[CONTRACT.md](CONTRACT.md#a-baseline-without-a-bulk-snapshot)).

Sensitive and highly sensitive properties, which tap-hubspot doesn't emit, are
columns of the CRM object streams that are not selected by default. A selected
one is read through CRM v3 and needs the type's sensitive-data read scopes (see
[CONTRACT.md](CONTRACT.md#sensitive-columns)); without them it stays empty and
the stream is still read.

## How the REST streams are read

Every REST record is a full record (`_hs_full_record: true`) with
`_hs_action: REST` and the metadata columns in [CONTRACT.md](CONTRACT.md).
`_hs_occurred_at` is the row's own timestamp where it has one (`updatedAt`,
`created`, `timestamp`, `submittedAt`), and otherwise the time the read began.
As in v1, epoch milliseconds in a date-time column become ISO-8601, and a
number in a string column becomes a string. A row without its key is left out
and counted in the run summary as `rest_rows_without_key`.

**FULL_TABLE** streams are read in full each time they are due, under a new
table version, then `ACTIVATE_VERSION`, so a row the read no longer lists is
swept. A bounded run doesn't start one once `max_run_seconds` has passed, and
one that is running stops between requests (pages, or `campaigns`' per-campaign
reads) when it passes: the rows it read are emitted without `ACTIVATE_VERSION`,
so nothing is swept, and the stream stays due, so the next run reads it in
full. The run summary notes `rest_reads_stopped_at_max_run_seconds`.

**INCREMENTAL** streams are append-only. Each keeps a cursor in STATE
(`bookmarks.<stream>.cursor`): everything before it has been emitted. The first
read starts at the `start_date` config key, which is required when one of these
streams is selected.

* `email_events` and `subscription_changes` are read in windows of a day, as
  v1 reads them, up to 15 minutes before the read, so an event the API lists a
  little late is not skipped. A window that is being paged keeps its end and
  offset in STATE, so a stopped run resumes mid-window.
* `form_submissions` reads every form's submissions, in guid order, keeping
  those submitted at or after the cursor, as v1 does. STATE keeps the form and
  page a stopped poll reached. Once every form is read, the cursor moves to when
  the poll began.

An incremental stream reads at most 10 pages at a time and writes STATE after
every page. A bounded run reads them once the journal is caught up, with a
journal read between each 10 pages, and stops at `max_run_seconds`. A large
`email_events` backlog therefore never keeps the journal unread, whose offset
expires after 3 days. A stream that is caught up waits `rest_poll_interval_seconds`
before it is read again. One that isn't caught up stays due on the next run.

### contact_lists

The list search pages no further than offset 10,000. When the read reaches that
limit, the lists are read again newest first, as v1 does on a first sync. The
read is complete when either pass reaches the end, or the two together find the
search's `total`. An incomplete read emits what it found under the new version
but no `ACTIVATE_VERSION`, because the rows it missed can't be told from deleted
ones. The run summary notes `rest_reads_not_swept`.

### list_memberships

`list_memberships` is a journal stream, but the journal has no list-membership
snapshot yet (a journal-native one is planned). So when a baseline is owed (the
first run, a reselect, a rewritten LIST_MEMBERSHIP subscription, or an expired
offset), the tap reads every list from `POST /crm/v3/lists/search`, as
`contact_lists` does, then each list's members from
`GET /crm/v3/lists/{listId}/memberships` (`limit=250`, `after`). v1 reads the
same endpoints. The rows are emitted under a new table version with the journal
stream's key, 10 pages at a time between journal batches, and
`ACTIVATE_VERSION` follows once every list was read. The rest of the time the
stream reads only the journal. See CONTRACT.md for the details.

## Engagements

v1's `engagements` stream reads the legacy `/engagements/v1/engagements/modified/after`
endpoint. Its `engagement.type` takes the values of HubSpot's `EngagementType`.
v2 has no `engagements` stream, because the journal's subscriptions API rejects
the legacy engagement type (`0-4`). Each type maps to a CRM object stream:

| v1 `engagement.type` | v2 stream | Object type | Tells the subtypes apart |
|---|---|---|---|
| `NOTE` | `notes` | `0-46` | |
| `CALL` | `calls` | `0-48` | |
| `MEETING` | `meetings` | `0-47` | |
| `TASK` | `tasks` | `0-27` | |
| `EMAIL`, `INCOMING_EMAIL`, `FORWARDED_EMAIL`, `DRAFT_EMAIL` | `emails` | `0-49` | `hs_email_direction` |
| `SMS`, `WHATS_APP`, `LINKEDIN_MESSAGE`, `CUSTOM_CHANNEL_CONVERSATION` | `communications` | `0-18` | `hs_communication_channel_type` |
| `POSTAL_MAIL` | `postal_mail` | `0-116` | |
| `PUBLISHING_TASK` | none | `0-50` | Not covered |
| `CONVERSATION_SESSION` | none | `0-51` | Not covered |

v1's record nests `engagement`, `associations`, `attachments` and `metadata`.
v2's are flat, one column per property, and associations are rows in
`associations`.

## contacts_by_company

v1's `contacts_by_company` emits one row per (company, contact) pair from
`POST /crm/v3/associations/company/contact/batch/read`. In v2 those pairs are
`associations` rows with `from_object_type_id: 0-2` and `to_object_type_id: 0-1`
(and the reverse direction as its own rows), with `association_type_id` and
`association_category` besides. Select `associations` along with `companies`
and `contacts`.
