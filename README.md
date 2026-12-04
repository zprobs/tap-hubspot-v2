# tap-hubspot-v2

A [Singer](https://www.singer.io) tap that reads HubSpot CRM changes from the
[Webhooks Journal](https://developers.hubspot.com/docs/api-reference/latest/webhooks-journal/guide)
as change data capture, and emits them as **partial records**: each record
carries only what changed.

Because records are partial, this tap needs a target that **merges** records
column by column instead of replacing whole rows. [docs/CONTRACT.md](docs/CONTRACT.md)
is the contract between the tap and such a target, and
[tools/reference_target](tools/reference_target) is a small SQLite
implementation of it that serves as its executable specification.

## How it differs from tap-hubspot

| | [tap-hubspot](https://github.com/singer-io/tap-hubspot) | tap-hubspot journal mode ([#314](https://github.com/singer-io/tap-hubspot/pull/314)) | tap-hubspot-v2 |
|---|---|---|---|
| Finds changes by | polling each CRM endpoint by modified date | reading the journal | reading the journal |
| Reads each changed record from | the CRM API | the CRM API, as polling does | the journal event itself |
| Emits | full records | full records, identical to polling | partial records (only changed columns) |
| Deletes, merges, restores | not for every stream | not emitted, as polling (archived tickets aside) | yes, as `_sdc_deleted_at` and `_hs_merged_into` |
| Target | any | any | one that merges (see [docs/CONTRACT.md](docs/CONTRACT.md)) |
| CRM API calls per change | one or more | one or more (batched) | none, except to read selected sensitive columns; CRM reads otherwise only for baselines and gap recovery |

Every journal event becomes its own record, carrying its own `_hs_occurred_at`,
and the records of a batch are emitted in `occurredAt` order. The tap doesn't
merge a batch's events for the same row: a retried old event merged with a
newer one would get the newer timestamp and overwrite fresher values in the
target. The target's timestamp rule orders them instead. The tap only drops
exact duplicates (the journal delivers at least once), and a GDPR deletion
keeps that contact's other records in the same batch from being emitted.

Journal mode keeps the record shape of tap-hubspot, so it is a drop-in change
for existing connections. tap-hubspot-v2 changes the record shape to get rid of
the CRM reads: a change is emitted straight from the journal event.

Do not point tap-hubspot's journal mode and this tap at the same portal with the
same app. A subscription is kept per app, portal and type, so each would keep
rewriting the other's.

## Install

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e .
```

Python 3.9 or later.

## HubSpot app and scopes

The tap runs as a HubSpot app installed on the portal it reads.

**Install (OAuth) scopes**, for the CRM REST calls (discovery, archived
records and association re-reads after a gap, and the REST streams): `oauth`, the read scope of each object type you
select (for example `crm.objects.contacts.read`, `crm.objects.companies.read`,
`crm.objects.deals.read`, `tickets`), `crm.objects.owners.read`,
`crm.schemas.custom.read` and `crm.objects.custom.read` for custom objects, and
`crm.lists.read` for `list_memberships`. The opt-in REST streams need more:
`forms` for `forms` and `form_submissions`, `automation` for `workflows`,
`crm.lists.read` for `contact_lists`, and the legacy email scope for
`email_events`, `subscription_changes` and `campaigns` (see
[docs/STREAMS.md](docs/STREAMS.md)).

**Sensitive-data read scopes** are optional. They are needed only for the
sensitive columns you select (see [Sensitive columns](#sensitive-columns)):
`crm.objects.<type>.sensitive.read` and
`crm.objects.<type>.highly_sensitive.read` for contacts, companies, deals and
custom objects (`crm.objects.custom.*`), tickets included
(`crm.objects.tickets.sensitive.read`). Some types also take a `.v2` form of
the scope, such as `crm.objects.custom.sensitive.read.v2`. Each covers its
level for its type. They need an
Enterprise portal. Without them a selected sensitive column stays empty, with
a warning, and the run carries on.

**Client credentials scopes**, for the journal, subscription and snapshot APIs:

* `developer.webhooks_journal.read`
* `developer.webhooks_journal.subscriptions.read`
* `developer.webhooks_journal.subscriptions.write`
* `developer.webhooks_journal.snapshots.read`
* `developer.webhooks_journal.snapshots.write`

The portal the tap reads is the one the refresh token was issued for.

**Use a HubSpot app dedicated to this tap, or set
`delete_unused_subscriptions` to `false`.** The tap writes superset
subscriptions (every action the API accepts for the type, no filters) for the
types it reads on each portal, and deletes the ones a deselected stream no
longer needs. A subscription is keyed by (app, portal, type, object type), so
if more than one tap or integration uses the same app on the same portal, one
deselecting a stream would delete a subscription another still needs, and that
one silently stops receiving those events. Set `delete_unused_subscriptions` to
`false` in that case. Any other integration that writes narrower subscriptions
with the same app also rewrites the tap's, and the tap's writes rewrite theirs.
Journal reads are scoped with `installPortalId`, so one app can serve many
portals, and reading doesn't consume events, so readers never interfere with
each other. The journal does carry every snapshot requested with the
app on the portal, though, so the tap reads one it didn't request (by its
`snapshotStatusId`) as a partial record, which can't empty a row.

## Config

See [config.sample.json](config.sample.json).

| Key | Required | Default | Meaning |
|---|---|---|---|
| `client_id`, `client_secret` | yes | | The app's credentials. |
| `refresh_token` | yes | | The app's refresh token for the portal. |
| `redirect_uri` | no | | Sent with the token refresh when set. |
| `portal_id` | no | | When set, it must match the refresh token's portal, or the run fails. |
| `max_run_seconds` | no | `3600` | Bounded mode stops reading the journal after this long. |
| `continuous` | no | `false` | Run in continuous mode (see below). |
| `rest_poll_interval_seconds` | no | `3600` | How often the REST streams are read again. |
| `poll_interval_seconds` | no | `30` | Continuous mode: the wait between polls once caught up. |
| `journal_entries_per_batch` | no | `20` | Journal files read and checkpointed together (1-100). A batch also stops once its files reach 64 MiB downloaded; a larger file is a batch of its own. |
| `bulk_snapshot_delay_seconds` | no | `1800` | How long after the pin a baseline's bulk snapshot is requested, and an incremental baseline's archived read starts. The bulk export reads a copy of CRM data that can lag by many minutes (typically up to about 15–30), so the delay lets it include changes made just before the pin. At least `900`: a lower value is raised to it with a warning. This is best effort: a change made just before the pin can still be missed when the copy lags longer than the delay. |
| `request_timeout` | no | `300` | Seconds per HTTP request. |
| `delete_unused_subscriptions` | no | `true` | Delete the journal subscriptions of a deselected stream, so the app stops recording changes nobody reads. Set it to `false` when more than one tap or integration uses the same app on the same portal: they share subscriptions, and a delete would cut the others off. The tap then only forgets them in state. |
| `start_date` | with an incremental REST stream | | ISO-8601. Where the first read of `email_events`, `subscription_changes` and `form_submissions` begins. The run fails without it when one of them is selected. |

Values may be strings, as some runners pass every config value as a string.

## Running

```bash
tap-hubspot-v2 --config config.json --discover > catalog.json
# select streams in catalog.json ("selected": true in the stream's metadata)
tap-hubspot-v2 --config config.json --catalog catalog.json --state state.json | your-merging-target
```

`python -m tap_hubspot_v2` works too. The arguments are singer's standard
ones: `--config`, `--state`, `--catalog` (or the older `--properties`) and
`--discover`, which writes only the catalog to stdout. A sync needs a catalog;
without one the run fails.

### Run modes

* **Bounded (default).** Drains the journal until it is caught up or until
  `max_run_seconds` has passed, polls the REST streams that are due, writes
  STATE and exits. No REST read runs past `max_run_seconds`: one it stops is
  read again by the next run. While baseline work that can finish within the run is
  outstanding (a bulk snapshot or an archived read waiting out its delay, a
  bulk snapshot still running, an `ACTIVATE_VERSION` quiet period, an association re-read being retried), a
  caught-up run keeps polling every `poll_interval_seconds` instead of
  exiting, so a baseline completes in one run. It still exits at
  `max_run_seconds` or on a stop signal, and doesn't wait for a bulk snapshot
  that is capped for the day or gated. This is the mode for Stitch, which caps an extraction and
  skips a scheduled run that overlaps one still running.
* **Continuous** (`"continuous": true` in config). Polls in a loop,
  waiting `poll_interval_seconds` whenever it is caught up, and polls REST
  streams when they are due. On SIGTERM or SIGINT it finishes the current batch,
  writes STATE and exits. This is the mode for a self-hosted `tap | target` pipe.

A selected stream can be unavailable for a run: its OBJECT subscription was
refused or never became `ACTIVE`, its baseline is unavailable (it is tried
again on later runs, at growing intervals), or a REST read failed, as for an
opt-in stream the app lacks a scope for. Such a run still exits 0: it logs a
WARNING naming the unavailable streams, and the run summary lists them under
`unavailable_streams`, so a scheduler that alerts on or pauses failed runs
keeps running it. Either mode exits non-zero, after writing its final STATE,
when nothing selected could be read: every selected stream was unavailable,
and none emitted a record or had its journal changes read. It also does when
an object stream's baseline couldn't get a bulk snapshot (see below). A
stream whose baseline is unavailable still has its journal changes read, so it
counts as read. A journal that can't be read fails the run. Gated
features other than bulk snapshots only warn. When
`contacts` is selected but GDPR deletions are gated, every run logs a warning
and the summary notes `gdpr_deletions_not_received`: such deletions never reach
the target.

### When a baseline can't get a bulk snapshot

An object stream's baseline is only taken with a bulk snapshot. Bulk snapshots
replace polling the CRM API for every record, which is expensive, and a
baseline should need one. A baseline can't get one when:

* the object type's 2 bulk snapshots for the UTC day are used up,
* bulk snapshots are not enabled for the app and portal (HTTP 400
  `BULK_SNAPSHOT_NOT_ENABLED`, or a 401, 403 or 404 from before the snapshots
  service, such as a bad token), which stops every stream's baseline, or
* HubSpot refuses one stream's request for another reason, for example
  `MISSING_SCOPE` when the app lacks the read scope of that object type. Only
  that stream waits.

The run then fails. The rest of the run still does its work: the journal is
read, so that stream's changes are still emitted (as partial records, which
the target merges), the REST streams are polled, and the final STATE is
written. Then the run logs an ERROR and exits non-zero, naming each stream and
why. The baseline stays pending, and asks for a bulk snapshot again:

* after 00:00 UTC, when the daily limit resets,
* 24 hours after bulk snapshots were refused for the app, or
* on the next run, after any other refusal.

In continuous mode the run asks again on the same schedule, and fails when it
stops only if a baseline is still without a bulk snapshot. Each stream's
reason says what fixes it. If runs keep failing on the limit or because bulk
snapshots aren't enabled, ask HubSpot to raise the limit for the portal or to
enable bulk snapshots for the app. For any other refusal, fix what it names,
such as the app's scope for that object type.

Each run ends with one `Run summary` log line: records per stream and action,
events by outcome (including unknown event types), gated features that were not
available, streams that were skipped, and baselines that could not get a bulk
snapshot (`baselines_without_bulk_snapshot`).

### What a first run does

1. Writes an OBJECT subscription for each selected object stream (plus
   ASSOCIATION, LIST_MEMBERSHIP and GDPR_PRIVACY_DELETION subscriptions as the
   selection needs), and waits for each to read `ACTIVE`, plus 10 seconds.
2. Pins the journal offset at `latest`.
3. Baselines each object stream with a bulk snapshot, requested
   `bulk_snapshot_delay_seconds` (30 minutes by default) after the pin. The
   export reads a copy of CRM data that can lag by many minutes, so the delay
   gives it time to include changes made just before the pin. Its records
   arrive through the journal, on this run or a later one. Without one the run fails (see
   [When a baseline can't get a bulk snapshot](#when-a-baseline-cant-get-a-bulk-snapshot)).
   The baseline is a full one, under a
   Singer table version: every record of the stream carries it in `version`,
   and once the baseline is complete the tap emits `ACTIVATE_VERSION`, so the
   target can soft-delete the rows the baseline didn't see.
4. Reads the journal from the pinned offset.
5. When `associations` is selected, re-reads the current associations of every
   baselined record through CRM v4, under the same version, and activates it
   once every record has been read and no selected pair was refused.
6. When `list_memberships` is selected, reads every list's members through
   REST, under a new version, interleaved with journal batches, and activates
   it once every list has been read. The journal has no list-membership
   snapshot yet (a journal-native one is planned). The stream reads REST only
   for a baseline: on a first run, a reselect, a rewritten LIST_MEMBERSHIP
   subscription or an expired offset.

A stream that was not selected on the previous run gets a full baseline when it
is selected again. A deselected stream's subscriptions are deleted, so the app
stops recording changes nobody reads, and its baseline, version and pending
re-reads are dropped from state. Only a subscription the tap stored is deleted,
and only when the server still has it as that portal's subscription of that
type; otherwise it is forgotten without a delete. A delete that fails is tried
again on the next run and doesn't fail this one.

**Set `delete_unused_subscriptions` to `false` if more than one tap or
integration uses the same app on the same portal.** A subscription is keyed by
(app, portal, type, object type), so they share it, and one deselecting a
stream would delete a subscription another still needs, which then silently
stops receiving those events. Stitch runs every customer connection under one
app, so for Stitch the setting should be `false` whenever a portal can have
more than one journal-backed connection. With it `false`, a deselected
stream's subscriptions are only forgotten in state and left on the server,
still recording events the tap drops.

The tap writes each subscription with every action the API accepts for its type
and no filters, and uses any subscription that covers that (a superset is fine).
With no stored id it writes the superset, an upsert that returns the
subscription's id. It uses the stored one as it is when it covers, and
rewrites it when it is narrower (a missing action, typed
`associatedObjectTypeIds`, a filter, or an OBJECT subscription without
`includeSensitivePropertiesChanged: true`), logging a warning, because every write
drops events for about 25 seconds while it applies.

### Sensitive columns

Sensitive and highly sensitive properties are in the catalog as columns, but
not selected by default: their metadata has `selected-by-default: false` and
`tap-hubspot-v2.data-sensitivity` set to the property's level. Select one with
`"selected": true` on its breadcrumb. The journal never carries their values.
The tap's OBJECT subscriptions opt in to `includeSensitivePropertiesChanged`,
so an event names the sensitive properties that changed, and the tap reads
the selected ones' current values through CRM v3 batch read (100 records per
request, only those columns), as a partial record stamped with the newest
`_hs_occurred_at` the tap emitted for that record before the read (including
earlier in the run, so an event delivered late still lands), so it never
outranks a change the journal has yet to deliver. A full image (a snapshot) leaves the
sensitive columns out, so each one is read the same way; a full baseline of a
large stream with sensitive columns selected therefore costs one extra request
per 100 records. Values for rows that existed before a sensitive column was
selected arrive with the next change to them or the next full baseline. If the
app lacks the scopes, the run logs one warning per object type, notes
`sensitive_properties_refused`, lists the columns under `unavailable_columns`
in the run summary, and goes on without them. See
[docs/CONTRACT.md](docs/CONTRACT.md#sensitive-columns).

### Coming back after a gap

The journal keeps 3 days. The tap records `caught_up_at`, the last time a read
found the journal caught up. If the stored offset ages out, the tap pins it
again and recovers each object stream by how long it was away:

* **Up to 90 days:** a bulk snapshot of the properties updated since
  `caught_up_at` minus an hour (emitted as partial records), a delete row for each record archived since
  then (from CRM v3 `archived=true`, read once `bulk_snapshot_delay_seconds`
  has passed, since a record archived just before the pin is listed only
  later), a delete row with `_hs_merged_into` for
  each id in a snapshot's `hs_merged_object_ids`, and the current associations
  of every record, changed or not, since an association change doesn't move a
  record's last-modified time. The object streams keep their version. The
  associations are re-read under a new version, activated once every selected
  type's re-read is complete, so associations removed during the gap are swept.
  The re-read costs one CRM v4 batch read per selected to-type for every
  journal batch of snapshot events (up to 1,000 records).
* **Over 90 days, or no `caught_up_at`:** a full baseline under a new version,
  as on a first run. HubSpot keeps archived records for 90 days, so only the
  version sweep can find older deletions.

`list_memberships` gets a full baseline after any gap, since memberships have
no `updatedAfter` to read changes from.

[docs/CONTRACT.md](docs/CONTRACT.md) has the details, including when
`ACTIVATE_VERSION` is emitted. Each step is kept in state, so a bounded run
that stops at `max_run_seconds` picks up where it was.

## Streams

| Stream | Key | Source |
|---|---|---|
| One per CRM object type: `contacts`, `companies`, `deals`, `tickets`, `notes`, `meetings`, `calls`, `emails`, `tasks`, `communications`, `postal_mail`, and one per custom object | `id` | Journal |
| `associations` | `from_object_type_id`, `from_object_id`, `to_object_type_id`, `to_object_id`, `association_type_id` | Journal |
| `list_memberships` (opt-in) | `list_id`, `object_type_id`, `object_id` | Journal, with a REST baseline when one is needed |
| `owners`, `deal_pipelines`, `ticket_pipelines` | `id` | REST, full table |
| `forms` (opt-in) | `guid` | REST, full table |
| `workflows`, `campaigns` (opt-in) | `id` | REST, full table |
| `contact_lists` (opt-in) | `listId` | REST, full table |
| `email_events` (opt-in) | `id` | REST, incremental |
| `subscription_changes` (opt-in) | `timestamp`, `portalId`, `recipient` | REST, incremental |
| `form_submissions` (opt-in) | `conversionId` | REST, incremental |

CRM object streams are flat: one column per HubSpot property, typed from the
property definition, plus the metadata columns in [docs/CONTRACT.md](docs/CONTRACT.md)
(`_hs_occurred_at`, `_hs_action`, `_hs_full_record`, `_hs_cleared_properties`,
`_sdc_deleted_at`, `_hs_merged_into`). `_hs_cleared_properties` is a
JSON-encoded array string such as `["email","phone"]`, so a target that denests
arrays into child tables keeps it on the row. Legacy engagements (`0-4`) are not
a stream: each engagement type is its own stream.

Only selected streams get subscriptions. A custom object whose name is also a
standard stream name becomes `custom_object_<name>`.

### Coverage of tap-hubspot's streams

Every stream tap-hubspot emits has a v2 equivalent. The journal carries the CRM
objects, their associations and list memberships. The rest are polled through
the same REST endpoints tap-hubspot uses, with its schemas and keys, until the
journal carries them. v1's `engagements` maps to the engagement object streams
(`PUBLISHING_TASK` and `CONVERSATION_SESSION` engagements have no v2 stream),
and `contacts_by_company` to `associations` rows. [docs/STREAMS.md](docs/STREAMS.md)
lists each v1 stream with its v2 stream, source, endpoint, replication and key.

## State

The journal's state is kept under `bookmarks._journal`: the portal, the offset,
`caught_up_at`, the subscription ids and when they were last verified, the
streams selected on the last run, each object stream's baseline progress (full
or incremental, when it began, when its bulk snapshot may be requested, bulk
snapshot status ids, when its bulk events last arrived, the archived-list cursor, the unavailable count and next
retry, the journal's clears read while it is in progress (`journal_clears`, at most 50,000 in all), and whether it is complete), the `list_memberships` baseline's lists
still to read, current `after` cursor and lists done, each stream's table version, the ids whose
associations are still to be re-read and the association pairs that were
refused, `bulk_usage` (object type id -> the UTC date and how many bulk
snapshots were requested that day; HubSpot allows 2 per type, and a 429 daily
limit marks the type used up, so the count outlives a deselected stream or a
baseline reset, and entries of earlier days are dropped), per-object snapshot requests not yet sent,
the status ids of the bulk (`bulk_snapshot_ids`, with each one's mode and floor) and per-object
(`object_snapshot_ids`, until their event is read, at most 5,000) snapshots the tap requested, kept 7 days so their events are read
as requested after a baseline reset, while any other status id's events are read as partial,
`sensitive_reads` (object type id -> the ids whose selected sensitive columns are still to be read, each with the stamp its record will carry), GDPR-deleted contact ids
(kept 7 days, so later records for them are dropped), and gated features that
were not available. REST streams keep `last_polled_at` and their table version
(full table) or their `cursor`, and the window or poll a run stopped in
(incremental), under their stream ids, and `last_failed_at` with the reason (cut to 1 KB) when
a read is refused; a refused stream is tried again once
`rest_poll_interval_seconds` has passed. `currently_syncing` is not used.
STATE is written after each journal batch's records, never before them, once
per turn of baseline pages or queued reads (not after each request: what a
crash loses is read again), and after each subscription write.

The two read queues in STATE are bounded. Before a batch's STATE is written,
the association re-read and the sensitive reads are read down to at most
10,000 ids each, so a full baseline of a large stream doesn't put its ids in
STATE. A queue holds more only while its reads are failing, or when a run
stops at `max_run_seconds` or on a stop signal: then it keeps the ids of the
batches read since, and the next turn or run reads them down again.

## Known gaps

* **Association labels.** Association events carry `association_type_id` and
  `association_category` but not the label.
* **Associations between baselines.** Associations are re-read only with an
  object baseline, and there is no bulk association export. Selecting
  `associations` after the object streams were baselined only brings changes
  from then on.
* **A rewritten GDPR subscription** misses the events of the few seconds a
  rewrite takes to apply. A rewritten ASSOCIATION subscription re-reads the
  from-types' associations instead, which takes a full baseline, and a
  rewritten LIST_MEMBERSHIP subscription re-reads every list's members.
* **`list_memberships` baselines read REST.** A baseline that couldn't reach
  every list (past the list search's limit, or a list whose read failed)
  isn't swept, so a membership removed while the tap wasn't reading the
  journal can stay in the target.
* **Changes just before the pin.** The bulk export reads a copy of CRM data
  that can lag by many minutes (typically up to about 15–30), and the
  archived list an incremental baseline reads can lag too. HubSpot's API
  reports neither lag. The tap waits `bulk_snapshot_delay_seconds` after the
  pin before reading either, so a change or deletion made just before the pin
  can still be missed when the lag is longer than the delay. This is best
  effort until HubSpot's API reports or guarantees freshness.
* **Deletions a gap can't see.** A GDPR deletion during a gap, and a record
  removed from the recycle bin early, are not in the archived list. A full
  baseline sweeps such rows, but the sweep is a soft delete.
* **REST-polled streams.** `forms`, `form_submissions`, `workflows`,
  `campaigns`, `contact_lists`, `email_events` and `subscription_changes` are
  not in the journal yet, so they are polled (see [docs/STREAMS.md](docs/STREAMS.md)).
  A `contact_lists` read past what the list search reaches is not swept.
* **Sensitive columns** are opt-in and need the sensitive-data read scopes.
  Their values come from a CRM read after the change, not from the event, so
  until the read runs a row's sensitive columns lag its other columns. A
  sensitive column selected after rows were loaded fills for them only when
  each changes or at the next full baseline (see [docs/CONTRACT.md](docs/CONTRACT.md#sensitive-columns)).
* **Hidden and calculated properties** can stay empty. A bulk snapshot
  requests them by name (the catalog's properties, the merged ids and the
  last-modified value), but whether the export honours that for hidden ones
  (for example `hs_object_source`, `hs_pipeline`, `hs_is_contact`) is
  unverified live, and calculated properties often change without a journal
  event, so such a column may fill only from a change event or a per-object
  snapshot (seen live, 2026-12-03).
* **Gated features** degrade instead of failing the run: `list_memberships`,
  GDPR deletions and bulk snapshots need to be enabled for the app. When one
  isn't, the run logs a warning, notes it in state and in the run summary, and
  carries on. Bulk snapshots are the exception: a baseline without one fails
  the run (see [When a baseline can't get a bulk snapshot](#when-a-baseline-cant-get-a-bulk-snapshot)).
* **REST streams** that are full tables emit every record under a new table
  version each poll and then `ACTIVATE_VERSION`, so a target that applies it
  removes records deleted outright. The incremental ones are append-only.
* **Cleared values during a baseline.** A baseline row never fills a column the
  journal cleared after it, but only the newest 50,000 clears are kept across
  the baselines in progress. For a clear dropped past that, an older baseline
  row can bring the cleared value back (see [docs/CONTRACT.md](docs/CONTRACT.md#merge-rule)).

## Tests

```bash
pip install -e '.[test]'
pytest
pylint tap_hubspot_v2
```

The tests use fakes and make no network calls. GitHub Actions runs them on
Python 3.9 through 3.13, and pylint (configured in `.pylintrc`), on every push
and pull request.

## License

AGPL-3.0. See [LICENSE](LICENSE).
