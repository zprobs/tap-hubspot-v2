# tap-hubspot-v2 record contract

This is the contract between the tap and any target that loads it. tap-hubspot-v2
emits **partial records**: a record carries only what changed. A target that
replaces whole rows on upsert will null out every column a record omits, so
this tap needs a target that merges, as described here. `tools/reference_target`
is a small SQLite implementation of this contract and serves as its executable
specification.

## Streams and keys

| Stream | Key | Source |
|---|---|---|
| One stream per CRM object type (`contacts`, `companies`, `deals`, `tickets`, `notes`, `meetings`, `calls`, `emails`, `tasks`, `communications`, `postal_mail`, one per custom object) | `id` | Journal OBJECT subscription |
| `associations` | `from_object_type_id`, `from_object_id`, `to_object_type_id`, `to_object_id`, `association_type_id` | Journal ASSOCIATION subscription |
| `list_memberships` | `list_id`, `object_type_id`, `object_id` | Journal LIST_MEMBERSHIP subscription (gated, opt-in), with a REST baseline when one is needed |
| `owners`, `deal_pipelines`, `ticket_pipelines`, `forms` (`guid`), `workflows`, `campaigns`, `contact_lists` (`listId`) | `id` unless noted | REST, full records under a new table version per poll |
| `email_events` (`id`), `subscription_changes` (`timestamp`, `portalId`, `recipient`), `form_submissions` (`conversionId`) | as noted | REST, incremental from a cursor |

CRM object streams are flat. Each HubSpot property is a top-level column named
after the property, so a target can merge column by column.

## Metadata columns

Every record carries these:

| Column | Type | Meaning |
|---|---|---|
| `_hs_occurred_at` | date-time | When the change happened. Merges are ordered by this column. |
| `_hs_action` | string | `CREATE`, `UPDATE`, `DELETE`, `MERGE`, `RESTORE`, `SNAPSHOT`, `GDPR_DELETE`, `ASSOCIATION_ADDED`, `ASSOCIATION_REMOVED`, `ADDED_TO_LIST`, `REMOVED_FROM_LIST`, or `REST` |
| `_hs_full_record` | boolean | `true` means the record is a complete image, so a column it omits is empty at the source. `false` means a column it omits is unchanged. |
| `_hs_cleared_properties` | string or null | Properties this change set to empty, as a sorted JSON-encoded array (`["email","phone"]`). `null` when the change cleared nothing. Only on partial CRM records. |
| `_sdc_deleted_at` | date-time or null | Set when the row was deleted at the source. `null` on every other record, including restores. |

CRM object records also carry `_hs_merged_into` (the surviving id) on the delete
row emitted for a merged-away record.

`_hs_cleared_properties` is a string rather than an array because Stitch's
loaders, and other Singer targets, denest an array column into a child table
(`contacts___hs_cleared_properties`), where it can no longer be read as an
instruction for the row it came with.

## Merge rule

For each incoming record with key `k`, where the stored row for `k` is `S`:

1. **No stored row.** Insert the record. A column it omits is NULL.
2. **Newer or equal** (`record._hs_occurred_at >= S._hs_occurred_at`):
   * a full record replaces every non-key column, and an omitted column becomes NULL;
   * a partial record overwrites the columns it contains and sets each column
     named in `_hs_cleared_properties` (decode it as JSON) to NULL, leaving every
     other column as stored.
   * `_sdc_deleted_at` always takes the record's value.
3. **Older** (`record._hs_occurred_at < S._hs_occurred_at`): fill each stored
   column that is NULL from the record, and change nothing else. An older record
   never clears a column and never changes `_sdc_deleted_at`.
4. The stored `_hs_occurred_at` becomes the maximum of the two.

Equal timestamps count as newer, so replaying the same record is a no-op. The
journal delivers at least once, so replays happen.

The tap marks a record full only when every column it omits is known to be
empty at the source. An image that may leave some columns out for another
reason (a snapshot another integration requested, or a per-object snapshot
without the properties the journal withholds from it) is emitted as partial,
listing in `_hs_cleared_properties` only the columns it shows to be empty, so
the others stay as stored. See `crmObjectSnapshot` below.

**GDPR_DELETE** is the exception: whatever the timestamp, the target sets every
non-key column to NULL and sets `_sdc_deleted_at`. The row it leaves is a
tombstone, and it is permanent: no later record of any timestamp, newer or older,
changes it (no column, `_sdc_deleted_at`, or version), and the `ACTIVATE_VERSION`
sweep skips it. A newer record would otherwise put back the personal data the
deletion removed.

**A baseline row never fills a column cleared after it.** Under rule 3, a
baseline row (a bulk snapshot's) that read a value before a live change
cleared it, and is loaded after the clear, would fill the
now-NULL column with the cleared value. The tap prevents this itself. From when
a stream's baseline begins until it completes or is reset, the tap keeps, for
each (record, property) the journal clears, the latest clear's `occurredAt`. A
baseline row leaves out each property cleared later than its own
`_hs_occurred_at`, and the run summary counts these as
`baseline_values_dropped_after_clear`. Only clears are kept: a value the
journal sets is never NULL in the target, so an older row can't overwrite it.
The clears are kept in the stream's baseline entry in state
(`journal_clears`, record id -> {property: epoch ms}), so a bulk snapshot that
spans runs still sees them. At most 50,000 are kept across every stream. Past
that, the oldest are dropped, with a warning once per run and the note
`baseline_clear_tracking_overflow`, and for a dropped clear the cleared value
can come back as before.

## How journal events become records

These semantics were confirmed against the live API, beyond what the public
docs state.

* **`crmObject` CREATE/UPDATE.** A partial record holds the event's
  `propertyChanges`. A property whose new value is `""` was cleared: it goes into
  `_hs_cleared_properties` and is left out of the columns. (The journal can't
  carry null, because values come from protobuf strings.) A CREATE is partial
  too, because it holds only the values written at creation.
* **`crmObject` DELETE.** `{id, _sdc_deleted_at: occurredAt}`, partial.
* **`crmObject` MERGE.** `objectId` is the surviving record and
  `mergedObjectIds` are the records merged into it. The journal emits **no**
  DELETE for the merged-away ids, so the tap emits one delete row per merged id,
  with `_hs_merged_into` set to the survivor. A merge can give the survivor a
  brand-new id, in which case every input id is in `mergedObjectIds` (seen live
  for contacts and companies, 2026-12-03). To get a full image of the survivor,
  the tap requests a per-object snapshot of it (see hydration below).
* **`crmObject` RESTORE.** A partial record with `_sdc_deleted_at: null`, plus a
  per-object snapshot request for a full image, because restore events usually
  carry no properties.
* **`crmObjectSnapshot`.** How a snapshot event is read depends on who
  requested it, which its `snapshotStatusId` tells. The journal is per (app,
  portal), and Stitch runs every connection under one app, so it also carries
  the snapshots other integrations on the same portal requested. The tap keeps
  the status id of every snapshot it requests in state for 7 days, apart from
  the baselines (`bulk_snapshot_ids`, with each bulk snapshot's mode and floor,
  and `object_snapshot_ids`, from the per-object request's
  `snapshotResponses`), so an event of its own is still read the way it was
  asked for after its baseline was reset, restarted or given up. The 7 days
  cover an export's run (about 25 minutes) and the journal's 3-day retention.
  A per-object id is forgotten once a batch holding its event has been read,
  so a copy redelivered in a later batch is read as foreign (partial, the safe
  direction), and at most 5,000 are kept, the newest.

  An event of any other status id, or of none, is **foreign**: it may be an
  `updatedAfter` export holding only changed properties, so it is a partial
  record of its `properties` that clears nothing, counted as
  `foreign_snapshots`. Its `_hs_occurred_at` is its own last-modified value:
  a bulk event's `occurredAt` is its request time, after changes the export
  may lag behind, while the image holds the source at least as of its
  last-modified value. One without a last-modified value emits no record of
  its own (counted as `foreign_snapshots_without_modified`), and one with
  empty `properties` emits nothing. Its `hs_merged_object_ids` still give
  delete rows, as below, stamped at its last-modified value or else its
  `occurredAt`.

  A snapshot the tap requested is a full record built from `properties`, with
  `_hs_full_record: true`. `_hs_occurred_at` is the later of the event's
  `occurredAt` and the record's own last-modified value (`lastmodifieddate`
  for contacts, `hs_lastmodifieddate` otherwise), because `occurredAt` alone
  can be older than the image:
  * for a per-object snapshot, `occurredAt` is the record's last create, merge
    or restore, not its last property update;
  * for a bulk snapshot, it is when the snapshot was requested. The tap
    replaces it with the time its baseline began (just before the pin, see
    "Initial sync and recovery"): the export lags recent changes by many
    minutes, so the image can't be taken to hold the source any later than
    that moment, and a live change read from the journal after it must still
    win.

  The image was read no earlier than its last-modified value, so a live change
  made after the snapshot's data was read still wins, and a property update the
  image already holds doesn't.

  Three kinds of the tap's own snapshot events are not full images:
  * An event with empty `properties` (observed live: a bulk export lists a
    record created a few minutes before it with no properties) becomes a
    partial record with no columns, so the row is kept, not emptied. When it
    came from a full baseline's bulk snapshot, the tap also requests a
    per-object snapshot of the record.
  * An event of a bulk snapshot requested with `updatedAfter` (an incremental
    recovery, below) carries only the properties changed since then, so it
    becomes a partial record. Such a snapshot lists every record of the type,
    and one with empty `properties` is unchanged and emits nothing.
  * A per-object snapshot leaves out `hs_email_html`, `hs_email_text` and
    `hs_body_preview_html` on portals with sensitive data enabled (and any
    property in the journal's configured block list, which the tap can't
    see). A per-object image of a stream with one of those three columns that
    doesn't carry it becomes a partial record whose `_hs_cleared_properties`
    lists every other column the image leaves out or holds empty, so it is
    full except for the omitted ones, which stay as stored. Its sensitive
    columns are read as for a full image. A bulk snapshot names its
    properties, so it is not affected.

  Each id in the image's `hs_merged_object_ids` (semicolon-separated, the
  record's own id left out) gets a delete row with `_hs_action: MERGE` and
  `_hs_merged_into` set to the imaged record, at the snapshot's
  `_hs_occurred_at`. This finds merges whose MERGE event the tap never read,
  as after a gap. A change event's `hs_merged_object_ids` is ignored.
* **`gdprPrivacyDeletion`.** `{id, _hs_action: GDPR_DELETE, _sdc_deleted_at}`
  on `contacts`. It needs its own `GDPR_PRIVACY_DELETION` subscription, which is gated.
  The tap keeps each deleted contact id in state for 7 days (the journal's
  3 days plus a snapshot's window) and emits nothing else for it in that time:
  no later change event, snapshot (bulk or per-object),
  journal association or list membership row naming it (on either side of an
  association, counted with the rest as `suppressed_by_gdpr`) or association
  re-read row, and no per-object snapshot or re-read is requested for it. A
  deletion in a batch suppresses those rows from the same batch too, whatever
  their order. When `contacts` is selected but the subscription is not in use (the
  feature is gated, or it never became `ACTIVE`), every run logs a WARNING that
  GDPR deletions are not being received and the run summary notes
  `gdpr_deletions_not_received`. The run does not fail for it.
* **`association`.** One `associations` row per event. The journal sends each
  direction as its own event, with its own `associationTypeId`, and the tap emits
  both as separate rows, without collapsing them. A direction only arrives when
  its from-type has an ASSOCIATION subscription. `ASSOCIATION_REMOVED` sets
  `_sdc_deleted_at`. Events carry `associationTypeId` and `associationCategory`,
  but **not** the label. `isPrimary` describes the association type, not this
  particular association.
* **`listMembership`.** One `list_memberships` row per event, with `list_version`
  and `source`. `REMOVED_FROM_LIST` sets `_sdc_deleted_at`. The journal has no
  list-membership snapshot, so the baseline is read through REST (see "The
  `list_memberships` baseline" below).
* **Sensitive properties** never appear in `propertyChanges`. The OBJECT
  subscription opts in to `includeSensitivePropertiesChanged`, so an event can
  carry `sensitivePropertiesChanged`, the names of the sensitive properties
  that changed. An UPDATE in which only sensitive properties changed (empty
  `propertyChanges`) emits no record of its own, since it would only move the
  row's `_hs_occurred_at`; it is counted as `sensitive_only_updates`. See
  [Sensitive columns](#sensitive-columns) for how their values are read.

### Ordering and duplicates

A journal file is **not** sorted by `occurredAt`, and the same change can appear
more than once: once per matching subscription, on redelivery, and on retried
uploads, which come back at a later offset. The tap emits **one record per
event**. Within a batch it sorts records by `occurredAt` and drops exact
duplicates. It does not merge the events for a key into one record: if a stale,
retried event were merged into a newer one, its values would carry the newer
timestamp and overwrite fresher values in the target. The target's timestamp
rule orders records correctly no matter how they arrive. The one exception is a
key with a `GDPR_DELETE` in the batch: the tap emits only the deletion for that
key, so no personal data goes out.

### Value types

Journal values are strings. The tap converts them using the property definitions
it finds at discovery:

* `datetime` / `date` values arrive as epoch milliseconds and become ISO-8601;
* `number` values become JSON numbers;
* `bool` values `"true"` / `"false"` become booleans;
* everything else stays a string.

A value that won't convert is emitted as the raw string, and the schema allows
string for that column.

## Hydration through the journal

Only MERGE and RESTORE call for a full image. For those, the tap calls the
journal's per-object snapshot API (`POST /webhooks-journal/snapshots/{v}/crm`,
up to 200 objects per request, with no daily cap). The snapshot arrives as a
`crmObjectSnapshot` event in a later batch, so no CRM read API is called.

## Sensitive columns

Sensitive and highly sensitive properties are catalog columns with
`selected-by-default: false` and `tap-hubspot-v2.data-sensitivity` (the
property's level) in their metadata. A column without an explicit `selected`
follows `selected-by-default`, so a sensitive one is emitted only when
selected. The journal never delivers their values, so the tap reads them:

* **What is read.** A record is queued when an event's
  `sensitivePropertiesChanged` names one of its stream's selected sensitive
  columns, and whenever a full image of it is emitted (a snapshot event). A
  full image leaves the sensitive columns out, because
  no snapshot or baseline read asks for them (a bulk snapshot that names a
  property the app may not read is refused whole with
  `SENSITIVE_DATA_PERMISSION_DENIED`), so the target empties them and the
  read puts them back. A sensitive value a per-object snapshot happens to carry
  is dropped, so every sensitive value has the one source and stamp below. A
  sensitive change to a column that isn't selected is ignored.
* **How.** `POST /crm/v3/objects/{type}/batch/read` with up to 100 queued ids
  and only the stream's selected sensitive columns, after each journal batch.
  At most 10 requests run between journal batches, unless more than 10,000
  ids are queued, when reads go on until the queue is back under that; a
  batch's STATE is written only once it is. STATE is written once after each
  turn of reads, not after each request, so ids read just before a crash are
  read again on the next run.
* **The record.** `{id, <sensitive columns>, _hs_action: SNAPSHOT,
  _hs_full_record: false}`. A column the read returns empty goes into
  `_hs_cleared_properties`; one it doesn't return is left unchanged.
  `_hs_occurred_at` is the record's **stamp**: the newest `_hs_occurred_at` the
  tap emitted or saw for that record, earlier in the run or from when it was
  queued until the read. It starts at the later of the queuing event's
  `occurredAt` (the latest one, when several queue it in a batch) or the full
  image's `_hs_occurred_at`, and the newest record emitted for the id earlier
  in the run, and every record emitted for the id before the read (a change,
  delete or restore) raises it to its own. A late event, delivered after a
  newer change to the same record, so queues the read at that change's stamp:
  stamped with the event's own `occurredAt`, the read would be older than the
  row and only fill its empty columns, and a new sensitive value would never
  land. The values were read after all of those, so they are at least as new
  as the stamp. Because an equal timestamp counts as newer, the record always
  overwrites the sensitive columns, yet it never moves the row's
  `_hs_occurred_at` past an event the journal has yet to deliver: a
  non-sensitive change made before the read but read after it is newer than
  the stamp and overwrites its own columns. A sensitive change in that window
  has its own event and queues another read. The read's own time would make
  every event still to come for the record look older than the row, so they
  would only fill its empty columns.
* **State.** The queue is kept in `bookmarks._journal.sensitive_reads`, object
  type id -> {object id: stamp}, in the order queued, and written with the
  batch or baseline turn that queued or raised it, so a run that stops reads
  the same ids at the same stamps on the next one. A malformed entry is
  dropped.
* **Refused.** A 403 (`SENSITIVE_DATA_PERMISSION_DENIED`, or any 403: the app
  lacks the type's sensitive-data read scopes) logs one warning per object
  type per run, notes `sensitive_properties_refused`, lists the stream's
  sensitive columns under `unavailable_columns` in the run summary, and drops
  that type's queued reads for the rest of the run (counted as
  `sensitive_reads_skipped`). The run doesn't fail and the stream stays
  available. A 400 or 404 drops that request's ids (`sensitive_reads_dropped`);
  any other failure keeps them queued for a later turn.

**Known gaps.** A column selected after rows were loaded gets values for them
only when each changes or at the next full baseline.

The records emitted earlier in the run are remembered for the 100,000 records
most recently emitted, in memory only. A late sensitive event for a record
whose newer change was emitted by an earlier run, or by this one longer than
100,000 records ago, is still stamped with its own `occurredAt`; if the row's
`_hs_occurred_at` is newer, the read only fills empty sensitive columns, and a
changed sensitive value lands with the record's next change or full baseline.

## Initial sync and recovery

1. Create or verify the OBJECT and ASSOCIATION subscriptions, then wait for
   `status: ACTIVE` plus 10 seconds. A subscription change takes about 25 seconds
   to apply, and events in that window are dropped. STATE is written after each
   subscription write.
2. Pin the journal offset at `latest`.
3. Baseline each object stream with a bulk snapshot (`crm-bulk`,
   `2027-03-beta`, at most 2 per object type per portal per day), whose events
   arrive through the journal after the pin. A bulk export reads a copy of
   CRM data that can lag by many minutes (typically up to about 15–30), so
   the tap requests it `bulk_snapshot_delay_seconds` (default 1800, at least
   900: a lower value is raised to 900 with a warning) after the baseline
   began, giving the copy time to catch up with the changes made before the
   pin. The lag has no fixed bound, so this is best effort: a change made just
   before the pin can still be missing from the image when the copy lags
   longer than the delay, until HubSpot's API reports or guarantees
   freshness. The time it may be requested is kept in state, so a bounded
   run that ends first requests it on the next run; a caught-up bounded run with the time left waits for it.
   A baseline that can't get a bulk snapshot fails the run (below); the tap
   never reads an object stream's baseline through the CRM API. A first run's
   baseline is a full one, under a table version (below).
4. Read the journal from the pinned offset. Baseline rows and live changes
   interleave, and the merge rule orders them.

The selection is kept in state. A full baseline of its own goes to:

* an object stream selected since the last run (whether or not it was ever
  selected before: it missed every change while it wasn't);
* one whose OBJECT subscription had to be written again;
* one whose ASSOCIATION subscription had to be written again (it was missing
  or narrower than the tap needs), since that type's association events in the
  apply window are lost and only its baseline re-reads them.

Subscriptions are shared, and deleted only when configured to. A subscription
is keyed by (app, portal, type, object type), so every tap or integration on
the same app and portal uses the same ones and a write replaces what the others
see. Stitch runs every customer connection under one HubSpot app. A tap can't
prove it owns a subscription, so it follows two rules:

* It writes only supersets: every action the API accepts for the type, no
  filter fields, for OBJECT `includeSensitivePropertiesChanged: true` (whether
  or not a sensitive column is selected), and for ASSOCIATION an empty `associatedObjectTypeIds`, which
  matches every to-type. The tap drops the association events whose to-type has
  no selected stream (counted as unrouted), and every event for a stream that
  isn't selected (counted as unrouted).
* It accepts any superset. An existing subscription covers what the tap needs
  when its type, portal and object type match, its actions include the tap's
  (extra actions are fine), no filter field is set, for OBJECT
  `includeSensitivePropertiesChanged` is `true`, and for ASSOCIATION
  `associatedObjectTypeIds` is null or empty (the server returns an empty list
  as null or as an empty list). A stored subscription that covers is used as it
  is. With no stored id the tap writes the superset, an upsert keyed by (app,
  portal, type, object type), and records the id it returns.

A stored subscription that is narrower (a missing action, typed
`associatedObjectTypeIds`, a filter, or an OBJECT subscription without
`includeSensitivePropertiesChanged: true`) is rewritten, with a warning and the
summary note `subscription_widened`. A write with no stored id can't tell
whether it widened something, so it gives no warning. Another integration on
the same app may have narrowed it, and two that each write a different shape keep rewriting each other, so
both have to write supersets.

A stream no longer selected has its baseline, table version and subscription
entries forgotten in state, and, with `delete_unused_subscriptions` true (the
default), its stored subscriptions deleted, so the app stops recording changes
nobody reads. This applies when other streams stay selected and when no journal
stream is selected any more. The tap deletes only a subscription it stored,
and only when the server still has it as this portal's subscription of that
type; a subscription that is gone, or is no longer that portal's subscription of
that type, is forgotten without a delete. A delete that fails (after the
client's retries) leaves the entry stored, is tried again on the next run, and
doesn't fail the current one. The summary notes are `subscriptions_deleted` and
`subscription_deletes_failed`.

**Set `delete_unused_subscriptions` to `false` if more than one tap or
integration uses the same app on the same portal.** One deselecting a stream
would otherwise delete a subscription another still needs, and that one would
silently stop receiving those events. With it `false`, the subscriptions are
forgotten in state and stay on the server, still recording events nobody reads.
The write and accept rules above don't depend on the setting. A rewritten
`GDPR_PRIVACY_DELETION` subscription loses the events of its apply window, and
there is nothing to re-read them from: a GDPR deletion in that window is
missed. A rewritten `LIST_MEMBERSHIP` subscription gives `list_memberships` a
new baseline, which re-reads the window's changes.

### A baseline without a bulk snapshot

Bulk snapshots replace polling the CRM API for every record, which is
expensive. A connection should need one bulk snapshot per object type for its
baseline, so the tap has no other way to take one. A baseline can't get one
when the object type's 2 bulk snapshots for the UTC day are used up (counted
in `bulk_usage`, or the API answered `BULK_SNAPSHOT_DAILY_LIMIT_EXCEEDED`),
when bulk snapshots are not enabled for the app and portal, or when HubSpot
refuses one stream's request for another reason.

"Not enabled" is HTTP 400 with the subCategory
`WebhooksJournalSnapshotErrorType.BULK_SNAPSHOT_NOT_ENABLED`, or a 401, 403
or 404 with no snapshots-service subCategory (refused before the service, as
for a bad token or a scope the client credentials lack). It is noted under the
`bulk_snapshot` gate and stops every stream's baseline. Any other refusal,
such as `MISSING_SCOPE` (the app lacks one object type's read scope),
`SENSITIVE_DATA_PERMISSION_DENIED`, `NO_EXPORTABLE_PROPERTIES` or
`UNRECOGNIZED_OBJECT_TYPE_ID`, is about that request, so only its stream
waits and the others still ask.

Then the baseline stays pending, and the run fails once its work is done. The
journal is still read, so the stream's changes are still emitted as partial
records, which the merge rule handles without a baseline row under them. The
REST streams are still polled, and the final STATE is written. Then the run
logs an ERROR and exits non-zero (`BulkSnapshotUnavailableError`), naming each
stream and why. The run summary lists them under
`baselines_without_bulk_snapshot`. This is the one unavailable cause that
fails a run that read something (see "Run modes").

The baseline asks for a bulk snapshot again:

* after 00:00 UTC, when the daily limit resets;
* 24 hours after bulk snapshots were refused for the app;
* on the next run, after any other refusal.

A bulk snapshot that fails, or whose status is given up (below), is asked for
again the same way, and counts against the daily limit. A continuous run asks
again on the same schedule, and fails when it stops only if a baseline is
still without a bulk snapshot. Each stream's reason says what fixes it. For
the limit or the gate, ask HubSpot to raise the limit for the portal or to
enable bulk snapshots for the app. For any other refusal, fix what it names,
such as the app's scope for that object type.

State that an older version wrote while it read a baseline through CRM v3
(`status: list_in_progress`, or `unavailable` with `method: list`) is reset to
a pending baseline of the same mode and version, which asks for a bulk
snapshot.

### Unavailable reads

A CRM read that a baseline needs (the archived read of an incremental
recovery, or the `list_memberships` read) ends the baseline unavailable when
HubSpot refuses it (refused access, or another HTTP status other than 429 or
5xx three times in a row). It is tried again after 1 hour, doubling to at
most a day. A 429, a 5xx or a connection error, once the client's own
retries are spent, never counts toward that: it is HubSpot's load or an
outage, so the read is tried again on the next turn or run from where it
stopped.

### The `list_memberships` baseline

The journal has no list-membership snapshot yet (a journal-native one is
planned), so `list_memberships` is baselined through REST. It reads REST only
while a baseline is owed, and is journal-only the rest of the time. A baseline
is owed on the first run, when the stream is selected again after it wasn't,
when its LIST_MEMBERSHIP subscription had to be written again, and when the
offset aged out. The lists API has no `updatedAfter` for memberships, so after
a gap of any length the baseline is a full one. It runs once the
LIST_MEMBERSHIP subscription is `ACTIVE`.

1. When the baseline starts, the stream gets a new table version. Every
   `list_memberships` record carries it from then on, the journal's
   `listMembership` rows included, so a change read while the baseline runs
   is not swept.
2. The tap finds every list with the list search `contact_lists` uses
   (`POST /crm/v3/lists/search`, with the same 10,000-offset handling), then
   reads each list's members from `GET /crm/v3/lists/{listId}/memberships`
   (`limit=250`, `after`).
3. Each member becomes `{list_id, object_type_id, object_id, _hs_action:
   SNAPSHOT, _hs_full_record: false, _sdc_deleted_at: null}`, keyed as the
   journal's rows are, with the list's `objectTypeId` as `object_type_id`.
   `_hs_occurred_at` is the time its page's request started, as for the
   association re-read: the page reflects every change made before then, and
   a journal event after it is newer and wins. (`membershipTimestamp` isn't
   used: a membership removed and added again could carry its first add's
   time, older than the stored removal, and stay deleted.) The rows are partial because the API has no
   `list_version` or `source`, which a full row would clear. A contact deleted
   for GDPR is left out.
4. The read takes the search in one turn, then at most 10 memberships pages a
   turn, with a journal batch between, so a large portal never keeps the
   journal unread. STATE keeps the lists still to read, the current list's
   `after` cursor and how many lists are done, so a stopped run resumes on the
   same page.
5. The baseline is complete once a journal read that started after the last
   list was read found the journal caught up. Then the tap emits `ACTIVATE_VERSION`, and the target sweeps the
   memberships the read didn't list. When the search didn't reach every list,
   or a list's read failed (HTTP 404, or another refusal three times in a
   row; a 429 or 5xx is tried again instead), the baseline completes without
   `ACTIVATE_VERSION`, because the
   memberships it missed can't be told from removed ones. The run summary notes
   `baselines_not_activated`.

A refused read (HTTP 403, for example without `crm.lists.read`) marks the
baseline unavailable, with the backoff above, as for any unavailable baseline.
The journal's membership events are still read and emitted, so the run warns
and exits 0 (see "Run modes").

### Coming back after a gap

Stitch connections are sometimes switched off for months and then switched
back on. The journal keeps 3 days. The tap records `caught_up_at`, the start
time of the last read that found the journal caught up. Everything that
changed before then is already in the target. When the stored offset has aged
out, the tap re-pins (step 2) and recovers each object stream according to how
long it was away:

| Away (now − `caught_up_at`) | Objects | Deletes | Associations |
|---|---|---|---|
| up to 90 days | A bulk snapshot with `updatedAfter = caught_up_at − 1h` emits partial records of the properties changed since | For each type, a CRM `archived=true` list read emits a delete row for every record archived after `caught_up_at − 1h`. Each snapshot's `hs_merged_object_ids` yields a merged-away delete row with `_hs_merged_into` | A CRM v4 batch read of every record of each type, changed or not, under a new `associations` version |
| over 90 days, or no `caught_up_at` | A full baseline under a new table version (below) | Swept by `ACTIVATE_VERSION` | A full CRM v4 read for every id in the baseline, under the same version |

HubSpot keeps archived records for 90 days, so that is the limit of the
cheaper path. Beyond it, only a full sweep can find deletions. The 90 days
are inclusive: a gap of exactly 90 days takes the cheaper path.

Details of the cheaper path:

* The archived read starts once `bulk_snapshot_delay_seconds` has passed
  since the baseline began, when its bulk snapshot may be requested, not at
  the pin: CRM v3 lists a record archived just before the pin only later
  (seen live: one archived 4 seconds before was not listed yet). A record
  archived after the pin comes through the journal. Like the bulk snapshot's,
  the wait is best effort, so a deletion just before the pin can still be
  missed when the list lags longer. A caught-up bounded run with the time
  left waits for it; a read already under way continues at once.
* The bulk snapshot counts against the daily cap like any other. When it
  can't be had, the recovery waits for one and the run fails (see "A baseline
  without a bulk snapshot"). The archived read still runs meanwhile, once the
  delay has passed, but the failing run doesn't wait for it, so it may be
  left to a later run.
* An archive delete row is `{id, _hs_action: DELETE, _hs_full_record: false,
  _sdc_deleted_at}`, with `archivedAt` as both `_hs_occurred_at` and
  `_sdc_deleted_at`. A row without `archivedAt` is still emitted, at its
  `updatedAt`.
* The object streams aren't versioned: their records keep the stream's
  current version, if it has one, and no `ACTIVATE_VERSION` is emitted for
  them. The `associations` stream is (see "Table versions" below).
* An association change doesn't move a record's last-modified time, so every
  record's associations are re-read, not only the changed records'. The
  `updatedAfter` bulk snapshot lists every record, with no properties for one
  unchanged since; that row is kept as it is, and its id still goes to the
  re-read. The cost is one CRM v4 batch read per selected to-type for each
  journal batch of snapshot events (up to 1,000 records) of every selected
  type.

**Association re-read rows.** For each from-type in the recovery and each
selected to-type, the tap calls `POST /crm/v4/associations/{from}/{to}/batch/read`
with up to 1,000 ids, following each result's `paging.next.after`. Each
association type of each pair becomes one `associations` row with
`association_category`, `_hs_action: SNAPSHOT`, `_hs_occurred_at` = the time
that read **started** (so an `ASSOCIATION_REMOVED` made while it ran is newer
and wins) and `_sdc_deleted_at: null`. These rows are **partial**
(`_hs_full_record: false`): the v4 API doesn't return `is_primary`, so a full
row would clear the value the journal's events gave it. The ids to read are
every record the baseline lists: each snapshot event (an incremental one's
events with no properties included). They are read after each journal batch
that listed them, up to
10 chunks of 1,000 ids at a time with STATE once after them, and on while more
than 10,000 ids are pending, so the ids kept in state stay bounded. When the
baseline doesn't cover a to-type X (a baseline of S alone), the X ids that
S→X found are read back toward S, so the X→S direction is re-read too. A
pair the API refuses (HTTP 400, 403 or 404) is kept in state and skipped.

**An unfinished recovery.** If the offset ages out again before a stream's
recovery is complete, an unfinished full baseline starts over under a new
version, and an unfinished incremental one reads from the earlier of its own
start and the latest `caught_up_at`. An incremental recovery is complete on the
same condition as a full baseline (step 2 below) once its archived read has
also finished.

### Table versions and `ACTIVATE_VERSION`

A full baseline uses Singer's table versions, the same mechanism Stitch uses for
full-table rebuilds:

1. When the baseline starts, the tap gives the stream a new version (epoch ms,
   always above any version it used before). Every RECORD for the stream
   carries it in the Singer `version` field from then on, whether it comes from
   the baseline, from a live change, or from a later incremental recovery.
2. The baseline is complete when the tap has seen the bulk snapshot's status
   read `SUCCESS` at a time S, and a journal read that **started** at or after
   both S + 10 minutes and 5 minutes after the last event carrying the
   snapshot's status id found the journal caught up. (`SUCCESS` is written
   before the export's files are uploaded and indexed, so its events can reach
   the journal well after it.) Every row that still exists has then been
   emitted at the new version, and the tap emits `ACTIVATE_VERSION` for the
   stream. A bounded run that is caught up waits this out when it has the time
   left, so the activation usually lands in the run that saw `SUCCESS`. The
   same run also keeps polling (every `poll_interval_seconds`) while a bulk
   snapshot is still in progress, until `max_run_seconds` or a stop signal.

   The journal marks a status `EXPIRED` when it hasn't completed 30 minutes
   after it started (`MAX_SNAPSHOT_STATUS_RETENTION`), while the export may
   still be running and can still end `SUCCESS` or `FAILED`. So `EXPIRED`, like
   a status that never appears, means "unknown": the tap keeps polling it, and
   the baseline is complete once a caught-up read started 30 minutes after the
   snapshot's last event. One that delivered no event in 24 hours is started
   again. `FAILED` starts it again at once. Either way the tap asks for another
   bulk snapshot, which counts against the daily limit.
3. On `ACTIVATE_VERSION`, the target soft-deletes every row whose version is
   older than the activated one, or that has no version: it sets
   `_sdc_deleted_at` and keeps the row. Those rows were neither in the baseline
   nor changed after the pin, so they no longer exist at the source. A row
   already deleted keeps its `_sdc_deleted_at`, and a GDPR tombstone is never
   touched.

The target stores the highest version it has applied to a row, in
`_sdc_table_version`. A record without a version leaves the stored version as
it is.

The `associations` stream gets a new version only when the baselines cover
every selected object stream: a first run, or any recovery after the offset
aged out, full or incremental. It shares the full baselines' version, and
after an incremental recovery it is the only stream with a new version. Its
`ACTIVATE_VERSION` follows once every object stream's baseline is complete
(plus 5 minutes after a bulk baseline's activation, for late snapshot events)
and every listed id's associations have been re-read. An event of one of the
tap's bulk snapshots that arrives later still, as during a journal indexing
lag, adds its record to the re-read whatever the baseline's state, and once
the version was activated that re-read emits under it, so the record's
association rows the activation swept come back. (That event's journal clears
are no longer tracked, so its row can still fill a value cleared after it.) `ACTIVATE_VERSION`
sweeps the whole table, and each row belongs to a pair of types, so there is
no per-pair activation: the version waits for every selected type's re-read. It is not activated if
an object stream's baseline ended unavailable, or if a pair was refused with
HTTP 403 or 404, since those associations were never re-read. (A 400 is a pair
of types that can't be associated, so it has no rows.) A full baseline of a
single stream (newly selected, or its subscription rewritten) re-reads that
stream's associations without a new version, so their removals are not swept.

**REST streams** use versions too: each poll emits every row under a new
version (epoch ms, above the last) and then `ACTIVATE_VERSION`, so a pipeline
or owner deleted outright is swept.

All of this is kept in state, so a run that stops at `max_run_seconds` resumes
where it was.

**Known gaps of recovery.**

* A GDPR deletion during a gap is not in the archived list, so the cheaper
  path doesn't find it. A full baseline sweeps the row, but a sweep is a soft
  delete and keeps the row's values.
* A record removed from the recycle bin before its 90 days are up is not in
  the archived list either.
* A merged-away id gets a delete row each time its survivor is imaged, so its
  `_sdc_deleted_at` moves to the latest image's time.
* A bulk snapshot request names the stream's catalog properties (selected
  columns that are HubSpot properties), `hs_merged_object_ids` and the
  last-modified property, so hidden ones (for example `hs_pipeline`,
  `hs_object_source`) are requested by name. Whether the export honours them is
  unverified live; until it does, a full image can leave those columns empty
  until a change event or per-object snapshot fills them.

## Run modes

* **Bounded (default).** The tap drains the journal until it is caught up or
  until `max_run_seconds` (default 3600) has passed, polls REST streams that are
  due, writes STATE and exits. This is the mode for Stitch: Stitch caps an
  extraction at 24 hours and skips a scheduled run that overlaps one still in
  progress, so a tap that never exits doesn't fit its model.
* **Continuous** (`"continuous": true` in config). The tap
  polls in a loop until it receives SIGTERM or SIGINT, then finishes the current
  batch, writes STATE and exits. This mode is for self-hosted `tap | target` pipes.

A selected stream that isn't a gated feature is **unavailable** for a run
when its OBJECT subscription was refused or never became `ACTIVE`, its
baseline is unavailable, or a REST stream's read failed. The run summary lists
it under `unavailable_streams`. A stream **was read** when it isn't
unavailable, when it emitted a record this run, or when the journal was read
and the stream's own subscription (OBJECT, ASSOCIATION or LIST_MEMBERSHIP, not
GDPR) is `ACTIVE`: a stream whose baseline is unavailable still receives its
changes. A run in which at least one selected stream was read exits 0 and logs
a WARNING naming the unavailable ones. A run in which no selected stream was
read exits non-zero, after writing its final STATE. So does a run in which an
object stream's baseline couldn't get a bulk snapshot, whatever else it read
(see "A baseline without a bulk snapshot"). A failed journal read still fails
the run. The other gated features (`list_memberships`, GDPR deletions) only
warn.

A batch takes up to `journal_entries_per_batch` journal files, but stops once
the files it downloaded reach 64 MiB and checkpoints at the last file read. A
batch's events are held decoded, as changes and as records, which takes
several times their size, so this bounds the run's memory. A single file over
64 MiB is a batch of its own.

`currently_syncing` is not used: the journal is read as one stream of changes
for every stream at once, and each baseline keeps its own progress.

## REST-polled streams

The streams the journal doesn't carry yet are polled through REST. Each is
listed, with its endpoint, in [STREAMS.md](STREAMS.md).

* Every record is full (`_hs_full_record: true`) with `_hs_action: REST`.
  `_hs_occurred_at` is the row's own timestamp (`updatedAt`, `created`,
  `timestamp` or `submittedAt`), or the time the read **started** when it has
  none. A row with `archived: true` carries `_sdc_deleted_at`.
* A **full table** stream (`owners`, `deal_pipelines`, `ticket_pipelines`,
  `forms`, `workflows`, `campaigns`, `contact_lists`) emits every row under a
  new version (epoch ms, above the last), then `ACTIVATE_VERSION`. A
  `contact_lists` read that couldn't reach every list emits no
  `ACTIVATE_VERSION`, so nothing is swept. Nor does a read that
  `max_run_seconds` stopped: a full read isn't started once it has passed, and
  stops between requests when it passes, and the stream stays due for the next
  run.
* An **incremental** stream (`email_events`, `subscription_changes`,
  `form_submissions`) is append-only: no version, no `ACTIVATE_VERSION`, and a
  row is never deleted. A window or poll that a run stopped in is read again
  from its last page, so a record can arrive twice; the replay is a no-op.
