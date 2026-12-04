# Changelog

## Unreleased

* An object stream's baseline is only taken with a bulk snapshot. The CRM v3
  list read it fell back to (when the day's 2 bulk snapshots for the type
  were used up, bulk snapshots were not available for the app, or a request
  was refused) is gone. Bulk snapshots replace polling the CRM API for every
  record, which is expensive, and a baseline should need one. When a
  connection needs more, HubSpot raises its limit. A baseline that can't get
  a bulk snapshot now stays pending and fails the run: the journal is still
  read, so the stream's changes are still emitted, the REST streams are still
  polled and the final STATE is written, then the run logs an ERROR and exits
  non-zero (`BulkSnapshotUnavailableError`), naming each stream and why. The
  run summary lists them under `baselines_without_bulk_snapshot`. The baseline
  asks again after 00:00 UTC for the daily limit, 24 hours after bulk
  snapshots were refused for the app, and on the next run after another
  refusal. A failed or given-up bulk snapshot is asked for again the same way.
  Only an HTTP 400 `BULK_SNAPSHOT_NOT_ENABLED`, or a 401, 403 or 404 from
  before the snapshots service, gates bulk snapshots for the whole app; any
  other refusal, such as `MISSING_SCOPE` for one object type, holds back only
  that stream. Each reason says what fixes it: HubSpot raising the limit or
  enabling bulk snapshots for the app, or for a refusal, what it names (such
  as the app's scope for that type). A CRM v3 baseline left in progress (or
  unavailable) by an earlier version is reset to wait for a bulk snapshot.
  The `list_memberships` baseline, the archived read after a gap, the
  association re-read, sensitive-column reads and the REST streams are
  unchanged. The `bulk_snapshot_daily_limit` and `bulk_snapshot_refused`
  notes are gone.
* A snapshot another integration requested no longer empties rows. The
  journal is per (app, portal), and Stitch runs every connection under one
  app, so it carries other connections' snapshots too, and one whose status id
  the tap didn't know was read as a full image: an `updatedAfter` export's
  event, which holds only changed properties, NULLed every other column. The
  tap now keeps the status id of every bulk snapshot (with its mode and floor)
  and per-object snapshot it requests for 7 days (`bulk_snapshot_ids`,
  `object_snapshot_ids`), apart from the baselines, and reads an event of any
  other status id as partial, clearing nothing and stamped at its own
  last-modified value, counted as `foreign_snapshots` (one without a
  last-modified value emits no record, `foreign_snapshots_without_modified`).
  A per-object id is forgotten once its event is read, and at most 5,000 are
  kept. Its own bulk snapshots
  are still read by their mode after their baseline was reset, restarted or
  given up, which also dropped their status id before.
* A per-object snapshot no longer empties `hs_email_html`, `hs_email_text` or
  `hs_body_preview_html`, which the journal leaves out of it on portals with
  sensitive data enabled. Such an image is emitted as partial, with every
  other column it leaves out or holds empty in `_hs_cleared_properties`.
* Journal association and list membership rows naming a contact deleted for
  GDPR, in an earlier batch or the same one, are suppressed like its other
  records and counted as `suppressed_by_gdpr`.
* An event of the tap's bulk snapshot that arrives after its baseline completed
  (as during a journal indexing lag) still adds its record to the association
  re-read, which emits under the activated version, so the association rows
  the activation swept come back.
* `bulk_snapshot_delay_seconds` defaults to 1800 (was 600) and is at least
  900; a lower value is raised to 900 with a warning. The bulk export reads a
  copy of CRM data that can lag by many minutes (typically up to about 15–30),
  so a 10-minute delay left changes made just before the pin out of the image
  (seen live: a record created about 6 minutes before an `updatedAfter`
  request came back with empty properties). The lag has no fixed bound, so a
  change in that window can still be missed when the copy lags longer than
  the delay; this is best effort until HubSpot's API reports or guarantees
  freshness.
* An incremental baseline's archived read now starts once
  `bulk_snapshot_delay_seconds` has passed, when its bulk snapshot may be
  requested, instead of at the pin. CRM v3 lists a record archived just before
  the pin only later, so a record archived seconds before it got no delete
  row. A read already under way continues at once, and a run that fails for
  want of a bulk snapshot doesn't wait for it.
* A degraded run now exits 0. A run exited non-zero whenever any selected
  stream was unavailable: a baseline in its backoff, an opt-in REST stream the
  app lacks a scope for, a refused `list_memberships` baseline. Stitch alerts
  on, and may pause, a failed extraction, so one such stream failed every run
  for days. The run now logs a WARNING and lists the streams under
  `unavailable_streams` in the run summary, and exits non-zero only when no
  selected stream was read at all. A stream whose journal changes were read
  counts as read even when its baseline is unavailable. A journal that can't
  be read still fails the run.
* A full-table REST poll now honours `max_run_seconds`. It ran to the end
  whenever it started, even past the deadline, and `campaigns` makes one
  request per campaign, so a bounded run could overrun Stitch's extraction
  window by far. A full read is no longer started once `max_run_seconds` has
  passed, and stops between requests when it passes; what it read is emitted
  without `ACTIVATE_VERSION`, and the stream stays due for the next run. A run
  that reaches `max_run_seconds` before the journal is caught up therefore no
  longer polls full-table streams at its end, as incremental ones already
  didn't.
* A 429 or a 5xx no longer makes a baseline unavailable. A CRM v3 read that
  was still rate-limited or failing after the client's retries counted toward
  the three failures that mark a baseline unavailable for at least an hour, and
  a `list_memberships` list read the same way was skipped, leaving its version
  unactivated. Only a refusal (an HTTP status other than 429 or 5xx) counts now;
  a 429, a 5xx or a connection error is tried again on the next turn or run.
* A journal batch now stops taking files at 64 MiB of downloaded bytes, not
  512 MiB of events re-serialized to measure them. A batch is held decoded, as
  changes and as records at once, several times its JSON size, so 512 MiB
  could take gigabytes of memory; and serializing every file again only to
  measure it cost a pass over each. A file larger than the cap is still read,
  as a batch of its own.
* A sensitive value queued by a late event now lands. When the journal
  delivered a sensitive change after a newer change to the same record that an
  earlier batch emitted, the read was stamped with the late event's
  `occurredAt`, older than the row, so the target only filled empty columns and
  kept the old value. The tap now remembers the newest `_hs_occurred_at` it
  emitted for the 100,000 most recent records of streams with sensitive
  columns selected, and a read takes the later of the two. A newer change from
  an earlier run isn't remembered (see CONTRACT's "Sensitive columns").
* STATE is written far less often during a large baseline. The sensitive
  reads and the association re-read wrote the whole STATE after every request
  (every 100 or 1,000 ids), so a full
  baseline of 1M contacts with a sensitive column selected rewrote STATE about
  10,000 times. Each now writes STATE once per turn of up to 10 requests or
  pages. A journal batch's STATE was also written with all the ids the batch
  queued; the re-read and the sensitive reads are now read down to at most
  10,000 ids each first, so STATE stays bounded. The association re-read now
  reads 10 chunks per turn, like the sensitive reads, rather than all its
  pending ids at once.
* `list_memberships` gets a baseline: on the first run, a reselect, a
  rewritten LIST_MEMBERSHIP subscription or an expired offset, every list's
  members are read through `GET /crm/v3/lists/{listId}/memberships` under a new
  table version, 10 pages at a time between journal batches, and activated once
  every list was read. Memberships from before the first run, or from a gap,
  are no longer missing. The rest of the time the stream reads only the
  journal, until the journal has a list-membership snapshot of its own.
* A baseline row no longer brings back a value the journal cleared after it.
  The merge rule lets an older record fill NULL columns, so a bulk snapshot
  row that read a value before a live change cleared it, loaded
  after the clear, put the cleared value back. While a stream's baseline is in
  progress, the tap now keeps each journal clear's latest time per (record,
  property) in the baseline's state (`journal_clears`), and a baseline row
  leaves out each property cleared after its stamp, counted as
  `baseline_values_dropped_after_clear`. At most 50,000 clears are kept, the
  newest; past that, the run warns once and notes
  `baseline_clear_tracking_overflow`, and the gap can recur for the dropped
  clears. The clears go when the baseline completes or is reset.
* After a gap of 3 to 90 days, the association re-read covers every record of
  each type, not only the changed ones, under a new `associations` version
  activated once every selected type's re-read is complete. An
  association-only change during the gap is no longer missed, and associations
  removed during it are swept. The cost is one CRM v4 batch read per selected
  to-type for every 100 to 1,000 records. The ids come from the `updatedAfter`
  bulk snapshot, which lists unchanged records with no properties.
* Sensitive and highly sensitive properties are catalog columns, not selected
  by default (`selected-by-default: false`, with `tap-hubspot-v2.data-sensitivity`
  in their metadata), and discovery lists them through the properties API's
  `dataSensitivity` levels. OBJECT subscriptions are written with
  `includeSensitivePropertiesChanged: true`, and one without it is widened, so
  an existing install rewrites them (and re-baselines those streams) once. A
  record whose selected sensitive property changed, or that a full image was
  emitted for, is read through CRM v3 batch read (100 per request, only the
  selected sensitive columns) as a partial record stamped with the newest
  `_hs_occurred_at` the tap emitted for the record before the read, so a
  change the journal delivers after the read still wins. The queue, with each
  id's stamp, is kept in `bookmarks._journal.sensitive_reads`. An app
  without the sensitive-data read scopes gets one warning per type, the note
  `sensitive_properties_refused` and the columns under `unavailable_columns`
  in the run summary, and the run carries on. An UPDATE that changed only
  sensitive properties emits no record of its own.
* Redaction also removes any prefix of 6 or more characters of a secret of 16
  or more characters. HubSpot's 403 bodies for forms and workflows quote the
  first 7 characters of the access token, which reached logs, `last_failure` in
  STATE and the unavailable-stream summary.
* Every stream tap-hubspot emits now has a v2 equivalent. `forms`,
  `workflows`, `campaigns` and `contact_lists` are polled as full tables, and
  `email_events`, `subscription_changes` and `form_submissions` incrementally
  from a cursor, through the endpoints tap-hubspot uses and with its schemas
  and keys. They are opt-in. The incremental streams start at the new
  `start_date` config key and interleave their pages with journal reads (see
  docs/STREAMS.md). Each stream's source is declared in `sources.py`.
* REST records are stamped with the row's own timestamp (for example
  `updatedAt`) where it has one, instead of the time of the poll.

* A bounded run no longer exits as soon as the journal is caught up while
  baseline work that can finish this run is outstanding (a bulk snapshot
  waiting out its delay or still in progress, an `ACTIVATE_VERSION` quiet
  period, a failed association re-read): it polls every
  `poll_interval_seconds` until the work completes, `max_run_seconds` passes or
  a stop signal arrives. A baseline therefore completes in one run.
* The day's bulk snapshot count is kept per object type in
  `bookmarks._journal.bulk_usage`, not in each stream's baseline, so it
  survives a deselected stream and a baseline reset and a reselected stream no
  longer spends a request on a 429. Counts in older state move over, and a
  429 daily limit marks the type used up for the UTC day.
* ASSOCIATION subscriptions are written with an empty `associatedObjectTypeIds`
  (every to-type), so changing the selected streams never rewrites them.
* New config key `delete_unused_subscriptions` (default `true`). A deselected
  stream's stored subscriptions are deleted, so the app stops recording changes
  nobody reads, including when no journal stream is selected any more. Only a
  subscription the tap stored is deleted; one that is gone or is no longer that
  portal's subscription of its type is forgotten without a delete, and a failed
  delete is retried next run (summary notes `subscriptions_deleted` and
  `subscription_deletes_failed`). Set it to `false` when more than one tap or
  integration uses the same app on the same portal (Stitch runs every customer
  connection under one app): the tap then only forgets the subscriptions in
  state and leaves them on the server. Bulk snapshots name the stream's
  properties.
* A subscription that covers what the tap needs (every action, no filters, an
  empty `associatedObjectTypeIds` for ASSOCIATION) is used as it is, extra
  actions included, instead of being rewritten for differing from the tap's own
  body. With no stored id, the tap writes the superset (an upsert keyed by app,
  portal, type and object type) and records the id it returns. A stored one
  that is narrower is rewritten with a warning and the summary note
  `subscription_widened`.
* A stream selected again after being deselected takes a full baseline, and its
  state is dropped when it is deselected.
* Bulk snapshots are requested `bulk_snapshot_delay_seconds` (default 1800)
  after the pin and stamped at the baseline start, so changes just before the
  pin aren't lost. Activation waits 10 minutes after `SUCCESS` and 5 minutes
  after the last bulk event; an `EXPIRED` or missing status waits for the
  events to go quiet instead of restarting.
* Archived reads interleave with journal batches, and an unavailable baseline
  is tried again on later runs with backoff.
* `associations` isn't activated while a selected pair was refused (other than
  as an invalid pair). Re-reads cover the reverse direction for types without a
  baseline, and are stamped with the read's start time.
* A rewritten ASSOCIATION subscription re-reads the from-types' associations.
  STATE is written after each subscription write.
* GDPR-deleted contact ids are kept for 7 days and later records for them are
  dropped. A gated GDPR subscription with `contacts` selected warns every run.
* A refused per-object snapshot request is split so the others still go out.
* REST streams emit a new table version each poll, then `ACTIVATE_VERSION`.
* Error bodies stored in state are cut to 1 KB; catalog `object_type_id`s are
  validated.

* Coming back after the journal's 3-day retention: a gap of up to 90 days is
  recovered with a bulk snapshot of what changed (`updatedAfter`), delete rows
  from CRM v3 `archived=true`, merged-away delete rows from snapshots'
  `hs_merged_object_ids`, and a CRM v4 association re-read of the changed
  records. A longer gap, a first run, and a newly selected stream take a full
  baseline under a Singer table version, ending in `ACTIVATE_VERSION` (see
  docs/CONTRACT.md).
* A snapshot event with empty `properties` no longer empties the row, and the
  events of an `updatedAfter` bulk snapshot are partial records (see
  docs/CONTRACT.md, `crmObjectSnapshot`).
* `associations` is now baselined along with a full baseline of every object
  stream, through CRM v4 batch reads.
* State records `caught_up_at`, each stream's table version and the ids whose
  associations are still to be re-read.
* The reference target stores `_sdc_table_version` and applies
  `ACTIVATE_VERSION` as a soft delete.
* The reference target and the tests run on Python 3.9 and 3.10 again. They
  parsed `_hs_occurred_at` with `datetime.fromisoformat`, which rejects a
  trailing `Z` before Python 3.11, so every record failed there; they now use
  `dateutil`, which the tap already depends on.
* `_hs_cleared_properties` is a JSON-encoded array string (`["email","phone"]`,
  sorted), typed `["null", "string"]`, and `null` when a partial record cleared
  nothing. As an array, Stitch's loaders denested it into a child table
  (`contacts___hs_cleared_properties`), so a target couldn't apply it to the
  row it came with. A target that loaded the array column needs to read the
  string column instead. The merge rule is unchanged.
* CI: a GitHub Actions workflow runs the tests on Python 3.9 through 3.13 and
  pylint over the tap, so a version-specific break like the one above fails a
  push instead of a user's install. pylint is pinned in the `test` extra, and
  `MANIFEST.in` puts the stream schemas, LICENSE, README and CHANGELOG in the
  sdist.

## 0.1.0

* First version: CRM object, `associations` and `list_memberships` streams read
  from the Webhooks Journal as partial records, one per event (see
  docs/CONTRACT.md), and
  `owners`, `deal_pipelines` and `ticket_pipelines` read through REST.
* Baselines through bulk snapshots, with a CRM v3 fallback.
* Bounded and continuous run modes.
