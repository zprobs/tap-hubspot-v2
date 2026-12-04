# Moving tap-hubspot onto the Webhooks Journal: the two options

HubSpot's [Webhooks Journal](https://developers.hubspot.com/docs/api-reference/latest/webhooks-journal/guide)
records every CRM change for an app's installs and keeps it for 3 days. A tap
can read only what changed instead of walking whole collections. There are two
ways for Stitch to adopt it, and this repository is the second one.

| | **v1: journal mode in tap-hubspot** ([singer-io/tap-hubspot#314](https://github.com/singer-io/tap-hubspot/pull/314)) | **v2: this tap** |
|---|---|---|
| What it is | An opt-in mode of today's tap | A new integration, like `tap-ga4` next to `tap-google-analytics` |
| Records | Full records, same schemas as today | Partial records: only what changed, plus metadata columns |
| How it gets full records | It reads changed ids from the journal and fetches those records through the CRM API | It doesn't. The target merges partial records into stored rows |
| Target requirement | None. Today's upsert works | The target has to merge (see [CONTRACT.md](CONTRACT.md)) |
| Deletes, merges, restores | Not emitted (archived tickets aside), same as today | Delete rows, `_sdc_deleted_at`, and `_hs_merged_into` |
| Association-only changes | Trigger a re-read of the record | Their own `associations` stream |
| API calls per run | Proportional to the number of changed records (one hydration read per batch or per record) | Proportional to the number of journal batches. Object baselines come from bulk snapshots. CRM reads only for the `list_memberships` baseline, deletes after a gap, association re-reads and selected sensitive columns |
| Migration for existing connections | A config flag. Schemas don't change | A new connection with a new schema |
| Status | Built. Has passed 10 live rounds against a test portal | Proof of concept |

v1 is the lower-risk change and needs nothing from Stitch's loader. v2 is the
better end state, but only if Stitch can load partial records. That makes the
first open question below the deciding one.

## Open questions for Stitch

1. **Can Stitch load a partial record without nulling the columns it omits?**
   Stitch's documentation describes upsert per row by primary key and never
   says what happens to a column a record leaves out. The Import API only
   offers `upsert`, with no merge action. If omitted columns become NULL, v2
   needs a merge mode in Stitch's loader: the rule in [CONTRACT.md](CONTRACT.md),
   ordered by `_hs_occurred_at`. Everything else here depends on this answer.
   Stitch can settle it quickly by pushing one partial record into a scratch
   destination.
2. **Is a bounded, frequently scheduled run acceptable?** Stitch caps an
   extraction job at 24 hours and skips a scheduled run that overlaps one
   still in progress. So v2 defaults to draining the journal and exiting, and
   it has a `--continuous` mode only for self-hosted pipes. Each run must start
   within the 3-day retention of the one before it. Hourly is comfortable.
3. **Does Stitch honor `_sdc_deleted_at` for a SaaS integration?** Its
   documentation covers the column only for log-based database replication. v2
   marks its streams `LOG_BASED` and sets `_sdc_deleted_at` the same way
   tap-mysql does.
4. **Does Stitch keep the whole STATE between runs?** v2 keeps its journal
   offset, subscription ids and snapshot bookkeeping under
   `bookmarks["_journal"]`. If Stitch drops it, the next run re-creates its
   subscriptions and re-baselines, which spends the bulk-snapshot quota of 2 per
   object type per day. A baseline past that quota fails the run until the
   next UTC day.
5. **Does Stitch's loader honor `ACTIVATE_VERSION` on a stream that isn't
   full-table?** After a connection has been off for more than 90 days, v2
   rebuilds each stream under a new table version. It then emits
   `ACTIVATE_VERSION` so that rows deleted at the source while the tap was off
   are soft-deleted. See "Coming back after a gap" in [CONTRACT.md](CONTRACT.md).
   For gaps of up to 90 days, the object streams need nothing extra: a bulk
   snapshot with `updatedAfter` plus HubSpot's archived-record list cover them,
   at a cost roughly proportional to what changed while the tap was off. The
   `associations` stream is rebuilt under a new version after any such gap,
   since there is no other way to find associations removed while it was off.
6. **Credentials.** v2 uses two kinds of token from the same app. The install
   refresh token is what tap-hubspot already uses, for discovery and the REST
   streams. A client-credentials token covers the journal, which is
   app-scoped. Can Stitch's connection form hold the app's client id and
   secret? It already does for the refresh flow.
7. **Shared subscriptions between connections.** Stitch runs every customer
   connection under one HubSpot app, and subscriptions are keyed per (app,
   portal, type, object type), so two connections on one portal, or v2 next to
   today's tap in journal mode, share them. v2 writes only supersets (every
   action, no filters). Today's tap in journal mode must adopt the same rule:
   supersets only. Until it does, it and v2 fight on a shared portal, each
   rewrite dropping events for about 25 seconds while it applies.

   v2 deletes the subscriptions of a deselected stream by default
   (`delete_unused_subscriptions`, default `true`), so the app stops recording
   changes nobody reads. Because every connection shares one app, one
   connection deselecting a stream would delete a subscription another
   connection on the same portal still needs. That connection doesn't lose
   the changes for good: its next run finds the subscription gone, writes it
   again and runs a full baseline of the stream, which brings back what
   changed in between but spends one of the type's two bulk snapshots a day.
   So for Stitch the setting should be
   `false` whenever a portal can have more than one journal-backed connection,
   for example v2 alongside today's tap in journal mode, or two v2
   connections. Otherwise Stitch has to block a second connection per portal.
   With it `false`, a deselected stream's subscriptions stay on the server and
   keep recording events the tap never reads.

## Open questions for HubSpot

1. **Gates for Stitch's app.** List-membership and GDPR-deletion subscriptions
   are gated. We expect bulk snapshots to be available once they reach GA.
   Stitch's app needs bulk snapshots enabled: an object stream's baseline is
   only taken with one, and without it the run fails (journal changes still
   flow meanwhile). Bulk snapshots replace polling the CRM API, which is
   expensive. A connection that needs more than 2 a day per object type has
   its limit raised by HubSpot.
2. **Public docs.** They don't cover bulk snapshots, the association, list
   membership, merge or GDPR event shapes, or how expired offsets behave.
3. **Event subscriptions.** The `EVENT` subscription type isn't implemented, so
   email events, campaigns, workflows and forms still need REST.
4. **Association labels.** Association events carry `associationTypeId` but no
   label. A label-definitions stream would close this.
5. **A bulk association export.** There is no bulk snapshot for associations,
   so every recovery after a gap reads every record's associations through CRM
   v4 one batch at a time: one batch read per selected to-type for every 100 to
   1,000 records.
6. **The cleared-value gap.** A value cleared while a bulk snapshot export
   runs could come back, because the export's rows are older than the clear.
   The tap now remembers the clears the journal delivers during a baseline (up
   to 50,000) and drops the baseline values they would bring back. Past that
   cap the gap remains (see [CONTRACT.md](CONTRACT.md)). The export's read time
   on each event would close it without the cap.
