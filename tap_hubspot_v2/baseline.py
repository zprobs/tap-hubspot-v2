"""
The baseline of each object stream: the records that existed before the
journal offset was pinned. It is a bulk snapshot, whose events arrive through
the journal after the pin. A baseline that can't get one (the day's bulk
snapshots for its object type are used up, or bulk snapshots are refused)
stays pending and asks again later, and the run fails once it is done.

A baseline is either full or incremental (docs/CONTRACT.md, "Coming back
after a gap"):

* full: every record, under a new table version. Once the baseline is
  complete, ACTIVATE_VERSION lets the target sweep the rows it didn't see.
* incremental: only the records updated since the tap was last caught up,
  plus a delete row for each record archived since then. The archived records
  are read once the baseline's bulk snapshot may be requested, as CRM v3 lists
  a record archived just before the pin only later.

Either way every record's associations are re-read, and when the baselines
cover every object stream that re-read gets a new version of its own.

Each stream's progress is kept in state, so a restart keeps tracking a bulk
snapshot it already requested.

`list_memberships` has no snapshot in the journal, so its baseline is always
full and is read through the lists API: every list, then each list's
memberships, under a new table version.
"""
import datetime

import singer

from tap_hubspot_v2 import associations, discovery, events, rest_streams
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.crm_client import CrmAccessError, CrmError
from tap_hubspot_v2.http_util import is_digits, is_retryable_status
from tap_hubspot_v2.journal_client import BulkDailyLimitError, ClientError, is_bulk_gate, is_object_type_id

LOGGER = singer.get_logger()

BULK_GATE = "bulk_snapshot"
BULK_DAILY_LIMIT = 2
BULK_STATUS_POLL_SECONDS = 60
# A bulk export reads a copy of the CRM that can lag it by many minutes (seen live: a change made
# 6 minutes before the request was missing), so it is requested this long after the baseline began.
# The lag has no fixed bound, so the image holding every change before then is best effort.
DEFAULT_BULK_SNAPSHOT_DELAY = datetime.timedelta(minutes=30)
# The shortest delay allowed: less would leave more of the changes made just before the pin out of the image.
MIN_BULK_SNAPSHOT_DELAY = datetime.timedelta(minutes=15)
# Once bulk snapshots were refused for the app, they are asked for again after this long.
BULK_GATE_RECHECK = datetime.timedelta(hours=24)
# A snapshot whose status is unknown (EXPIRED, or never appearing) and that delivered
# no event in this long is started again.
BULK_STATUS_GIVE_UP = datetime.timedelta(hours=24)
LIST_PAGE_SIZE = 100
# CRM v3 pages read per turn, so a large archived read lets the journal be read in between.
LIST_PAGES_PER_TURN = 10
# A CRM v3 read refused this many times in a row marks the baseline unavailable.
CRM_FAILURES_UNAVAILABLE = 3
# An unavailable baseline is tried again after this long, doubling each time, up to a day.
UNAVAILABLE_RETRY_FIRST = datetime.timedelta(hours=1)
UNAVAILABLE_RETRY_MAX = datetime.timedelta(hours=24)
MEMBERSHIPS_PATH = "/crm/v3/lists/{}/memberships"
MEMBERSHIP_PAGE_SIZE = 250

FULL = "full"
INCREMENTAL = "incremental"
# HubSpot keeps archived records this long, so a longer gap can't find its deletions.
INCREMENTAL_WINDOW = datetime.timedelta(days=90)
# Allows for journal delivery lag and clock skew around caught_up_at.
UPDATED_AFTER_MARGIN = datetime.timedelta(hours=1)
# A bulk snapshot's status reads SUCCESS before its files are uploaded and indexed, so
# its events can reach the journal well after. It is complete only once a caught-up
# read started this long after SUCCESS...
READY_DELAY = datetime.timedelta(minutes=10)
# ...and this long after the last event carrying its status id.
EVENT_QUIET = datetime.timedelta(minutes=5)
# A status the journal marked EXPIRED (not completed 30 minutes after it started, per
# MAX_SNAPSHOT_STATUS_RETENTION) says nothing about the export, which may still be
# running, so such a snapshot is complete once its events have stopped for this long.
EXPIRED_EVENT_QUIET = datetime.timedelta(minutes=30)


def bulk_property_names(spec):
    """
    The properties to name in a bulk snapshot, so it includes hidden ones: the
    stream's HubSpot property columns, the merged ids and the last-modified value.
    """
    names = {name for name in spec.value_kinds if not name.startswith(("_hs_", "_sdc_"))}
    names.add(events.MERGED_IDS_PROPERTY)
    if not names.intersection(events.LAST_MODIFIED_PROPERTIES):
        names.add(events.LAST_MODIFIED_PROPERTIES[-1])
    return sorted(names)


def _counts_toward_unavailable(exc):
    """
    Whether a failed CRM v3 read says the read itself is refused, so asking
    again would fail the same way. A 429, a 5xx or a connection error is
    HubSpot's load or an outage, which passes, so it is only tried again.
    """
    return exc.status_code is not None and not is_retryable_status(exc.status_code)


def _is_memberships(spec):
    return spec.kind == discovery.KIND_LIST_MEMBERSHIPS


def _object_path(spec):
    return "/crm/v3/objects/{}".format(spec.object_type_id)


def bulk_snapshots(state):
    """
    The status id of each bulk snapshot the tap requested -> how its events
    are read: those still in a baseline entry, and those kept after their
    baseline was reset, restarted or given up, whose events can still arrive.
    """
    known = {status_id: events.BulkSnapshot(entry["mode"], events.parse_instant(entry.get("floor")))
             for status_id, entry in tap_state.bulk_snapshot_ids(state).items()}
    known.update({entry["snapshot_status_id"]: events.BulkSnapshot(entry.get("mode") or FULL,
                                                                   events.parse_instant(entry.get("began_at")))
                  for entry in tap_state.journal(state)[tap_state.BASELINES].values()
                  if isinstance(entry, dict) and entry.get("method") == "bulk" and entry.get("snapshot_status_id")})
    return known


def note_bulk_events(state, status_ids, at):
    """Record that events of these bulk snapshots were read at `at`."""
    if not status_ids:
        return
    wanted = set(status_ids)
    for entry in tap_state.journal(state)[tap_state.BASELINES].values():
        if isinstance(entry, dict) and entry.get("snapshot_status_id") in wanted:
            entry["last_event_at"] = events.to_iso(at)


def is_complete(entry):
    # An entry without a mode was finished by a version that didn't track completion.
    return entry.get("complete") is True or (
        entry.get("status") == tap_state.BASELINE_DONE and "mode" not in entry)


def since(entry):
    """The instant an incremental baseline reads changes from."""
    gap_from = events.parse_instant(entry.get("gap_from"))
    return gap_from - UPDATED_AFTER_MARGIN if gap_from is not None else None


def classify(state, stream_id, now):
    """
    (mode, gap_from) for a stream whose offset aged out. An unfinished full
    baseline starts over; an unfinished incremental one keeps reading from
    the earlier of its own start and the last catch-up.
    """
    entry = tap_state.baseline(state, stream_id)
    gap_from = events.parse_instant(tap_state.journal(state).get(tap_state.CAUGHT_UP_AT))
    if not is_complete(entry):
        if entry.get("mode") != INCREMENTAL:
            return FULL, None
        earlier = [moment for moment in (gap_from, events.parse_instant(entry.get("gap_from"))) if moment]
        gap_from = min(earlier) if earlier else None
    if gap_from is None or now - gap_from > INCREMENTAL_WINDOW:
        return FULL, None
    return INCREMENTAL, events.to_iso(gap_from)


class Baseliner:  # pylint: disable=too-many-instance-attributes
    def __init__(self, state, client, crm, emitter, summary, clock, stop, rereader=None,
                 bulk_delay=DEFAULT_BULK_SNAPSHOT_DELAY, clears=None):
        self.state = state
        self.clears = clears
        self.bulk_delay = bulk_delay
        self.client = client
        self.crm = crm
        self.emitter = emitter
        self.summary = summary
        self.clock = clock
        self.stop = stop
        self.rereader = rereader
        self._last_status_check = None
        # Stream id -> why its baseline can't get a bulk snapshot this run.
        self._no_bulk = {}
        # Streams whose bulk snapshot was refused this run, for a reason other than the cap or the gate.
        self._refused = {}
        # Streams whose CRM v3 read failed this run: tried again on the next turn, but not waited for.
        self._crm_failed_streams = set()

    def _entry(self, spec):
        return tap_state.baseline(self.state, spec.stream_id)

    def _new_version(self):
        version = int(self.clock.now().timestamp() * 1000)
        used = [value for value in tap_state.versions(self.state).values()
                if isinstance(value, int) and not isinstance(value, bool)]
        return max([version] + [value + 1 for value in used])

    def begin(self, plans, covers_every_stream):
        """
        Reset each stream to the baseline its plan names. `plans` is
        [(spec, mode, gap_from)]. Full baselines share one new version, and
        when the plans cover every object stream the association re-read uses
        it too: ACTIVATE_VERSION sweeps the whole associations table, so only a
        re-read of every selected type may be activated.
        """
        if not plans:
            return
        version = self._new_version()
        began_at = events.to_iso(self.clock.now())
        for spec, mode, gap_from in plans:
            tap_state.adopt_bulk_count(self.state, spec.stream_id, spec.object_type_id)
            tap_state.reset_baseline(self.state, spec.stream_id, mode=mode,
                                     version=version if mode == FULL else None, gap_from=gap_from,
                                     began_at=began_at)
            if mode == FULL:
                tap_state.versions(self.state)[spec.stream_id] = version
                LOGGER.info("Baseline of %s: full, as version %s", spec.stream_id, version)
            else:
                LOGGER.info("Baseline of %s: changes since %s", spec.stream_id, gap_from)
            self.summary.note("baselines_" + mode)
            if self.rereader and not _is_memberships(spec):
                self.rereader.register(spec.stream_id)
        if self.rereader and covers_every_stream:
            self.rereader.use_version(version)
        self.emitter.state(self.state)

    def advance(self, specs, deadline_reached=lambda: False):
        """Start, track and run the baselines of the given object streams, a bounded amount per call."""
        self.drop_crm_reads(specs)
        self.retry_unavailable(specs)
        self.start(specs)
        self.check_bulk_statuses(specs)
        self.run_list_reads(specs, deadline_reached)
        self.run_archived_reads(specs, deadline_reached)

    def has_work(self, specs):
        """Whether a CRM v3 read is still in progress, which a caught-up journal shouldn't wait behind."""
        now = self.clock.now()
        return any((self._entry(spec).get("status") == tap_state.BASELINE_LIST_IN_PROGRESS
                    or self._archived_due(self._entry(spec), now)) and spec.stream_id not in self._crm_failed_streams
                   for spec in specs)

    def has_outstanding_work(self, specs):
        """
        Whether something that may finish this run is waiting on HubSpot rather than the clock: a bulk
        snapshot with no completion time yet, or association ids whose re-read failed and is retried.
        """
        return any(self._entry(spec).get("status") == tap_state.BASELINE_BULK_REQUESTED
                   and self._waiting_until(self._entry(spec)) is None for spec in specs) \
            or bool(self.rereader and self.rereader.has_pending())

    # Starting

    def drop_crm_reads(self, specs):
        """An object stream's baseline that an older version read through CRM v3 waits for a bulk snapshot instead."""
        changed = False
        for spec in specs:
            entry = self._entry(spec)
            if _is_memberships(spec) or not (
                    entry.get("status") == tap_state.BASELINE_LIST_IN_PROGRESS
                    or entry.get("status") == tap_state.BASELINE_UNAVAILABLE and entry.get("method") == "list"):
                continue
            LOGGER.info("Baseline of %s: a CRM v3 read of it is no longer done; it waits for a bulk snapshot",
                        spec.stream_id)
            tap_state.restart_baseline(self.state, spec.stream_id)
            self._entry(spec).pop("unavailable_count", None)
            changed = True
        if changed:
            self.emitter.state(self.state)

    def retry_unavailable(self, specs):
        """Put an unavailable baseline back to pending once its backoff has passed."""
        now = self.clock.now()
        changed = False
        for spec in specs:
            entry = self._entry(spec)
            if entry.get("status") != tap_state.BASELINE_UNAVAILABLE:
                continue
            count = entry.get("unavailable_count") if isinstance(entry.get("unavailable_count"), int) else 1
            backoff = min(UNAVAILABLE_RETRY_FIRST * 2 ** max(count - 1, 0), UNAVAILABLE_RETRY_MAX)
            since_at = events.parse_instant(entry.get("unavailable_at")) or events.EPOCH
            if now - since_at < backoff:
                self.summary.stream_unavailable(spec.stream_id, "baseline unavailable, retried after {}: {}".format(
                    events.to_iso(since_at + backoff), entry.get("reason")))
                continue
            LOGGER.info("Baseline of %s: trying again after it was unavailable", spec.stream_id)
            tap_state.restart_baseline(self.state, spec.stream_id)
            changed = True
        if changed:
            self.emitter.state(self.state)

    def start(self, specs):
        changed = False
        now = self.clock.now()
        for spec in specs:
            tap_state.adopt_bulk_count(self.state, spec.stream_id, spec.object_type_id)
            entry = self._entry(spec)
            if entry.get("status") != tap_state.BASELINE_PENDING:
                continue
            if "mode" not in entry:
                # A stream selected since the last baseline.
                self.begin([(spec, FULL, None)], covers_every_stream=False)
                entry = self._entry(spec)
            if "began_at" not in entry:
                entry["began_at"] = events.to_iso(now)
                changed = True
            if _is_memberships(spec):
                changed = True
                entry.update(status=tap_state.BASELINE_LIST_IN_PROGRESS, method="list", after=None,
                             started_at=events.to_iso(now))
                LOGGER.info("Baseline of %s: reading it through the lists API", spec.stream_id)
                continue
            why = self._bulk_unavailable(spec, now)
            if why:
                self._no_bulk_snapshot(spec, why)
                continue
            if "bulk_not_before" not in entry:
                entry["bulk_not_before"] = events.to_iso(events.parse_instant(entry["began_at"]) + self.bulk_delay)
                LOGGER.info("Baseline of %s: requesting a bulk snapshot at %s", spec.stream_id,
                            entry["bulk_not_before"])
                changed = True
            if now < events.parse_instant(entry["bulk_not_before"]):
                continue
            changed = True
            self._request_bulk(spec, entry)
        if changed:
            self.emitter.state(self.state)

    def _bulk_unavailable(self, spec, now):
        """Why the stream's baseline can't get a bulk snapshot now, or None when it can (wait to) request one."""
        if spec.stream_id in self._refused:
            return "the bulk snapshot request was refused, and is asked for again on the next run; fix what the " \
                   "refusal names, such as the app's scope for object type {}: {}".format(
                       spec.object_type_id, self._refused[spec.stream_id])
        gated = tap_state.journal(self.state)[tap_state.GATED].get(BULK_GATE)
        noted_at = events.parse_instant(gated.get("noted_at")) if isinstance(gated, dict) else None
        if noted_at is not None and now - noted_at < BULK_GATE_RECHECK:
            return "bulk snapshots are not available for this app and portal, and are asked for again after " \
                   "{}; ask HubSpot to enable bulk snapshots for the app: {}".format(
                       events.to_iso(noted_at + BULK_GATE_RECHECK), gated.get("reason"))
        if tap_state.bulk_used(self.state, spec.object_type_id, self._today(now)) >= BULK_DAILY_LIMIT:
            return "the daily limit of {} bulk snapshots for object type {} is spent, and one is asked for again " \
                   "after it resets at 00:00 UTC; if this keeps happening, ask HubSpot to raise the limit".format(
                       BULK_DAILY_LIMIT, spec.object_type_id)
        return None

    def _no_bulk_snapshot(self, spec, why):
        """The baseline stays pending, and the run fails once it is done."""
        if self._no_bulk.get(spec.stream_id) == why:
            return
        self._no_bulk[spec.stream_id] = why
        self.summary.bulk_snapshot_unavailable(spec.stream_id, why)
        LOGGER.error("Baseline of %s can't get a bulk snapshot, so this run will fail: %s. Its journal changes are "
                     "still read.", spec.stream_id, why)

    @staticmethod
    def _today(now):
        return now.astimezone(datetime.timezone.utc).date().isoformat()

    def _request_bulk(self, spec, entry):
        try:
            status_id = self.client.request_bulk_snapshot(
                spec.object_type_id, updated_after=since(entry) if entry.get("mode") == INCREMENTAL else None,
                property_names=bulk_property_names(spec))
        except BulkDailyLimitError as exc:
            LOGGER.warning("Baseline of %s: %s", spec.stream_id, exc)
            tap_state.set_bulk_used(self.state, spec.object_type_id, self._today(self.clock.now()), BULK_DAILY_LIMIT)
            self._no_bulk_snapshot(spec, self._bulk_unavailable(spec, self.clock.now()))
            return
        except ClientError as exc:
            reason = self.client.redact(exc)
            if is_bulk_gate(exc):
                # Bulk export is enabled per portal and app, so the other streams can't use it either.
                tap_state.note_gated(self.state, BULK_GATE, reason, events.to_iso(self.clock.now()))
                self.summary.gate(BULK_GATE, reason)
            else:
                self._refused[spec.stream_id] = reason
            self._no_bulk_snapshot(spec, self._bulk_unavailable(spec, self.clock.now()))
            return
        self._no_bulk.pop(spec.stream_id, None)
        self.summary.bulk_snapshot_requested(spec.stream_id)
        tap_state.clear_gated(self.state, BULK_GATE)
        today = self._today(self.clock.now())
        tap_state.set_bulk_used(self.state, spec.object_type_id, today,
                                tap_state.bulk_used(self.state, spec.object_type_id, today) + 1)
        requested_at = events.to_iso(self.clock.now())
        entry.update(status=tap_state.BASELINE_BULK_REQUESTED, method="bulk", snapshot_status_id=status_id,
                     requested_at=requested_at)
        tap_state.note_bulk_snapshot(self.state, status_id, entry.get("mode") or FULL, entry.get("began_at"),
                                     requested_at)
        LOGGER.info("Baseline of %s: requested bulk snapshot %s", spec.stream_id, status_id)
        self.summary.note("bulk_snapshots_requested")

    # Tracking bulk snapshots

    def check_bulk_statuses(self, specs, force=False):
        now = self.clock.monotonic()
        if not force and self._last_status_check is not None and \
                now - self._last_status_check < BULK_STATUS_POLL_SECONDS:
            return
        self._last_status_check = now
        changed = False
        restart = []
        for spec in specs:
            entry = self._entry(spec)
            if entry.get("status") != tap_state.BASELINE_BULK_REQUESTED:
                continue
            outcome = self._bulk_outcome(spec, entry)
            seen_at = events.to_iso(self.clock.now())
            if outcome == "success":
                entry.update(status=tap_state.BASELINE_DONE, completed_at=seen_at, success_at=seen_at)
                changed = True
            elif outcome == "unknown" and not entry.get("status_unknown"):
                entry["status_unknown"] = True
                changed = True
            elif outcome == "failed":
                tap_state.restart_baseline(self.state, spec.stream_id)
                restart.append(spec)
                changed = True
        if restart:
            self.start(restart)
        elif changed:
            self.emitter.state(self.state)

    def _bulk_outcome(self, spec, entry):
        status_id = entry.get("snapshot_status_id")
        try:
            status = self.client.snapshot_status(status_id)
        except ClientError as exc:
            LOGGER.warning("Baseline of %s: can't read snapshot status %s: %s", spec.stream_id, status_id,
                           self.client.redact(exc))
            return "pending"
        requested_at = events.parse_instant(entry.get("requested_at"))
        overdue = requested_at is None or self.clock.now() - requested_at > BULK_STATUS_GIVE_UP
        value = status.get("status") if isinstance(status, dict) else None
        if value == "SUCCESS":
            LOGGER.info("Baseline of %s: bulk snapshot %s succeeded", spec.stream_id, status_id)
            return "success"
        if value == "FAILED":
            LOGGER.warning("Baseline of %s: bulk snapshot %s failed (%s); starting the baseline again",
                           spec.stream_id, status_id, status.get("errorCode"))
            self.summary.note("bulk_snapshot_failed")
            return "failed"
        if value == "EXPIRED" or (status is None and overdue):
            # The status no longer tracks the export, which may still be delivering events.
            if overdue and not entry.get("last_event_at"):
                LOGGER.warning("Baseline of %s: bulk snapshot %s has status %s and delivered no event in %s; "
                               "starting the baseline again", spec.stream_id, status_id, value or "missing",
                               BULK_STATUS_GIVE_UP)
                self.summary.note("bulk_snapshot_given_up")
                return "failed"
            if not entry.get("status_unknown"):
                LOGGER.info("Baseline of %s: bulk snapshot %s has status %s; it completes once its events "
                            "stop for %s", spec.stream_id, status_id, value or "missing", EXPIRED_EVENT_QUIET)
                self.summary.note("bulk_snapshot_status_unknown")
            return "unknown"
        return "pending"

    # Reading through CRM v3

    def run_list_reads(self, specs, deadline_reached=lambda: False):
        for spec in specs:
            if self.stop.is_set() or deadline_reached():
                return
            if _is_memberships(spec) and self._entry(spec).get("status") == tap_state.BASELINE_LIST_IN_PROGRESS:
                self._membership_read(spec, deadline_reached)

    def _unavailable(self, spec, entry, exc, what):
        LOGGER.error("%s of %s can't be read through CRM v3: %s", what, spec.stream_id, exc)
        count = entry.get("unavailable_count") if isinstance(entry.get("unavailable_count"), int) else 0
        entry.update(status=tap_state.BASELINE_UNAVAILABLE, reason=tap_state.reason(exc), unavailable_count=count + 1,
                     unavailable_at=events.to_iso(self.clock.now()))
        entry.pop("crm_failures", None)
        self.summary.stream_unavailable(spec.stream_id, "{}: {}".format(what.lower(), exc))
        self.emitter.state(self.state)

    def _crm_failed(self, spec, entry, exc, what):
        """
        A CRM v3 read failed with something other than refused access. A
        refusal counts toward marking the baseline unavailable, so one that
        always fails can't wedge the tap; a 429, a 5xx or a connection error is
        just tried again, on the next turn or run.
        """
        self._crm_failed_streams.add(spec.stream_id)
        if _counts_toward_unavailable(exc):
            entry["crm_failures"] = entry.get("crm_failures", 0) + 1 if isinstance(entry.get("crm_failures"), int) \
                else 1
            if entry["crm_failures"] >= CRM_FAILURES_UNAVAILABLE:
                self._unavailable(spec, entry, exc, what)
                return
        LOGGER.warning("%s of %s: a CRM v3 read failed; trying again: %s", what, spec.stream_id, exc)
        self.summary.note("crm_read_failures")
        self.emitter.state(self.state)

    # List memberships

    def _membership_read(self, spec, deadline_reached):
        """
        The first turn finds every list; each later one reads up to
        PAGES_PER_TURN pages of memberships, the current list's from its cursor.
        """
        entry = self._entry(spec)
        if not isinstance(entry.get("lists"), list):
            self._find_lists(spec, entry)
            return
        for _ in range(rest_streams.PAGES_PER_TURN):
            if self.stop.is_set() or deadline_reached():
                return
            if not entry["lists"]:
                self._memberships_done(spec, entry)
                return
            current = entry["lists"][0]
            if not (isinstance(current, list) and len(current) == 2 and is_digits(current[0])
                    and is_object_type_id(current[1])):
                self._list_failed(spec, entry, "it is malformed in state")
                continue
            list_id, object_type_id = current
            params = {"limit": MEMBERSHIP_PAGE_SIZE}
            if entry.get("after"):
                params["after"] = entry["after"]
            requested_at = self.clock.now()
            try:
                page, after = self.crm.get_page(MEMBERSHIPS_PATH.format(list_id), params)
            except CrmAccessError as exc:
                if exc.status_code == 404:
                    self._list_failed(spec, entry, exc)
                    continue
                self._unavailable(spec, entry, exc, "Baseline")
                return
            except CrmError as exc:
                failures = entry.get("crm_failures") if isinstance(entry.get("crm_failures"), int) else 0
                if _counts_toward_unavailable(exc) and failures + 1 >= CRM_FAILURES_UNAVAILABLE:
                    self._list_failed(spec, entry, exc)
                    continue
                self._crm_failed(spec, entry, exc, "Baseline")
                return
            entry.pop("crm_failures", None)
            self._emit_memberships(spec, list_id, object_type_id, page, requested_at)
            if after:
                entry["after"] = after
            else:
                self._next_list(entry)
            if not entry["lists"]:
                self._memberships_done(spec, entry)
                return
            # Only after the page's records, so a restart re-reads the page instead of skipping it.
            self.emitter.state(self.state)

    def _emit_memberships(self, spec, list_id, object_type_id, page, requested_at):
        """
        Each row is stamped with when its page was requested: the page reflects every change
        before then, and a journal event after it is newer and wins.
        """
        extracted = self.clock.now()
        deleted = tap_state.gdpr_deleted(self.state) if object_type_id == events.CONTACTS_TYPE_ID else {}
        for row in page:
            object_id = row.get("recordId") if isinstance(row, dict) else None
            if not is_digits(object_id):
                self.summary.note("baseline_rows_without_key")
                continue
            if str(object_id) in deleted:
                continue
            # Partial: the lists API has no list_version or source, which a full row would clear.
            self.emitter.record(spec.stream_id, events.make_record(
                {"list_id": list_id, "object_type_id": object_type_id, "object_id": str(object_id)},
                requested_at, events.SNAPSHOT, full=False), time_extracted=extracted)

    def _find_lists(self, spec, entry):
        try:
            rows, complete = rest_streams.all_lists(self.crm)
        except CrmAccessError as exc:
            self._unavailable(spec, entry, exc, "Baseline")
            return
        except CrmError as exc:
            self._crm_failed(spec, entry, exc, "Baseline")
            return
        entry.pop("crm_failures", None)
        lists = [[str(row["listId"]), row["objectTypeId"]] for row in rows
                 if is_digits(row.get("listId")) and is_object_type_id(row.get("objectTypeId"))]
        if not complete or len(lists) < len(rows):
            # Memberships of a list not read can't be told from removed ones, so nothing is swept.
            LOGGER.warning("Baseline of %s: the list search didn't reach every list (%d of %d found are usable), "
                           "so its version won't be activated", spec.stream_id, len(lists), len(rows))
            self.summary.note("baseline_list_search_incomplete")
            entry["incomplete"] = True
        entry.update(lists=lists, after=None, lists_done=0)
        LOGGER.info("Baseline of %s: reading the memberships of %d lists", spec.stream_id, len(lists))
        if not lists:
            self._memberships_done(spec, entry)
            return
        self.emitter.state(self.state)

    @staticmethod
    def _next_list(entry):
        entry["lists"] = entry["lists"][1:]
        entry["after"] = None
        entry["lists_done"] = entry["lists_done"] + 1 if isinstance(entry.get("lists_done"), int) else 1

    def _list_failed(self, spec, entry, exc):
        LOGGER.warning("Baseline of %s: skipping list %s, so its version won't be activated: %s", spec.stream_id,
                       entry["lists"][0], exc)
        self.summary.note("baseline_lists_failed")
        entry.pop("crm_failures", None)
        entry["incomplete"] = True
        self._next_list(entry)

    def _memberships_done(self, spec, entry):
        now = events.to_iso(self.clock.now())
        entry.update(status=tap_state.BASELINE_DONE, completed_at=now, ready_at=now)
        LOGGER.info("Baseline of %s: the memberships of %d lists read", spec.stream_id, entry.get("lists_done", 0))
        self.emitter.state(self.state)

    # Deletions during a gap

    def run_archived_reads(self, specs, deadline_reached=lambda: False):
        for spec in specs:
            if self.stop.is_set() or deadline_reached():
                return
            entry = self._entry(spec)
            if self._archived_due(entry, self.clock.now()):
                self._archived_read(spec, entry, deadline_reached)

    @staticmethod
    def _archived_owed(entry):
        return entry.get("mode") == INCREMENTAL and not entry.get("archived_done") \
            and entry.get("status") != tap_state.BASELINE_UNAVAILABLE

    def _archived_not_before(self, entry):
        """
        When the archived read may start: when the bulk snapshot may be requested, or the
        baseline's start plus the delay when it has no bulk snapshot to wait for. None when
        it may start now, as one already under way does.
        """
        if entry.get("archived_after"):
            return None
        not_before = events.parse_instant(entry.get("bulk_not_before"))
        if not_before is None:
            began_at = events.parse_instant(entry.get("began_at"))
            not_before = began_at + self.bulk_delay if began_at is not None else None
        return not_before

    def _archived_due(self, entry, now):
        if not self._archived_owed(entry):
            return False
        not_before = self._archived_not_before(entry)
        return not_before is None or now >= not_before

    def _archived_read(self, spec, entry, deadline_reached):
        """A delete row for each record archived since the gap began."""
        path = _object_path(spec)
        archived_since = since(entry)
        for _ in range(LIST_PAGES_PER_TURN):
            if self.stop.is_set() or deadline_reached():
                return
            params = {"limit": LIST_PAGE_SIZE, "archived": "true"}
            if entry.get("archived_after"):
                params["after"] = entry["archived_after"]
            try:
                page, after = self.crm.get_page(path, params)
            except CrmAccessError as exc:
                self._unavailable(spec, entry, exc, "Archived records")
                return
            except CrmError as exc:
                self._crm_failed(spec, entry, exc, "Archived records")
                return
            entry.pop("crm_failures", None)
            extracted = self.clock.now()
            for row in page:
                if not isinstance(row, dict) or not is_digits(row.get("id")):
                    continue
                archived_at = events.parse_instant(row.get("archivedAt"))
                if archived_at is None:
                    # Still deleted at the source, so it is reported rather than skipped.
                    self.summary.note("archived_without_archived_at")
                    archived_at = events.parse_instant(row.get("updatedAt")) or extracted
                if archived_since is not None and archived_at < archived_since:
                    continue
                self.emitter.record(spec.stream_id, events.make_record(
                    {"id": str(row["id"])}, archived_at, "DELETE", full=False, cleared=(),
                    deleted_at=events.to_iso(archived_at)), time_extracted=extracted)
            entry["archived_after"] = after
            if not after:
                entry["archived_done"] = True
                LOGGER.info("Baseline of %s: archived records read", spec.stream_id)
            self.emitter.state(self.state)
            if not after:
                return

    # Completion

    @staticmethod
    def _waiting_until(entry):
        """When a finished baseline can be called complete, or None if it isn't waiting for that."""
        if is_complete(entry):
            return None
        if entry.get("mode") == INCREMENTAL and not entry.get("archived_done"):
            return None
        last_event = events.parse_instant(entry.get("last_event_at"))
        if entry.get("status") == tap_state.BASELINE_BULK_REQUESTED:
            return last_event + EXPIRED_EVENT_QUIET if entry.get("status_unknown") and last_event else None
        if entry.get("status") != tap_state.BASELINE_DONE:
            return None
        success = events.parse_instant(entry.get("success_at"))
        if entry.get("method") == "bulk" and (success or last_event):
            return max(moment for moment in (success and success + READY_DELAY, last_event and last_event + EVENT_QUIET)
                       if moment)
        return events.parse_instant(entry.get("ready_at")) or events.EPOCH

    def _collecting_until(self, entry):
        """A complete bulk baseline's late events still go to the association re-read until then."""
        activated = events.parse_instant(entry.get("activated_at"))
        if entry.get("method") == "bulk" and activated is not None:
            return activated + EVENT_QUIET
        return None

    def stream_status(self, stream_id):
        entry = tap_state.baseline(self.state, stream_id)
        if is_complete(entry):
            collecting = self._collecting_until(entry)
            if collecting is not None and self.clock.now() < collecting:
                return associations.STREAM_IN_PROGRESS
            return associations.STREAM_COMPLETE
        if entry.get("status") == tap_state.BASELINE_UNAVAILABLE:
            return associations.STREAM_UNAVAILABLE
        return associations.STREAM_IN_PROGRESS

    def on_caught_up(self, specs, read_started):
        """
        A read that started at `read_started` found the journal caught up, so
        every snapshot event delivered before then has been emitted. Complete
        the baselines that were waiting for that, activating full ones.
        """
        changed = False
        for spec in specs:
            entry = self._entry(spec)
            ready_at = self._waiting_until(entry)
            if ready_at is None or read_started < ready_at:
                continue
            if entry.get("incomplete"):
                LOGGER.warning("Baseline of %s: complete, but it didn't read every row, so version %s is not "
                               "activated", spec.stream_id, entry.get("version"))
                self.summary.note("baselines_not_activated")
            elif entry.get("mode") == FULL and entry.get("version") is not None:
                self.emitter.activate_version(spec.stream_id, entry["version"])
                self.summary.note("versions_activated")
                LOGGER.info("Baseline of %s: complete; activated version %s", spec.stream_id, entry["version"])
            else:
                LOGGER.info("Baseline of %s: complete", spec.stream_id)
            entry.update(status=tap_state.BASELINE_DONE, complete=True,
                         activated_at=events.to_iso(self.clock.now()))
            changed = True
        if self.rereader and self.rereader.finish_if_complete(self.stream_status):
            changed = True
        tap_state.journal(self.state)[tap_state.CAUGHT_UP_AT] = events.to_iso(read_started)
        if changed:
            self.emitter.state(self.state)

    def seconds_until_ready(self, specs):
        """
        Seconds until the next baseline step that is only waiting for time: a
        finished baseline completing, a bulk snapshot or archived read that may
        start, or the association re-read closing. None when nothing is waiting.
        """
        now = self.clock.now()
        moments = []
        for spec in specs:
            entry = self._entry(spec)
            ready_at = self._waiting_until(entry)
            if ready_at is not None:
                moments.append(max(ready_at, now))
            later = []
            if entry.get("status") == tap_state.BASELINE_PENDING and spec.stream_id not in self._no_bulk:
                later.append(events.parse_instant(entry.get("bulk_not_before")))
            if self._archived_owed(entry) and spec.stream_id not in self._no_bulk:
                later.append(self._archived_not_before(entry))
            if self.rereader and self.rereader.is_collecting(spec.stream_id) and is_complete(entry):
                later.append(self._collecting_until(entry))
            moments.extend(moment for moment in later if moment is not None and moment > now)
        return min(moments).timestamp() - now.timestamp() if moments else None
