"""
The sync: subscriptions, pin, baselines, then the journal read in batches,
with REST streams polled when due. See docs/CONTRACT.md.
"""
import collections
import datetime
import json
import time
from typing import NamedTuple, Optional

import singer

from tap_hubspot_v2 import (associations, baseline, baseline_clears, discovery, events, rest_streams, sensitive,
                            sources, subscriptions)
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.journal_client import (MAX_ENTRIES_PER_BATCH, MAX_SNAPSHOTS_PER_REQUEST, ClientError,
                                           JournalError, JournalFile, OffsetExpiredError, is_object_type_id,
                                           is_offset, is_uuid)
from tap_hubspot_v2.streams import selected_streams

LOGGER = singer.get_logger()

JOURNAL_RETENTION = datetime.timedelta(days=3)
# Allows for clock skew and the time between checking and reading.
EMPTY_JOURNAL_SAFETY_MARGIN = datetime.timedelta(hours=12)

DEFAULT_MAX_RUN_SECONDS = 3600
DEFAULT_POLL_INTERVAL_SECONDS = 30
DEFAULT_ENTRIES_PER_BATCH = 20
DEFAULT_REQUEST_TIMEOUT_SECONDS = 300
# How many of the offsets read this run are remembered to catch a journal that repeats itself.
READ_OFFSETS_KEPT = 1000
# A batch stops taking journal files once they add up to this many downloaded bytes, so
# 100 files of up to 64 MiB each can't all be held at once. A batch's events are held
# decoded, as changes and as records at the same time, several times their JSON size.
# A single file larger than this is a batch of its own.
MAX_BATCH_BYTES = 64 * 1024 * 1024
# A refusal with these statuses is about one of the objects asked for, so the request is split to find it.
SNAPSHOT_SPLIT_STATUSES = (400, 404, 422)


class StreamsUnavailableError(Exception):
    """Raised after the final STATE when no selected stream could be read at all."""


class BulkSnapshotUnavailableError(Exception):
    """Raised after the final STATE when an object stream's baseline could not get a bulk snapshot."""


class SystemClock:
    @staticmethod
    def now():
        return datetime.datetime.now(datetime.timezone.utc)

    @staticmethod
    def monotonic():
        return time.monotonic()

    @staticmethod
    def sleep(seconds, stop):
        """Sleep, waking early when the run is asked to stop."""
        if seconds > 0:
            stop.wait(seconds)


def _flag(value, name, default=False):
    """A bool from config, which some runners pass as a string."""
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    if str(value).lower() in ("true", "false"):
        return str(value).lower() == "true"
    raise ValueError("Config {} should be true or false".format(name))


def _number(config, name, default, minimum=0, maximum=None):
    value = config.get(name)
    if value is None or value == "":
        return default
    try:
        number = int(value)
    except (TypeError, ValueError):
        raise ValueError("Config {} should be a whole number".format(name)) from None
    if number < minimum or (maximum is not None and number > maximum):
        raise ValueError("Config {} should be between {} and {}".format(name, minimum, maximum or "any"))
    return number


def _bulk_delay(config):
    seconds = _number(config, "bulk_snapshot_delay_seconds",
                      int(baseline.DEFAULT_BULK_SNAPSHOT_DELAY.total_seconds()))
    minimum = int(baseline.MIN_BULK_SNAPSHOT_DELAY.total_seconds())
    if seconds < minimum:
        LOGGER.warning("Config bulk_snapshot_delay_seconds is %d, below the minimum the tap allows, so %d is used: "
                       "the bulk export's source can lag the CRM by many minutes, so a shorter delay can leave "
                       "changes made just before the pin out of the baseline", seconds, minimum)
        return minimum
    return seconds


def _instant(config, name):
    value = config.get(name)
    if value is None or value == "":
        return None
    moment = events.parse_instant(value) if isinstance(value, str) else None
    if moment is None:
        raise ValueError("Config {} should be an ISO-8601 date-time".format(name))
    return moment


class Settings(NamedTuple):
    max_run_seconds: int
    continuous: bool
    rest_poll_interval_seconds: int
    poll_interval_seconds: int
    entries_per_batch: int
    request_timeout: int
    portal_id: Optional[int]
    bulk_snapshot_delay_seconds: int
    delete_unused_subscriptions: bool
    # Where an incremental REST stream's first read begins.
    start_date: Optional[datetime.datetime] = None

    @classmethod
    def from_config(cls, config):
        portal_id = config.get("portal_id")
        if portal_id in (None, ""):
            portal_id = None
        else:
            portal_id = _number(config, "portal_id", None, minimum=1)
        return cls(
            max_run_seconds=_number(config, "max_run_seconds", DEFAULT_MAX_RUN_SECONDS, minimum=1),
            continuous=_flag(config.get("continuous"), "continuous"),
            rest_poll_interval_seconds=_number(config, "rest_poll_interval_seconds",
                                               rest_streams.DEFAULT_POLL_INTERVAL_SECONDS),
            poll_interval_seconds=_number(config, "poll_interval_seconds", DEFAULT_POLL_INTERVAL_SECONDS, minimum=1),
            entries_per_batch=_number(config, "journal_entries_per_batch", DEFAULT_ENTRIES_PER_BATCH, minimum=1,
                                      maximum=MAX_ENTRIES_PER_BATCH),
            request_timeout=_number(config, "request_timeout", DEFAULT_REQUEST_TIMEOUT_SECONDS, minimum=1),
            portal_id=portal_id,
            bulk_snapshot_delay_seconds=_bulk_delay(config),
            delete_unused_subscriptions=_flag(config.get("delete_unused_subscriptions"),
                                              "delete_unused_subscriptions", default=True),
            start_date=_instant(config, "start_date"),
        )


def _file_bytes(journal_file, file_events):
    """The downloaded size, or for a file whose size the client didn't give, its events re-serialized."""
    if isinstance(journal_file, JournalFile):
        return journal_file.byte_length
    return len(json.dumps(file_events, separators=(",", ":"), default=str))


def _chunks(items, size):
    for start in range(0, len(items), size):
        yield items[start:start + size]


class JournalReader:  # pylint: disable=too-many-instance-attributes
    def __init__(self, state, client, routing, emitter, summary, clock, entries_per_batch, rereader=None,
                 sensitive_reader=None, clears=None):
        self.state = state
        self.clears = clears
        self.rereader = rereader
        self.sensitive_reader = sensitive_reader
        self.client = client
        self.routing = routing
        self.emitter = emitter
        self.summary = summary
        self.clock = clock
        self.entries_per_batch = entries_per_batch
        self._read_offsets = set()
        self._read_order = collections.deque()
        self.max_batch_bytes = MAX_BATCH_BYTES

    def _journal(self):
        return tap_state.journal(self.state)

    def pin(self):
        """Pin the offset at latest, so everything after it is read from the journal."""
        pinned_at = events.to_iso(self.clock.now())
        offset = self.client.latest_offset()
        journal = self._journal()
        # None means the journal was empty when pinned: read from the earliest entry.
        journal[tap_state.OFFSET] = offset
        journal[tap_state.PINNED_AT] = pinned_at
        if offset is None:
            journal[tap_state.CONFIRMED_EMPTY_AT] = pinned_at
        else:
            journal.pop(tap_state.CONFIRMED_EMPTY_AT, None)
        LOGGER.info("Pinned the journal offset at %s", offset)
        self.emitter.state(self.state)

    def _entries(self):
        journal = self._journal()
        offset = journal.get(tap_state.OFFSET)
        if offset is not None:
            if not is_offset(offset):
                raise OffsetExpiredError("The stored journal offset is not one the journal issues")
            return self.client.entries_after(offset, self.entries_per_batch)
        # Reading from the earliest entry can't tell that entries added since the
        # journal was last seen empty have aged out, so that is tracked here.
        read_at = self.clock.now()
        seen_empty = events.parse_instant(journal.get(tap_state.CONFIRMED_EMPTY_AT))
        if seen_empty is None or read_at - seen_empty > JOURNAL_RETENTION - EMPTY_JOURNAL_SAFETY_MARGIN:
            raise OffsetExpiredError("The journal was last seen empty at {}, so entries added since may be "
                                     "gone".format(journal.get(tap_state.CONFIRMED_EMPTY_AT)))
        entries = self.client.entries_after(None, self.entries_per_batch)
        if not entries:
            journal[tap_state.CONFIRMED_EMPTY_AT] = events.to_iso(read_at)
        return entries

    def _next_offset(self, entries, requested):
        """A page that doesn't move past the offsets already read would be read forever, so that fails the run."""
        offset = entries[-1]["currentOffset"]
        if not is_offset(offset):
            raise JournalError("The journal returned an offset it does not issue")
        if offset == requested or offset in self._read_offsets:
            raise JournalError("The journal returned offset {} again after offset {}, so reading stopped".format(
                offset, requested))
        self._read_offsets.add(offset)
        self._read_order.append(offset)
        if len(self._read_order) > READ_OFFSETS_KEPT:
            self._read_offsets.discard(self._read_order.popleft())
        return offset

    def _download_events(self, entries):
        """(the events, the entries they came from): fewer entries when the byte cap was reached."""
        batch_events = []
        size = 0
        for index, entry in enumerate(entries):
            journal_file = self.client.download_entry(entry["url"])
            file_events = journal_file.get("journalEvents", [])
            if not isinstance(file_events, list):
                raise JournalError("A journal file's journalEvents is not a list")
            batch_events.extend(file_events)
            size += _file_bytes(journal_file, file_events)
            if size >= self.max_batch_bytes and index + 1 < len(entries):
                LOGGER.info("This batch reached %d bytes after %d of %d journal files; the rest are read next",
                            size, index + 1, len(entries))
                self.summary.note("batches_cut_at_byte_cap")
                return batch_events, entries[:index + 1]
        return batch_events, entries

    def read_batch(self, deadline_reached=lambda: False):
        """Read, emit and checkpoint one batch. Returns whether the journal is caught up."""
        requested = self._journal().get(tap_state.OFFSET)
        entries = self._entries()
        if not entries:
            return True
        batch_events, used = self._download_events(entries)
        offset = self._next_offset(used, requested)
        result = events.records_for_batch(batch_events, self.routing, baseline.bulk_snapshots(self.state),
                                          tap_state.gdpr_deleted(self.state),
                                          self.clears.tracked() if self.clears else None,
                                          tap_state.object_snapshot_ids(self.state))
        if result.counts[events.OTHER_PORTAL]:
            raise JournalError("The journal returned {} events for a portal other than {}, so nothing from these "
                               "entries was emitted".format(result.counts[events.OTHER_PORTAL],
                                                           self.routing.portal_id))
        self.summary.events.update(result.counts)
        if self.sensitive_reader:
            # Before the records, so each of a queued id's records raises its stamp.
            self.sensitive_reader.add(result.sensitive_reads)
        extracted = self.clock.now()
        for stream_id, record in result.records:
            self.emitter.record(stream_id, record, time_extracted=extracted)

        # Only after the batch's records are out, so a crash re-reads the batch.
        journal = self._journal()
        journal[tap_state.OFFSET] = offset
        journal.pop(tap_state.CONFIRMED_EMPTY_AT, None)
        tap_state.add_pending_snapshots(self.state, result.snapshot_requests)
        if self.clears:
            self.clears.record(result.baseline_clears)
        if result.baseline_values_dropped:
            self.summary.note(events.BASELINE_VALUES_DROPPED, result.baseline_values_dropped)
        baseline.note_bulk_events(self.state, result.bulk_status_ids, extracted)
        # After the batch, so a duplicate within it is still read as full; a later copy reads as partial.
        tap_state.forget_object_snapshots(self.state, result.object_status_ids)
        if result.gdpr_deleted_ids:
            tap_state.note_gdpr_deleted(self.state, result.gdpr_deleted_ids, events.to_iso(extracted))
            tap_state.remove_pending_snapshots(self.state, [(events.CONTACTS_TYPE_ID, contact_id)
                                                            for contact_id in result.gdpr_deleted_ids])
            if self.rereader:
                self.rereader.forget(events.CONTACTS_TYPE_ID, result.gdpr_deleted_ids)
        if self.rereader:
            self.rereader.collect(result.snapshot_ids)
            self.rereader.collect_bulk(result.bulk_snapshot_ids)
            self.rereader.trim(deadline_reached)
        if self.sensitive_reader:
            self.sensitive_reader.trim(deadline_reached)
        # After the queues are read down to their bounds, so this STATE doesn't carry a whole batch's ids.
        self.emitter.state(self.state)
        self.flush_snapshots()
        return len(used) == len(entries) and len(entries) < self.entries_per_batch

    def _request_snapshots(self, chunk):
        """
        Request the chunk's snapshots. A refusal that is about one object is
        split in halves until the refused objects are found, so one bad id
        doesn't drop the other 199; those are dropped, since asking again would
        only be refused again. Any other failure raises.
        """
        try:
            responses = self.client.request_object_snapshots(chunk)
        except ClientError as exc:
            if len(chunk) > 1 and exc.status_code in SNAPSHOT_SPLIT_STATUSES:
                half = len(chunk) // 2
                self._request_snapshots(chunk[:half])
                self._request_snapshots(chunk[half:])
                return
            LOGGER.warning("%d object snapshot requests were refused and are dropped: %s", len(chunk),
                           self.client.redact(exc))
            self.summary.note("snapshot_requests_refused", len(chunk))
            return
        self.summary.note("snapshot_requests_sent", len(chunk))
        status_ids = [item["snapshotStatusId"] for item in (responses if isinstance(responses, list) else [])
                      if isinstance(item, dict) and is_uuid(item.get("snapshotStatusId"))]
        if len(status_ids) < len(chunk):
            # Their events will be read as another integration's, so as partial.
            LOGGER.warning("%d of %d object snapshot requests returned no status id", len(chunk) - len(status_ids),
                           len(chunk))
            self.summary.note("snapshot_requests_without_status_id", len(chunk) - len(status_ids))
        forgotten = tap_state.note_object_snapshots(self.state, status_ids, events.to_iso(self.clock.now()))
        if forgotten:
            self.summary.note("object_snapshot_ids_forgotten", forgotten)

    def flush_snapshots(self):
        """Request the pending per-object snapshots, 200 at a time."""
        pending = tap_state.pending_snapshots(self.state)
        if not pending:
            return
        done = []
        for chunk in _chunks(pending, MAX_SNAPSHOTS_PER_REQUEST):
            try:
                self._request_snapshots(chunk)
            except JournalError as exc:
                LOGGER.warning("Object snapshot requests failed; %d stay pending for the next try: %s",
                               len(pending) - len(done), self.client.redact(exc))
                break
            done.extend(chunk)
        if done:
            tap_state.remove_pending_snapshots(self.state, done)
            self.emitter.state(self.state)


def _journal_wanted(routing):
    return bool(routing.object_streams or routing.associations or routing.list_memberships)


def _journal_stream_ids(specs):
    return [spec.stream_id for spec in specs if spec.kind != discovery.KIND_REST]


GDPR_KEY = "{}:{}".format(subscriptions.GDPR_PRIVACY_DELETION, events.CONTACTS_TYPE_ID)
BASELINED_KINDS = (discovery.KIND_CRM_OBJECT, discovery.KIND_LIST_MEMBERSHIPS)


def _warn_without_gdpr(routing, set_up, summary):
    """Without the GDPR subscription a deleted contact's data stays in the target, so every run says so."""
    if events.CONTACTS_TYPE_ID not in routing.object_streams or GDPR_KEY in set_up.active:
        return
    LOGGER.warning("GDPR deletions are NOT being received: the %s subscription is not in use (%s). A contact "
                   "deleted for GDPR keeps its data in the target until this is enabled for the app.",
                   GDPR_KEY, set_up.failed.get(GDPR_KEY, "not ACTIVE"))
    summary.note("gdpr_deletions_not_received")


def _retire_deselected(settings, state, client, specs, routing, wanted, emitter,  # pylint: disable=too-many-arguments
                       summary):
    """
    Delete the subscriptions (unless configured to only forget them) and forget
    the state of streams no longer selected. Returns the baselined streams
    (object streams and list_memberships) selected since the last run.
    """
    previous = tap_state.previously_selected(state)
    subscriptions.retire_unused(state, client, wanted, summary, lambda: emitter.state(state),
                                settings.delete_unused_subscriptions)
    tap_state.record_selection(state, _journal_stream_ids(specs), set(routing.object_streams))
    if previous is None:
        return set()
    return {spec.stream_id for spec in specs if spec.kind in BASELINED_KINDS and spec.stream_id not in previous}


def _check_specs(specs, settings):
    """The object type id goes into URLs, so a catalog edited by hand can't put anything else there."""
    for spec in specs:
        if spec.kind == discovery.KIND_CRM_OBJECT and not is_object_type_id(spec.object_type_id):
            raise ValueError("Catalog stream {} has object type id {!r}, which is not one HubSpot issues".format(
                spec.stream_id, spec.object_type_id))
    incremental = [spec.stream_id for spec in specs if spec.kind == discovery.KIND_REST
                   and sources.BY_ID[spec.stream_id].replication == sources.INCREMENTAL]
    if incremental and settings.start_date is None:
        raise ValueError("Config start_date is needed for {}: it is where their first read begins".format(
            ", ".join(incremental)))


def sync(settings, catalog, state, *, client, crm, emitter, summary, clock, stop):  # pylint: disable=too-many-locals
    specs = selected_streams(catalog)
    _check_specs(specs, settings)
    emitter.use_versions(tap_state.VersionLookup(state))
    LOGGER.info("Selected streams: %s", [spec.stream_id for spec in specs])
    for spec in specs:
        emitter.schema(spec)

    rest_specs = [spec for spec in specs if spec.kind == discovery.KIND_REST]
    deadline = clock.monotonic() + settings.max_run_seconds

    def seconds_left():
        return float("inf") if settings.continuous else deadline - clock.monotonic()

    def deadline_reached():
        return seconds_left() <= 0

    def poll_rest():
        """Returns whether a REST stream has more to read now."""
        return rest_streams.poll_due(state, rest_specs, crm, emitter, summary, clock,
                                     settings.rest_poll_interval_seconds, stop, settings.start_date,
                                     deadline_reached)

    routing = events.Routing.from_specs(client.portal_id, specs)
    if _journal_wanted(routing):
        _sync_journal(settings, state, specs, routing, client, crm, emitter, summary, clock, stop,
                      seconds_left, poll_rest)
    elif isinstance(tap_state.bookmarks(state).get(tap_state.JOURNAL_KEY), dict):
        # Nothing reads the journal any more, so the subscriptions an earlier selection needed go.
        tap_state.start(state, client.portal_id)
        _retire_deselected(settings, state, client, specs, routing, [], emitter, summary)
    if not _journal_wanted(routing) and settings.continuous:
        while not stop.is_set():
            if not poll_rest():
                clock.sleep(settings.poll_interval_seconds, stop)
    if not stop.is_set() and not settings.continuous:
        more_rest = poll_rest()
        while more_rest and not stop.is_set() and not deadline_reached():
            more_rest = poll_rest()
    emitter.state(state)
    _report_unavailable(specs, summary)
    return state


def _reasons(by_stream):
    return "; ".join("{}: {}".format(stream_id, why) for stream_id, why in sorted(by_stream.items()))


def _report_unavailable(specs, summary):
    """
    A run that read some of what is selected succeeds with a warning, so a
    scheduler that alerts on or pauses failed runs keeps running it while one
    stream is degraded. It fails, after the final STATE, only when nothing
    selected could be read, or when an object stream's baseline could not get
    a bulk snapshot: a baseline is only taken with one, so a cause that
    persists (the limit, the gate, or a refusal such as a missing scope) needs
    fixing.
    """
    summary.log()
    no_bulk = _reasons(summary.no_bulk_snapshot)
    if no_bulk:
        LOGGER.error("Baselines could not get a bulk snapshot, so the run fails: %s. Their journal changes were "
                     "still read. Each reason says when a bulk snapshot is asked for again and what fixes it.",
                     no_bulk)
    if summary.unavailable:
        reasons = _reasons(summary.unavailable)
        if not summary.progressed(spec.stream_id for spec in specs):
            raise StreamsUnavailableError("No selected stream could be read: {}".format(reasons))
        LOGGER.warning("Selected streams could not be read this run, and the rest were: %s", reasons)
    if no_bulk:
        raise BulkSnapshotUnavailableError("Baselines could not get a bulk snapshot: {}".format(no_bulk))


def _sync_journal(settings, state, specs, routing, client, crm, emitter, summary, clock, stop,
                  seconds_left, poll_rest):  # pylint: disable=too-many-arguments,too-many-locals
    tap_state.start(state, client.portal_id)
    tap_state.expire_gdpr_deleted(state, clock.now(), events.parse_instant)
    tap_state.expire_requested_snapshots(state, clock.now(), events.parse_instant)
    client.check_available()
    object_specs = [spec for spec in specs if spec.kind == discovery.KIND_CRM_OBJECT]
    object_ids = {spec.stream_id for spec in object_specs}
    # list_memberships has no snapshot in the journal, so it is baselined through REST, and only then.
    baselined = [spec for spec in specs if spec.kind in BASELINED_KINDS]

    def deadline_reached():
        return seconds_left() <= 0

    wanted = subscriptions.wanted_subscriptions(routing)
    newly_selected = _retire_deselected(settings, state, client, specs, routing, wanted, emitter, summary)
    set_up = subscriptions.set_up(state, client, wanted, clock, summary, stop, lambda: emitter.state(state))
    _warn_without_gdpr(routing, set_up, summary)
    # Changes the subscription in use didn't match never reached the journal, and a stream selected
    # since the last run missed every change while it wasn't. A rewritten ASSOCIATION subscription
    # loses its from-type's association changes, which only that type's baseline re-reads.
    rewritten = {routing.object_streams[item.object_type_id].stream_id for item in wanted
                 if item.subscription_type in (subscriptions.OBJECT, subscriptions.ASSOCIATION)
                 and item.state_key in set_up.written} | newly_selected
    if routing.list_memberships is not None and subscriptions.LIST_MEMBERSHIP in set_up.written:
        rewritten.add(routing.list_memberships.stream_id)
    emitter.state(state)
    ready = [spec for spec in object_specs
             if "{}:{}".format(subscriptions.OBJECT, spec.object_type_id) in set_up.active]
    if routing.list_memberships is not None and subscriptions.LIST_MEMBERSHIP in set_up.active:
        ready.append(routing.list_memberships)

    deleted = tap_state.gdpr_deleted(state)

    def gdpr_deleted_row(record):
        return any(record[side + "_object_type_id"] == events.CONTACTS_TYPE_ID
                   and record[side + "_object_id"] in deleted for side in ("from", "to"))

    rereader = associations.AssociationRereader(state, crm, routing, emitter, summary, clock, stop,
                                                skip=gdpr_deleted_row)
    sensitive_reader = sensitive.SensitiveReader(state, crm, routing, emitter, summary, clock, stop, client.redact)
    if sensitive_reader.enabled:
        emitter.observe(sensitive_reader.observe)
    clears = baseline_clears.BaselineClears(state, routing, summary)
    reader = JournalReader(state, client, routing, emitter, summary, clock, settings.entries_per_batch, rereader,
                           sensitive_reader, clears)
    baseliner = baseline.Baseliner(state, client, crm, emitter, summary, clock, stop, rereader,
                                   datetime.timedelta(seconds=settings.bulk_snapshot_delay_seconds), clears)
    if tap_state.has_offset(state):
        baseliner.begin([(spec, baseline.FULL, None) for spec in baselined if spec.stream_id in rewritten],
                        covers_every_stream=bool(object_ids) and object_ids <= rewritten)
    if stop.is_set():
        return
    if not tap_state.has_offset(state):
        # Before the pin, so a run that stops between the two still knows a baseline is owed.
        baseliner.begin([(spec, baseline.FULL, None) for spec in baselined], covers_every_stream=bool(object_ids))
        reader.pin()
    baseliner.advance(ready, deadline_reached)

    just_pinned = False
    journal_read = False
    while not stop.is_set():
        read_started = clock.now()
        try:
            caught_up = reader.read_batch(deadline_reached)
        except OffsetExpiredError as exc:
            if just_pinned:
                raise JournalError("The offset pinned this run is already not in the journal") from None
            just_pinned = True
            # Memberships have no updatedAfter to read changes from, so theirs is always full.
            plans = [(spec,) + (baseline.classify(state, spec.stream_id, clock.now()) if spec.stream_id in object_ids
                                else (baseline.FULL, None)) for spec in baselined]
            LOGGER.warning("%s. Changes since then may have aged out of the journal, so the offset is pinned "
                           "again and each object stream is recovered: %s", client.redact(exc),
                           {spec.stream_id: mode for spec, mode, _ in plans})
            summary.note("offset_expired")
            baseliner.begin(plans, covers_every_stream=bool(object_ids))
            reader.pin()
            baseliner.advance(ready, deadline_reached)
            continue
        just_pinned = False
        journal_read = True
        baseliner.advance(ready, deadline_reached)
        more_reread = rereader.drain(deadline_reached)
        more_sensitive = sensitive_reader.drain(deadline_reached)
        if caught_up:
            baseliner.on_caught_up(baselined, read_started)
            clears.forget_complete()
        # A CRM v3 read runs a few pages per turn, so the journal is read between them.
        more_baseline = baseliner.has_work(ready) and not deadline_reached()
        if settings.continuous:
            more_rest = poll_rest()
            if caught_up and not more_baseline and not more_rest and not more_sensitive and not more_reread:
                clock.sleep(settings.poll_interval_seconds, stop)
        elif caught_up or deadline_reached():
            if not caught_up:
                summary.note("stopped_at_max_run_seconds")
                break
            if more_baseline or more_sensitive or more_reread:
                continue
            # An incremental REST stream with pages left reads a few, then the journal is read again.
            if not deadline_reached() and poll_rest():
                continue
            # Baseline work that can finish within this run is waited for, so it doesn't take another run.
            wait = baseliner.seconds_until_ready(baselined)
            polling = baseliner.has_outstanding_work(baselined)
            if polling:
                wait = settings.poll_interval_seconds if wait is None else min(wait, settings.poll_interval_seconds)
            elif wait is None or wait >= seconds_left():
                break
            if deadline_reached():
                break
            clock.sleep(min(wait, seconds_left()), stop)
    reader.flush_snapshots()
    if journal_read:
        # Their changes were read, so a baseline or a list read that was unavailable doesn't make them unread.
        for item in wanted:
            if item.state_key in set_up.active and item.subscription_type != subscriptions.GDPR_PRIVACY_DELETION:
                for stream_id in item.stream_ids:
                    summary.stream_read(stream_id)
