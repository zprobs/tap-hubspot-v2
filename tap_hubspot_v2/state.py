"""
The tap's state. The journal's own state lives under bookmarks["_journal"]:
no stream id can start with an underscore, because custom object names start
with a letter. REST streams keep their bookmarks under their stream ids.
"""
import datetime

import singer

LOGGER = singer.get_logger()

JOURNAL_KEY = "_journal"

PORTAL_ID = "portal_id"
OFFSET = "offset"
PINNED_AT = "pinned_at"
CONFIRMED_EMPTY_AT = "confirmed_empty_at"
SUBSCRIPTIONS = "subscriptions"
BASELINES = "baselines"
PENDING_SNAPSHOTS = "pending_snapshots"
GATED = "gated"
# Object type id -> {"date": UTC day, "count": bulk snapshots requested that day}. It is kept apart
# from the baselines because HubSpot's daily cap outlives a deselected stream or a reset baseline.
BULK_USAGE = "bulk_usage"
# The last time a read found the journal caught up.
CAUGHT_UP_AT = "caught_up_at"
# Stream id -> the Singer table version its records carry.
VERSIONS = "versions"
ASSOCIATION_REREAD = "association_reread"
# Object type id -> the ids whose selected sensitive properties are still to be read.
SENSITIVE_READS = "sensitive_reads"
# The journal streams selected on the last run, to find those selected since.
SELECTED = "selected_streams"
# Contact id -> when the tap read its GDPR deletion. Its records are dropped from then on.
GDPR_DELETED = "gdpr_deleted"
# Longer than the journal's 3 days plus a bulk snapshot's window, so no later batch,
# baseline page or image still holds the contact's data.
GDPR_DELETED_TTL = datetime.timedelta(days=7)

# The snapshots the tap requested, by status id, so their events are read as they were asked for, even
# after the baseline that asked was reset, restarted or given up. The journal is per (app, portal) and
# Stitch runs every connection under one app, so a snapshot event of any other status id is another
# integration's. Bulk: status id -> {"mode", "floor" (ISO), "requested_at" (ISO)}. Per object:
# status id -> requested_at (ISO), in the order requested.
BULK_SNAPSHOT_IDS = "bulk_snapshot_ids"
OBJECT_SNAPSHOT_IDS = "object_snapshot_ids"
# An export runs for up to about 25 minutes and its events then stay in the journal for 3 days, so
# none can be read after this.
REQUESTED_SNAPSHOTS_TTL = datetime.timedelta(days=7)
# Past this many, the oldest per-object ids are forgotten, and their events are read as another
# integration's: partial, which can leave a value the image would have cleared. An id is also
# forgotten once its event is read, so the map holds only the requests still outstanding.
MAX_OBJECT_SNAPSHOT_IDS = 5000

# In an object stream's baseline entry while it is in progress: object id -> {property: epoch ms of the
# latest journal clear}. See baseline_clears.py.
BASELINE_CLEARS = "journal_clears"

# Baseline statuses of an object stream.
BASELINE_PENDING = "pending"
BASELINE_BULK_REQUESTED = "bulk_requested"
BASELINE_LIST_IN_PROGRESS = "list_in_progress"
BASELINE_DONE = "done"
BASELINE_UNAVAILABLE = "unavailable"

# Error text kept in state is cut to this many characters, so a long response body can't bloat it.
MAX_REASON_LENGTH = 1024

REST_LAST_POLLED_AT = "last_polled_at"
REST_LAST_FAILED_AT = "last_failed_at"
REST_LAST_FAILURE = "last_failure"
REST_VERSION = "version"
# An incremental REST stream: everything before the cursor has been read, and the
# window or poll a run stopped in the middle of resumes where it stopped.
REST_CURSOR = "cursor"
REST_OFFSET = "offset"
REST_WINDOW_END = "window_end"
REST_POLL = "poll"


def reason(text):
    """Error text as it is stored in state."""
    text = str(text)
    return text if len(text) <= MAX_REASON_LENGTH else text[:MAX_REASON_LENGTH - 3] + "..."


def _pair(item):
    """An (object type id, object id) pair from state, or None when the item is malformed."""
    if isinstance(item, (list, tuple)) and len(item) == 2 and all(isinstance(part, str) for part in item):
        return tuple(item)
    return None


def bookmarks(state):
    if not isinstance(state.get("bookmarks"), dict):
        state["bookmarks"] = {}
    return state["bookmarks"]


def journal(state):
    return bookmarks(state)[JOURNAL_KEY]


def start(state, portal_id):
    """
    Make the journal state usable for the portal. State that is malformed or
    belongs to another portal is dropped, with its subscriptions forgotten, not deleted.
    """
    stored = bookmarks(state).get(JOURNAL_KEY)
    if isinstance(stored, dict) and stored.get(PORTAL_ID) == portal_id:
        for key in (SUBSCRIPTIONS, BASELINES, GATED, VERSIONS, BULK_USAGE):
            if not isinstance(stored.get(key), dict):
                stored[key] = {}
        if not isinstance(stored.get(PENDING_SNAPSHOTS), list):
            stored[PENDING_SNAPSHOTS] = []
        return stored
    if isinstance(stored, dict):
        LOGGER.warning("Journal state belongs to portal %s, not %s; starting over",
                       stored.get(PORTAL_ID), portal_id)
    elif stored is not None:
        LOGGER.warning("Journal state is not a JSON object; starting over")
    fresh = {PORTAL_ID: portal_id, SUBSCRIPTIONS: {}, BASELINES: {}, PENDING_SNAPSHOTS: [], GATED: {}, VERSIONS: {},
             BULK_USAGE: {}}
    bookmarks(state)[JOURNAL_KEY] = fresh
    return fresh


def previously_selected(state):
    """The journal stream ids selected on the last run, or None when the state doesn't say."""
    selected = journal(state).get(SELECTED)
    if isinstance(selected, list) and all(isinstance(item, str) for item in selected):
        return set(selected)
    return None


def record_selection(state, stream_ids, object_type_ids):
    """Keep the selection, and drop what belonged to streams no longer selected."""
    stored = journal(state)
    previous = previously_selected(state)
    if previous is not None:
        for stream_id in previous - set(stream_ids):
            stored[BASELINES].pop(stream_id, None)
            stored[VERSIONS].pop(stream_id, None)
    stored[PENDING_SNAPSHOTS] = [list(pair) for pair in pending_snapshots(state) if pair[0] in object_type_ids]
    stored[SELECTED] = sorted(stream_ids)


def gdpr_deleted(state):
    """Contact id -> when its GDPR deletion was read. A live view, kept in state."""
    stored = journal(state)
    if not isinstance(stored.get(GDPR_DELETED), dict):
        stored[GDPR_DELETED] = {}
    return stored[GDPR_DELETED]


def note_gdpr_deleted(state, contact_ids, at):
    deleted = gdpr_deleted(state)
    for contact_id in contact_ids:
        deleted.setdefault(contact_id, at)


def expire_gdpr_deleted(state, now, parse_instant):
    """Forget the deletions read longer ago than the TTL. A malformed time is expired too."""
    deleted = gdpr_deleted(state)
    for contact_id, at in list(deleted.items()):
        moment = parse_instant(at)
        if moment is None or now - moment > GDPR_DELETED_TTL:
            del deleted[contact_id]


def _journal_dict(state, key):
    stored = journal(state)
    if not isinstance(stored.get(key), dict):
        stored[key] = {}
    return stored[key]


def bulk_snapshot_ids(state):
    """Status id -> {"mode", "floor", "requested_at"} of the bulk snapshots requested. Malformed entries are dropped."""
    requested = _journal_dict(state, BULK_SNAPSHOT_IDS)
    for status_id in [status_id for status_id, entry in requested.items()
                      if not isinstance(entry, dict) or not isinstance(entry.get("mode"), str)]:
        del requested[status_id]
    return requested


def note_bulk_snapshot(state, status_id, mode, floor, requested_at):
    bulk_snapshot_ids(state)[status_id] = {"mode": mode, "floor": floor, "requested_at": requested_at}


def object_snapshot_ids(state):
    """Status id -> when it was requested, of the per-object snapshots requested. A live view."""
    return _journal_dict(state, OBJECT_SNAPSHOT_IDS)


def note_object_snapshots(state, status_ids, requested_at):
    """Keep the status ids, forgetting the oldest past the cap. Returns how many were forgotten."""
    requested = object_snapshot_ids(state)
    for status_id in status_ids:
        requested.pop(status_id, None)
        requested[status_id] = requested_at
    excess = max(len(requested) - MAX_OBJECT_SNAPSHOT_IDS, 0)
    for status_id in list(requested)[:excess]:
        del requested[status_id]
    return excess


def forget_object_snapshots(state, status_ids):
    requested = object_snapshot_ids(state)
    for status_id in status_ids:
        requested.pop(status_id, None)


def expire_requested_snapshots(state, now, parse_instant):
    """Forget the snapshots requested longer ago than the TTL. A malformed time is expired too."""
    for requested, requested_at in ((bulk_snapshot_ids(state), lambda entry: entry.get("requested_at")),
                                    (object_snapshot_ids(state), lambda at: at)):
        for status_id, entry in list(requested.items()):
            moment = parse_instant(requested_at(entry))
            if moment is None or now - moment > REQUESTED_SNAPSHOTS_TTL:
                del requested[status_id]


def has_offset(state):
    return OFFSET in journal(state)


def baseline(state, stream_id):
    baselines = journal(state)[BASELINES]
    entry = baselines.get(stream_id)
    if not isinstance(entry, dict):
        entry = {"status": BASELINE_PENDING}
        baselines[stream_id] = entry
    return entry


def _reset(state, stream_id, kept_keys, **values):
    entry = baseline(state, stream_id)
    kept = {key: entry[key] for key in kept_keys if key in entry}
    entry.clear()
    entry.update(kept, status=BASELINE_PENDING)
    entry.update({key: value for key, value in values.items() if value is not None})


def reset_baseline(state, stream_id, mode=None, version=None, gap_from=None, began_at=None):
    """Mark the stream as needing a baseline of the given mode."""
    _reset(state, stream_id, (), mode=mode, version=version, gap_from=gap_from,
           began_at=began_at)


def restart_baseline(state, stream_id):
    """Start the same baseline over, as after a failed bulk snapshot."""
    _reset(state, stream_id, ("mode", "version", "gap_from", "archived_after", "archived_done", "began_at",
                              "bulk_not_before", "unavailable_count", BASELINE_CLEARS))


def _usage_count(usage, object_type_id, today):
    entry = usage.get(object_type_id)
    if isinstance(entry, dict) and entry.get("date") == today and isinstance(entry.get("count"), int) \
            and not isinstance(entry.get("count"), bool):
        return entry["count"]
    return 0


def bulk_used(state, object_type_id, today):
    """
    The bulk snapshots requested for the object type on the UTC day `today` (an ISO date).
    Entries of other days, and malformed ones, are dropped.
    """
    usage = journal(state)[BULK_USAGE]
    for key in [key for key in usage if _usage_count(usage, key, today) == 0]:
        del usage[key]
    return _usage_count(usage, object_type_id, today)


def set_bulk_used(state, object_type_id, today, count):
    journal(state)[BULK_USAGE][object_type_id] = {"date": today, "count": count}


def adopt_bulk_count(state, stream_id, object_type_id):
    """Move the day's bulk count that older state kept in the stream's baseline into the journal's usage."""
    entry = journal(state)[BASELINES].get(stream_id)
    if not isinstance(entry, dict) or "bulk_day" not in entry and "bulk_count" not in entry:
        return
    day, count = entry.pop("bulk_day", None), entry.pop("bulk_count", None)
    if isinstance(day, str) and isinstance(count, int) and not isinstance(count, bool):
        usage = journal(state)[BULK_USAGE]
        set_bulk_used(state, object_type_id, day, max(count, _usage_count(usage, object_type_id, day)))


def versions(state):
    return journal(state)[VERSIONS]


def add_pending_snapshots(state, objects):
    pending = journal(state)[PENDING_SNAPSHOTS]
    seen = {_pair(item) for item in pending}
    for object_type_id, object_id in objects:
        if (object_type_id, object_id) not in seen:
            seen.add((object_type_id, object_id))
            pending.append([object_type_id, object_id])


def pending_snapshots(state):
    return [pair for pair in map(_pair, journal(state)[PENDING_SNAPSHOTS]) if pair is not None]


def remove_pending_snapshots(state, objects):
    """Drop the given pairs, and any malformed entry."""
    done = set(objects)
    journal(state)[PENDING_SNAPSHOTS] = [list(pair) for pair in map(_pair, journal(state)[PENDING_SNAPSHOTS])
                                         if pair is not None and pair not in done]


def note_gated(state, feature, why, at):
    journal(state)[GATED][feature] = {"noted_at": at, "reason": reason(why)}


def clear_gated(state, feature):
    journal(state)[GATED].pop(feature, None)


def _version_value(value):
    return value if isinstance(value, int) and not isinstance(value, bool) else None


class VersionLookup:
    """
    Stream id -> the table version its records carry, read at each record: a
    journal stream's from the journal state, a REST stream's from its bookmark.
    """

    def __init__(self, state):
        self.state = state

    def get(self, stream_id, default=None):
        stored = bookmarks(self.state).get(JOURNAL_KEY)
        if isinstance(stored, dict) and isinstance(stored.get(VERSIONS), dict) and stream_id in stored[VERSIONS]:
            return _version_value(stored[VERSIONS][stream_id])
        entry = bookmarks(self.state).get(stream_id)
        if isinstance(entry, dict) and _version_value(entry.get(REST_VERSION)) is not None:
            return entry[REST_VERSION]
        return default


def rest_bookmark(state, stream_id):
    entry = bookmarks(state).get(stream_id)
    if not isinstance(entry, dict):
        entry = {}
        bookmarks(state)[stream_id] = entry
    return entry
