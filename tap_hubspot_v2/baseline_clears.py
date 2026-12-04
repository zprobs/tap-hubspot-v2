"""
The journal's clears of each object stream whose baseline is in progress, so
a baseline row can't bring back a value cleared after it (docs/CONTRACT.md,
"Merge rule").

The target keeps one _hs_occurred_at per row, and an older record fills each
column that is NULL. A baseline row (a bulk snapshot's) can hold a value read
before a live change cleared it, with a stamp older than the clear. Loaded
after the clear, it would fill the cleared column with that value. So from
when a stream's baseline begins until it completes or is reset, each clear
the journal delivers for it is kept as (object id, property) -> the latest
clear's time, and a baseline row leaves out each property cleared after its
stamp. A value the journal sets is never NULL in the target, so an older row
can't overwrite it, and only clears are kept.

The clears live in the stream's baseline entry, since a bulk snapshot spans
runs, so they go when the entry is reset or the stream deselected, and are
dropped once the baseline is complete. At most MAX_TRACKED are kept over every
stream, the newest; an evicted clear can come back as before.
"""
import heapq

import singer

from tap_hubspot_v2 import baseline
from tap_hubspot_v2 import state as tap_state

LOGGER = singer.get_logger()

MAX_TRACKED = 50000
OVERFLOW = "baseline_clear_tracking_overflow"


def _clears(entry):
    """The entry's clears with malformed parts dropped, kept in the entry, or None when it has none."""
    clears = entry.get(tap_state.BASELINE_CLEARS)
    if clears is None:
        return None
    if not isinstance(clears, dict):
        del entry[tap_state.BASELINE_CLEARS]
        return None
    for object_id in list(clears):
        props = clears[object_id]
        if isinstance(props, dict):
            for name in [name for name, at in props.items()
                         if not isinstance(at, int) or isinstance(at, bool)]:
                del props[name]
        if not isinstance(props, dict) or not props:
            del clears[object_id]
    return clears


class BaselineClears:
    def __init__(self, state, routing, summary):
        self.state = state
        self.summary = summary
        self._streams = {type_id: spec.stream_id for type_id, spec in routing.object_streams.items()}
        # The clears dicts checked this run, by stream id, so each is checked once.
        self._checked = {}
        # How many clears are kept, or None before it is counted: an upper bound, since a reset drops some.
        self._count = None
        self._warned = False

    def _entries(self):
        """(object type id, baseline entry) of each stream whose baseline is in progress."""
        baselines = tap_state.journal(self.state)[tap_state.BASELINES]
        for type_id, stream_id in self._streams.items():
            entry = baselines.get(stream_id)
            if not isinstance(entry, dict):
                continue
            if baseline.is_complete(entry):
                entry.pop(tap_state.BASELINE_CLEARS, None)
                continue
            yield type_id, entry

    def _stored(self, stream_id, entry):
        clears = entry.get(tap_state.BASELINE_CLEARS)
        if clears is None or clears is not self._checked.get(stream_id):
            clears = _clears(entry)
            self._checked[stream_id] = clears
        return clears

    def forget_complete(self):
        """Drop the clears of the baselines that are complete."""
        for _ in self._entries():
            pass

    def tracked(self):
        """
        Object type id -> {object id: {property: epoch ms}} of each stream whose
        baseline is in progress, for events.records_for_batch. A complete
        baseline's clears are dropped here.
        """
        return {type_id: self._stored(self._streams[type_id], entry) or {} for type_id, entry in self._entries()}

    def record(self, clears):
        """Keep [(object type id, object id, property, epoch ms)], each property at its latest clear."""
        if not clears:
            return
        entries = dict(self._entries())
        if self._count is None:
            self._count = self._total(entries)
        for type_id, object_id, name, at in clears:
            entry = entries.get(type_id)
            if entry is None:
                continue
            stored = self._stored(self._streams[type_id], entry)
            if stored is None:
                stored = entry[tap_state.BASELINE_CLEARS] = {}
                self._checked[self._streams[type_id]] = stored
            props = stored.setdefault(object_id, {})
            if name not in props:
                self._count += 1
            props[name] = max(props.get(name, at), at)
        if self._count > MAX_TRACKED:
            self._count = self._total(entries)
            if self._count > MAX_TRACKED:
                self._evict(entries, self._count - MAX_TRACKED)
                self._count = MAX_TRACKED

    def _total(self, entries):
        return sum(len(props) for type_id, entry in entries.items()
                   for props in (self._stored(self._streams[type_id], entry) or {}).values())

    def _evict(self, entries, excess):
        """Drop the `excess` oldest clears."""
        kept = [(type_id, self._stored(self._streams[type_id], entry)) for type_id, entry in entries.items()]
        oldest = heapq.nsmallest(excess, ((at, type_id, object_id, name) for type_id, stored in kept if stored
                                          for object_id, props in stored.items() for name, at in props.items()))
        by_type = dict(kept)
        for _, type_id, object_id, name in oldest:
            props = by_type[type_id][object_id]
            del props[name]
            if not props:
                del by_type[type_id][object_id]
        self.summary.note(OVERFLOW, excess)
        if not self._warned:
            self._warned = True
            LOGGER.warning("More than %d journal clears are kept for baselines in progress, so the oldest are "
                           "dropped. A baseline row older than a dropped clear can bring the cleared value back.",
                           MAX_TRACKED)
