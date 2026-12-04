"""Singer messages out, and the counts behind the run summary."""
import collections
import contextlib
import json

import singer
from singer import metrics

LOGGER = singer.get_logger()


class RunSummary:
    def __init__(self):
        self.records = collections.Counter()
        self.events = collections.Counter()
        self.gated = {}
        self.notes = collections.Counter()
        self.unavailable = {}
        # Streams whose changes the journal delivered this run, whatever else of theirs was unavailable.
        self.read = set()
        # Stream id -> {"columns": [...], "reason": ...}: columns left empty this run, without failing it.
        self.unavailable_columns = {}
        # Stream id -> why its baseline couldn't get a bulk snapshot, which fails the run.
        self.no_bulk_snapshot = {}

    def note(self, what, count=1):
        self.notes[what] += count

    def gate(self, feature, reason):
        self.gated[feature] = reason

    def stream_unavailable(self, stream_id, reason):
        self.unavailable[stream_id] = reason

    def bulk_snapshot_unavailable(self, stream_id, reason):
        self.no_bulk_snapshot[stream_id] = reason

    def bulk_snapshot_requested(self, stream_id):
        self.no_bulk_snapshot.pop(stream_id, None)

    def stream_read(self, stream_id):
        self.read.add(stream_id)

    def progressed(self, stream_ids):
        """The streams of `stream_ids` that are healthy, emitted records, or had their journal changes read."""
        emitted = {stream_id for stream_id, _ in self.records}
        return {stream_id for stream_id in stream_ids
                if stream_id not in self.unavailable or stream_id in emitted or stream_id in self.read}

    def columns_unavailable(self, stream_id, columns, reason):
        self.unavailable_columns[stream_id] = {"columns": sorted(columns), "reason": reason}

    def as_dict(self):
        by_stream = collections.defaultdict(dict)
        for (stream_id, action), count in sorted(self.records.items()):
            by_stream[stream_id][action] = count
        return {
            "records": dict(by_stream),
            "events": dict(sorted(self.events.items())),
            "gated_features": dict(sorted(self.gated.items())),
            "unavailable_streams": dict(sorted(self.unavailable.items())),
            "unavailable_columns": dict(sorted(self.unavailable_columns.items())),
            "baselines_without_bulk_snapshot": dict(sorted(self.no_bulk_snapshot.items())),
            "notes": dict(sorted(self.notes.items())),
        }

    def log(self):
        LOGGER.info("Run summary: %s", json.dumps(self.as_dict(), sort_keys=True))


class Emitter:
    """Writes Singer messages and counts the records for the summary."""

    def __init__(self, summary, write=None):
        self.summary = summary
        self._write = write or singer.write_message
        self._versions = {}
        self._record_counters = {}
        self._open_counters = contextlib.ExitStack()
        self._observers = []

    def use_versions(self, versions):
        """Stream id -> table version, read at each record, so a version set later applies from then on."""
        self._versions = versions

    def observe(self, observer):
        """Call observer(stream id, record) after each RECORD is written."""
        self._observers.append(observer)

    def schema(self, spec):
        self._write(singer.SchemaMessage(stream=spec.stream_id, schema=spec.schema,
                                         key_properties=list(spec.key_properties)))

    def record(self, stream_id, record, time_extracted=None):
        self._write(singer.RecordMessage(stream=stream_id, record=record, version=self._versions.get(stream_id),
                                         time_extracted=time_extracted))
        self.summary.records[(stream_id, record.get("_hs_action"))] += 1
        counter = self._record_counters.get(stream_id)
        if counter is None:
            counter = self._open_counters.enter_context(metrics.record_counter(stream_id))
            self._record_counters[stream_id] = counter
        counter.increment()
        for observer in self._observers:
            observer(stream_id, record)

    def activate_version(self, stream_id, version):
        self._write(singer.ActivateVersionMessage(stream=stream_id, version=version))

    def state(self, state):
        # Not copied: singer.write_message serializes it at once. A writer that keeps messages copies it.
        self._write(singer.StateMessage(value=state))

    def close(self):
        """Logs each stream's final record_count metric."""
        self._open_counters.close()
        self._record_counters = {}
