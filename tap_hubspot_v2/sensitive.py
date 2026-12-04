"""
Reading the values of selected sensitive columns. The journal never carries
them: an OBJECT subscription opted in with includeSensitivePropertiesChanged
only names the sensitive properties that changed, and a full image (a
snapshot) leaves them out, which empties them in the target. So each record a
selected sensitive property changed on, and each record a full image was
emitted for, is queued and read through CRM v3 batch read, which returns the
values to an app holding the type's sensitive-data read scopes.

The values are a partial record stamped with the newest _hs_occurred_at the
tap emitted for the record since it was queued, not with the read's time: the
values are at least as new as that, and a later stamp would make the journal
events still to come for the record look older than the row, so they would
only fill its empty columns.

The newest stamp emitted for each record is also remembered for this run, up
to EMITTED_KEPT records, so an id queued by a late event takes the stamp of a
record emitted for it in an earlier batch.

The queued ids and their stamps live in state, so a run that stops reads them
on the next one. STATE is written once per turn of reads, not per read: an id
read but not yet checkpointed is read again after a restart, which is harmless.
"""
import collections
import itertools

import singer

from tap_hubspot_v2 import discovery, events
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.crm_client import CrmError
from tap_hubspot_v2.http_util import is_digits

LOGGER = singer.get_logger()

BATCH_READ_LIMIT = 100
BATCH_READ_PATH = "/crm/v3/objects/{}/batch/read"
# Reads per turn, so the journal is read in between...
READS_PER_TURN = 10
# ...unless more ids than this are queued: then reads go on until they fit, which keeps the state bounded.
MAX_PENDING = 10000
# Records whose newest emitted stamp is remembered, least recently emitted forgotten first.
EMITTED_KEPT = 100000
REFUSED_SUB_CATEGORY = "SENSITIVE_DATA_PERMISSION_DENIED"
# A refusal about the request itself, which asking again would repeat.
DROPPED_STATUSES = (400, 404)


def _is_refused(exc):
    return exc.status_code == 403 or REFUSED_SUB_CATEGORY in str(exc)


class SensitiveReader:  # pylint: disable=too-many-instance-attributes
    def __init__(self, state, crm, routing, emitter, summary, clock, stop, redact):
        self.state = state
        self.crm = crm
        self.emitter = emitter
        self.summary = summary
        self.clock = clock
        self.stop = stop
        self.redact = redact
        self._specs = {type_id: spec for type_id, spec in routing.object_streams.items() if spec.sensitive_kinds}
        self._types_by_stream = {spec.stream_id: type_id for type_id, spec in self._specs.items()}
        # Object types whose reads were refused this run.
        self._refused = set()
        self._entry = None
        # (object type id, object id) -> the newest _hs_occurred_at emitted for it this run.
        self._emitted = collections.OrderedDict()

    @property
    def enabled(self):
        return bool(self._specs)

    def _pending(self):
        """
        Object type id -> {object id: stamp}, in the order queued: the live state
        entry, with what isn't a selected type's well-formed entry dropped.
        """
        journal = tap_state.journal(self.state)
        entry = journal.get(tap_state.SENSITIVE_READS)
        if entry is self._entry and entry is not None:
            return entry
        entry = entry if isinstance(entry, dict) else {}
        for type_id in list(entry):
            stamps = entry[type_id]
            if type_id not in self._specs or not isinstance(stamps, dict):
                del entry[type_id]
                continue
            for object_id in list(stamps):
                moment = events.parse_instant(stamps[object_id]) if isinstance(stamps[object_id], str) else None
                if moment is None or not is_digits(object_id):
                    del stamps[object_id]
                else:
                    stamps[object_id] = events.to_iso(moment)
        journal[tap_state.SENSITIVE_READS] = entry
        self._entry = entry
        return entry

    def add(self, objects):
        """
        Queue (object type id, object id, stamp) triples of streams with selected
        sensitive columns. A queued id keeps the latest of its stamps and of the
        stamps emitted for it this run: a stamp older than a row the target
        already has would only fill that row's empty columns.
        """
        if not self.enabled:
            return
        pending = self._pending()
        deleted = tap_state.gdpr_deleted(self.state)
        for type_id, object_id, stamp in objects:
            if type_id not in self._specs or (type_id == events.CONTACTS_TYPE_ID and object_id in deleted):
                continue
            if type_id in self._refused:
                self.summary.note("sensitive_reads_skipped")
                continue
            stamps = pending.setdefault(type_id, {})
            stamps[object_id] = max(stamps.get(object_id, stamp), self._emitted.get((type_id, object_id), stamp),
                                    stamp)

    def observe(self, stream_id, record):
        """
        A full image leaves the sensitive columns out, so it empties them in the
        target: queue a read at its stamp. Any other record of a queued id moves
        the id's stamp up to its own.
        """
        type_id = self._types_by_stream.get(stream_id)
        if not type_id:
            return
        stamp = record[discovery.OCCURRED_AT]
        self._remember(type_id, record["id"], stamp)
        if record.get(discovery.FULL_RECORD) is True and record.get(discovery.DELETED_AT) is None:
            self.add([(type_id, record["id"], stamp)])
            return
        stamps = self._pending().get(type_id)
        if stamps is not None and record["id"] in stamps:
            stamps[record["id"]] = max(stamps[record["id"]], stamp)

    def _remember(self, type_id, object_id, stamp):
        key = (type_id, object_id)
        emitted = self._emitted.pop(key, stamp)
        self._emitted[key] = max(emitted, stamp)
        if len(self._emitted) > EMITTED_KEPT:
            self._emitted.popitem(last=False)

    def drain(self, deadline_reached=lambda: False):
        """
        Read queued ids, 100 per request, for up to READS_PER_TURN requests and
        then on while more than MAX_PENDING are queued, writing STATE once
        after them. Returns whether ids are left that could be read now.
        """
        return self._drain(deadline_reached, READS_PER_TURN, checkpoint=True)

    def trim(self, deadline_reached=lambda: False):
        """
        Read until no more than MAX_PENDING ids are queued, leaving STATE to
        the caller, so the STATE it writes holds a bounded queue.
        """
        self._drain(deadline_reached, 0, checkpoint=False)

    def _drain(self, deadline_reached, reads_per_turn, checkpoint):
        if not self.enabled:
            tap_state.journal(self.state).pop(tap_state.SENSITIVE_READS, None)
            self._entry = None
            return False
        pending = self._pending()
        reads = 0
        more = False
        while True:
            for type_id in [type_id for type_id, ids in pending.items() if not ids]:
                del pending[type_id]
            if not pending or self.stop.is_set() or deadline_reached():
                break
            if reads >= reads_per_turn and sum(len(ids) for ids in pending.values()) <= MAX_PENDING:
                more = True
                break
            type_id = sorted(pending)[0]
            chunk = dict(itertools.islice(pending[type_id].items(), BATCH_READ_LIMIT))
            if not self._read(type_id, chunk):
                break
            for object_id in chunk:
                pending.get(type_id, {}).pop(object_id, None)
            reads += 1
        if checkpoint and reads:
            self.emitter.state(self.state)
        return more

    def _read(self, type_id, stamps):
        """
        Emit the sensitive values of the chunk's ids, each at its stamp. False
        when the read failed and should be tried again later.
        """
        spec = self._specs[type_id]
        names = sorted(spec.sensitive_kinds)
        deleted = tap_state.gdpr_deleted(self.state) if type_id == events.CONTACTS_TYPE_ID else {}
        ids = [object_id for object_id in stamps if object_id not in deleted]
        if not ids:
            return True
        read_started = self.clock.now()
        try:
            data = self.crm.post(BATCH_READ_PATH.format(type_id),
                                 {"properties": names, "inputs": [{"id": object_id} for object_id in ids]})
        except CrmError as exc:
            reason = tap_state.reason(self.redact(str(exc)))
            if _is_refused(exc):
                self._refuse(spec, reason)
                return True
            if exc.status_code in DROPPED_STATUSES:
                LOGGER.warning("Reading the sensitive columns of %d %s records was refused, so they are not "
                               "read: %s", len(ids), spec.stream_id, reason)
                self.summary.note("sensitive_reads_dropped", len(ids))
                return True
            LOGGER.warning("Reading the sensitive columns of %s failed; trying again later: %s", spec.stream_id,
                           reason)
            self.summary.note("sensitive_read_failures")
            return False
        for row in data.get("results") or []:
            if not isinstance(row, dict) or not isinstance(row.get("properties"), dict):
                continue
            object_id = str(row.get("id"))
            if object_id not in stamps:
                # A merged-away id read as its survivor, which a full image of its own queues.
                self.summary.note("sensitive_values_unmatched")
                continue
            properties = row["properties"]
            values = {name: properties[name] for name in names if name in properties}
            columns, cleared = events.convert_properties(values, spec, self.summary.events, spec.sensitive_kinds)
            if not columns and not cleared:
                self.summary.note("sensitive_values_missing")
                continue
            record = events.make_record({"id": object_id}, events.parse_instant(stamps[object_id]),
                                        events.SNAPSHOT, full=False, columns=columns, cleared=cleared)
            self.emitter.record(spec.stream_id, record, time_extracted=read_started)
        self.summary.note("sensitive_reads_sent")
        return True

    def _refuse(self, spec, reason):
        """The app can't read the type's sensitive values: say so once, and stop queueing them this run."""
        type_id = spec.object_type_id
        if type_id not in self._refused:
            self._refused.add(type_id)
            LOGGER.warning("The sensitive columns of %s (%s) can't be read, so they stay empty this run. The app "
                           "needs the sensitive-data read scopes for the type: %s", spec.stream_id,
                           ", ".join(sorted(spec.sensitive_kinds)), reason)
            self.summary.note("sensitive_properties_refused")
            self.summary.columns_unavailable(spec.stream_id, spec.sensitive_kinds, reason)
        dropped = self._entry.pop(type_id, {})
        self.summary.note("sensitive_reads_skipped", len(dropped))
