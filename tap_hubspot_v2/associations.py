"""
Re-reading associations through CRM v4 after a baseline. There is no bulk
association export, so the tap collects the ids of every record a baseline
lists (an incremental one too, since an association change doesn't move a
record's last-modified time) and reads their current associations, for every
selected to-type, and the reverse direction toward a type whose own ids aren't
being collected.

The pending ids live in state, so a run that stops at max_run_seconds resumes
where it left off. STATE is written once per turn of reads, and the reads go
on past a turn while more than MAX_PENDING ids are pending, so the state stays
bounded. When the baselines cover every object stream, full or
incremental, the rows are emitted under a new table version and the stream's
ACTIVATE_VERSION follows once every id has been read.
"""
import singer

from tap_hubspot_v2 import events
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.crm_client import CrmError
from tap_hubspot_v2.http_util import is_digits

LOGGER = singer.get_logger()

BATCH_READ_LIMIT = 1000
# Chunks of ids read per turn, so the journal is read in between...
CHUNKS_PER_TURN = 10
# ...unless more ids than this are pending: then reads go on until they fit.
MAX_PENDING = 10000
BATCH_READ_PATH = "/crm/v4/associations/{}/{}/batch/read"
# A pair the API refuses outright. 400 is a pair of types that can't be associated, so
# it has no rows to re-read; 403 and 404 may hide rows, so they keep the version from
# being activated.
REFUSED_STATUS_CODES = (400, 403, 404)
INVALID_PAIR_STATUS = 400

STREAMS = "streams"
# Key -> ids still to read. A key is a from-type (read toward every selected type) or
# "<from-type>><to-type>" (read toward that type only).
PENDING = "pending"
VERSION = "version"
# "<from-type>><to-type>" -> the HTTP status the pair was refused with.
REFUSED = "refused"

# What Baseliner reports for a registered stream.
STREAM_COMPLETE = "complete"
STREAM_UNAVAILABLE = "unavailable"
STREAM_IN_PROGRESS = "in_progress"


def _pair_key(from_type, to_type):
    return "{}>{}".format(from_type, to_type)


class AssociationRereader:  # pylint: disable=too-many-instance-attributes
    def __init__(self, state, crm, routing, emitter, summary, clock, stop, skip=lambda record: False):
        self.state = state
        self.crm = crm
        self.routing = routing
        self.emitter = emitter
        self.summary = summary
        self.clock = clock
        self.stop = stop
        # record -> whether to leave it out, as for a contact deleted for GDPR.
        self.skip = skip
        self._known = None

    @property
    def enabled(self):
        return self.routing.associations is not None

    def _entry(self, create=False):
        journal = tap_state.journal(self.state)
        entry = journal.get(tap_state.ASSOCIATION_REREAD)
        if not isinstance(entry, dict):
            self._known = None
            if not create:
                return None
            entry = {VERSION: None, STREAMS: [], PENDING: {}, REFUSED: {}}
            journal[tap_state.ASSOCIATION_REREAD] = entry
        for key, kind in ((STREAMS, list), (PENDING, dict), (REFUSED, dict)):
            if not isinstance(entry.get(key), kind):
                entry[key] = kind()
        return entry

    def _close(self):
        tap_state.journal(self.state).pop(tap_state.ASSOCIATION_REREAD, None)
        self._known = None

    def register(self, stream_id):
        """Collect the imaged ids of this stream's baseline until it is complete."""
        if not self.enabled:
            return
        entry = self._entry(create=True)
        if stream_id not in entry[STREAMS]:
            entry[STREAMS].append(stream_id)

    def is_collecting(self, stream_id):
        entry = self._entry()
        return entry is not None and stream_id in entry[STREAMS]

    def has_pending(self):
        entry = self._entry()
        return entry is not None and any(entry[PENDING].values())

    def use_version(self, version):
        """Emit the re-read under `version`, which the associations stream carries from now on."""
        if not self.enabled:
            return
        self._entry(create=True)[VERSION] = version
        # Ids read under an earlier version are collected again, or the activation would sweep their rows.
        self._known = None
        tap_state.versions(self.state)[self.routing.associations.stream_id] = version

    def _registered_types(self, entry):
        return {spec.object_type_id for spec in self.routing.object_streams.values()
                if spec.stream_id in entry[STREAMS]}

    def _add(self, entry, key, object_ids):
        if self._known is None:
            # Built once, then kept in step, so collecting stays proportional to what is added.
            self._known = {pending_key: set(ids) for pending_key, ids in entry[PENDING].items()}
        known = self._known.setdefault(key, set())
        for object_id in object_ids:
            if object_id not in known:
                known.add(object_id)
                entry[PENDING].setdefault(key, []).append(object_id)

    def collect(self, objects):
        """Add (object type id, object id) pairs of registered streams to the pending ids."""
        entry = self._entry()
        if entry is None:
            return
        wanted = self._registered_types(entry)
        by_type = {}
        for object_type_id, object_id in objects:
            if object_type_id in wanted:
                by_type.setdefault(object_type_id, []).append(object_id)
        for object_type_id, object_ids in by_type.items():
            self._add(entry, object_type_id, object_ids)

    def collect_bulk(self, objects):
        """
        Add the ids a bulk snapshot of the tap's imaged, whether or not their
        stream's baseline is still collecting. An event delivered late, after
        the baseline was complete and the re-read's version activated, names a
        record whose association rows that activation swept, so they are read
        again, under the version the stream carries.
        """
        if not self.enabled or not objects:
            return
        entry = self._entry(create=True)
        for object_type_id in {object_type_id for object_type_id, _ in objects}:
            spec = self.routing.object_streams.get(object_type_id)
            if spec is not None and spec.stream_id not in entry[STREAMS]:
                entry[STREAMS].append(spec.stream_id)
        self.collect(objects)

    def forget(self, object_type_id, object_ids):
        """Stop re-reading these ids, as for contacts deleted for GDPR."""
        entry = self._entry()
        if entry is None:
            return
        gone = set(object_ids)
        for key, ids in entry[PENDING].items():
            if key.partition(">")[0] == object_type_id:
                ids[:] = [object_id for object_id in ids if object_id not in gone]
        self._known = None

    def _prune(self, entry):
        """Drop what belongs to object types no longer selected."""
        selected = {spec.stream_id for spec in self.routing.object_streams.values()}
        entry[STREAMS] = [stream_id for stream_id in entry[STREAMS] if stream_id in selected]
        for key in list(entry[PENDING]):
            from_type, _, to_type = key.partition(">")
            if from_type not in self.routing.object_streams or (to_type and to_type not in self.routing.object_streams):
                del entry[PENDING][key]
                self._known = None

    def drain(self, deadline_reached=lambda: False):
        """
        Read the pending ids' associations, 1000 ids at a time, for up to
        CHUNKS_PER_TURN chunks and then on while more than MAX_PENDING ids are
        pending, writing STATE once after them. Returns whether ids are left
        that could be read now.
        """
        return self._drain(deadline_reached, CHUNKS_PER_TURN, checkpoint=True)

    def trim(self, deadline_reached=lambda: False):
        """
        Read until no more than MAX_PENDING ids are pending, leaving STATE to
        the caller, so the STATE it writes holds a bounded list.
        """
        self._drain(deadline_reached, 0, checkpoint=False)

    def _drain(self, deadline_reached, chunks_per_turn, checkpoint):
        entry = self._entry()
        if entry is None:
            return False
        if not self.enabled:
            self._close()
            return False
        self._prune(entry)
        pending = entry[PENDING]
        chunks = 0
        more = False
        while pending:
            key = sorted(pending)[0]
            if not pending[key]:
                del pending[key]
                continue
            if self.stop.is_set() or deadline_reached():
                break
            if chunks >= chunks_per_turn and sum(len(ids) for ids in pending.values()) <= MAX_PENDING:
                more = True
                break
            chunk = pending[key][:BATCH_READ_LIMIT]
            if not self._read_chunk(entry, key, chunk):
                break
            del pending[key][:len(chunk)]
            if not pending[key]:
                del pending[key]
            chunks += 1
        if checkpoint and chunks:
            self.emitter.state(self.state)
        return more

    def _read_chunk(self, entry, key, ids):
        """Emit the chunk's associations. False when a read failed and should be retried."""
        from_type, _, only_to = key.partition(">")
        registered = self._registered_types(entry)
        for to_type in [only_to] if only_to else sorted(self.routing.object_streams):
            pair = _pair_key(from_type, to_type)
            if pair in entry[REFUSED]:
                continue
            try:
                to_ids = self._read_pair(from_type, to_type, ids)
            except CrmError as exc:
                if exc.status_code in REFUSED_STATUS_CODES:
                    LOGGER.warning("Associations from %s to %s can't be read, so they are not re-read: %s",
                                   from_type, to_type, exc)
                    entry[REFUSED][pair] = exc.status_code
                    self.summary.note("association_reread_pairs_refused")
                    continue
                LOGGER.warning("Re-reading associations from %s to %s failed; trying again later: %s",
                               from_type, to_type, exc)
                self.summary.note("association_reread_failures")
                return False
            # The rows toward a type whose own ids aren't collected (X to S, after S alone was
            # baselined) come from the ids this direction found.
            if not only_to and to_type not in registered and to_ids:
                # pylint: disable-next=arguments-out-of-order
                self._add(entry, _pair_key(to_type, from_type), sorted(to_ids))
        return True

    def _read_pair(self, from_type, to_type, ids):
        """Emit the associations from `ids` to `to_type`, and return the to-ids found."""
        path = BATCH_READ_PATH.format(from_type, to_type)
        inputs = [{"id": object_id} for object_id in ids]
        asked = set()
        found = set()
        while inputs:
            asked.update((item["id"], item.get("after")) for item in inputs)
            # Stamped with the read's start, so a REMOVED made while it ran still outranks its row.
            read_started = self.clock.now()
            data = self.crm.post(path, {"inputs": inputs})
            inputs = []
            for result in data.get("results") or []:
                if not isinstance(result, dict):
                    continue
                from_id = (result.get("from") or {}).get("id")
                if not is_digits(from_id):
                    continue
                for record in self._records(from_type, str(from_id), to_type, result.get("to") or [],
                                            read_started):
                    found.add(record["to_object_id"])
                    if self.skip(record):
                        self.summary.note("association_rows_suppressed_by_gdpr")
                        continue
                    self.emitter.record(self.routing.associations.stream_id, record, time_extracted=read_started)
                after = (((result.get("paging") or {}).get("next")) or {}).get("after")
                if after and (str(from_id), after) not in asked:
                    inputs.append({"id": str(from_id), "after": after})
        return found

    def _records(self, from_type, from_id, to_type, targets, read_at):
        columns_allowed = self.routing.associations.schema["properties"]
        for target in targets:
            if not isinstance(target, dict) or not is_digits(target.get("toObjectId")):
                continue
            for association_type in target.get("associationTypes") or []:
                if not isinstance(association_type, dict) or not is_digits(association_type.get("typeId")):
                    continue
                key = {
                    "from_object_type_id": from_type, "from_object_id": from_id,
                    "to_object_type_id": to_type, "to_object_id": str(target["toObjectId"]),
                    "association_type_id": int(association_type["typeId"]),
                }
                columns = {}
                if isinstance(association_type.get("category"), str) and \
                        "association_category" in columns_allowed:
                    columns["association_category"] = association_type["category"]
                # Partial, so is_primary, which this API doesn't return, keeps the value events gave it.
                yield events.make_record(key, read_at, events.SNAPSHOT, full=False, columns=columns)

    def finish_if_complete(self, stream_status):
        """
        Close the re-read once every registered stream's baseline is complete
        and no ids are pending, activating its version unless a stream was
        unavailable or a pair that may hold rows was refused.
        `stream_status(stream_id)` is one of the STREAM_* values. Returns
        whether the state changed.
        """
        entry = self._entry()
        if entry is None or any(entry[PENDING].values()):
            return False
        statuses = [stream_status(stream_id) for stream_id in entry[STREAMS]]
        if STREAM_IN_PROGRESS in statuses:
            return False
        version = entry.get(VERSION)
        if version is not None and self.enabled:
            hidden = sorted(pair for pair, status in entry[REFUSED].items() if status != INVALID_PAIR_STATUS)
            if STREAM_UNAVAILABLE in statuses or hidden:
                LOGGER.warning("Not activating associations version %s: %s, so some associations were not "
                               "re-read", version, "pairs {} were refused".format(hidden) if hidden
                               else "an object stream's baseline was unavailable")
                self.summary.note("association_version_not_activated")
            else:
                self.emitter.activate_version(self.routing.associations.stream_id, version)
                self.summary.note("versions_activated")
                LOGGER.info("Associations: activated version %s", version)
        self._close()
        return True
