"""
Journal events to records, as docs/CONTRACT.md describes. Pure: no I/O.

Each event becomes its own record, in occurredAt order, and the target orders
them with its timestamp rule. Merging a batch's events per key would stamp a
stale retried event's columns with a newer event's time, so they would
overwrite fresher stored values. Only exact duplicates are dropped.
"""
import collections
import datetime
import json
import math
import re
from typing import List, Mapping, NamedTuple, Optional, Tuple

from dateutil import parser as dateutil_parser

from tap_hubspot_v2 import discovery, streams
from tap_hubspot_v2.http_util import is_digits
from tap_hubspot_v2.journal_client import is_object_type_id
from tap_hubspot_v2.streams import StreamSpec

UTC = datetime.timezone.utc
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=UTC)

OBJECT_ACTIONS = ("CREATE", "UPDATE", "DELETE", "MERGE", "RESTORE")
ASSOCIATION_ACTIONS = ("ASSOCIATION_ADDED", "ASSOCIATION_REMOVED")
LIST_ACTIONS = ("ADDED_TO_LIST", "REMOVED_FROM_LIST")
SNAPSHOT = "SNAPSHOT"
GDPR_DELETE = "GDPR_DELETE"
CONTACTS_TYPE_ID = "0-1"

EVENT_CRM_OBJECT = "crmObject"
EVENT_SNAPSHOT = "crmObjectSnapshot"
EVENT_ASSOCIATION = "association"
EVENT_LIST_MEMBERSHIP = "listMembership"
EVENT_GDPR = "gdprPrivacyDeletion"
KNOWN_EVENT_TYPES = (EVENT_CRM_OBJECT, EVENT_SNAPSHOT, EVENT_ASSOCIATION, EVENT_LIST_MEMBERSHIP, EVENT_GDPR)

INTEGER_PATTERN = re.compile(r"-?[0-9]+")

# The last-modified property of contacts, and of every other object type.
LAST_MODIFIED_PROPERTIES = ("lastmodifieddate", "hs_lastmodifieddate")
# A record's merged-away ids, semicolon-separated.
MERGED_IDS_PROPERTY = "hs_merged_object_ids"

# Count buckets. Every event lands in exactly one of routed / unknown_type /
# invalid / unrouted / other_portal, so none disappears from the run summary.
ROUTED = "routed"
UNKNOWN_TYPE = "unknown_type"
INVALID = "invalid"
UNROUTED = "unrouted"
OTHER_PORTAL = "other_portal"
DROPPED_PROPERTIES = "dropped_property_values"
# Totals beside the buckets: events read, and why some routed changes emitted no record.
READ = "read"
DUPLICATES_DROPPED = "duplicates_dropped"
SUPPRESSED_BY_GDPR = "suppressed_by_gdpr"
SNAPSHOTS_WITHOUT_PROPERTIES = "snapshots_without_properties"
# UPDATE events in which only sensitive properties changed, which carry nothing to emit.
SENSITIVE_ONLY_UPDATES = "sensitive_only_updates"
# Values a baseline row left out because the journal cleared them after the row's stamp.
BASELINE_VALUES_DROPPED = "baseline_values_dropped_after_clear"
# Snapshot events of a status id the tap didn't request: another integration's on the same app and
# portal, or one the tap forgot. Each is read as partial.
FOREIGN_SNAPSHOTS = "foreign_snapshots"
# Foreign snapshots without a last-modified value, whose occurredAt can be the request time of an export
# that lags behind it, so nothing says how new their values are and they emit no record.
FOREIGN_SNAPSHOTS_WITHOUT_MODIFIED = "foreign_snapshots_without_modified"
# The (object type id, object id) key fields by which an association or list membership row names a record.
GDPR_REFERENCES = (("from_object_type_id", "from_object_id"), ("to_object_type_id", "to_object_id"),
                   ("object_type_id", "object_id"))

# Properties WebhooksJournal's per-object snapshot leaves out on portals with sensitive data enabled
# (CrmObjectSnapshotService's SENSITIVE_PROPERTY_BLOCK_LIST), so such an image says nothing about them.
OBJECT_SNAPSHOT_OMITTED = frozenset(("hs_email_html", "hs_email_text", "hs_body_preview_html"))

# How a bulk snapshot's events are read, by the mode of the baseline that requested it.
BULK_FULL = "full"
BULK_INCREMENTAL = "incremental"


class BulkSnapshot(NamedTuple):
    """A bulk snapshot the tap requested, as its events are read."""
    mode: str
    # The image reflects the source at least as of this instant (the baseline's start, before the
    # pin), so its records are stamped no earlier. None: the event's occurredAt.
    floor: Optional[datetime.datetime] = None


# Values

def to_iso(moment):
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def to_millis(moment):
    return (moment - EPOCH) // datetime.timedelta(milliseconds=1)


def parse_instant(value):
    """An ISO-8601 string or epoch milliseconds as an aware UTC datetime, or None."""
    if isinstance(value, bool) or value is None or value == "":
        return None
    try:
        if isinstance(value, (int, float)) or (isinstance(value, str) and INTEGER_PATTERN.fullmatch(value)):
            return EPOCH + datetime.timedelta(milliseconds=int(value))
        if not isinstance(value, str):
            return None
        parsed = dateutil_parser.isoparse(value)
    except (ValueError, OverflowError, TypeError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def convert(value, kind):
    """A journal string as its column type, or the raw string when it doesn't convert."""
    if not isinstance(value, str):
        value = str(value).lower() if isinstance(value, bool) else str(value)
    if kind == streams.VALUE_DATETIME:
        moment = parse_instant(value)
        return to_iso(moment) if moment is not None else value
    if kind == streams.VALUE_NUMBER:
        try:
            if INTEGER_PATTERN.fullmatch(value):
                return int(value)
            number = float(value)
        except (ValueError, OverflowError):
            return value
        return number if math.isfinite(number) else value
    if kind == streams.VALUE_BOOLEAN:
        lowered = value.lower()
        if lowered in ("true", "false"):
            return lowered == "true"
        return value
    return value


def convert_properties(properties, spec, counts, kinds=None):
    """
    (columns, cleared names) from a property map, converted by `kinds` (the
    spec's value_kinds by default). Unknown or deselected properties are counted and dropped.
    """
    kinds = spec.value_kinds if kinds is None else kinds
    columns, cleared = {}, set()
    for name, value in properties.items():
        kind = kinds.get(name)
        if kind is None:
            counts[DROPPED_PROPERTIES] += 1
            continue
        if value is None or value == "":
            cleared.add(name)
        else:
            columns[name] = convert(value, kind)
    return columns, cleared


def merged_away_ids(properties, object_id):
    """The ids a snapshot's record absorbed by merging, without its own id."""
    value = properties.get(MERGED_IDS_PROPERTY)
    if not isinstance(value, str):
        return []
    ids = []
    for part in value.split(";"):
        part = part.strip()
        if is_digits(part) and part != object_id and part not in ids:
            ids.append(part)
    return ids


def drop_cleared(columns, clears, stamp):
    """
    Remove from a baseline row's columns each property `clears` ({property:
    epoch ms}) says the journal cleared after the row's stamp (epoch ms), and
    return how many. The row is older than the clear, so the target would
    otherwise fill the cleared column with the value the clear removed.
    """
    if not isinstance(clears, dict):
        return 0
    dropped = 0
    for name, cleared_at in clears.items():
        if name in columns and isinstance(cleared_at, int) and not isinstance(cleared_at, bool) \
                and cleared_at > stamp:
            del columns[name]
            dropped += 1
    return dropped


def modified_time(properties):
    """The latest of the record's last-modified values, or None."""
    moments = [parse_instant(properties.get(name)) for name in LAST_MODIFIED_PROPERTIES]
    moments = [moment for moment in moments if moment is not None]
    return max(moments) if moments else None


def snapshot_time(occurred_at, properties):
    """
    A snapshot's occurredAt is its request time (bulk) or the record's last
    create, merge or restore (per object), either of which can be older than
    property updates the image already holds. The image is at least as new as
    its own last-modified value, so the later of the two orders it correctly.
    """
    modified = modified_time(properties)
    return modified if modified is not None and modified > occurred_at else occurred_at


def names_deleted_contact(key_fields, deleted):
    """Whether an association or list membership row names a contact in `deleted`."""
    return any(key_fields.get(type_field) == CONTACTS_TYPE_ID and key_fields.get(id_field) in deleted
               for type_field, id_field in GDPR_REFERENCES)


# Routing

class Routing(NamedTuple):
    portal_id: int
    object_streams: Mapping[str, StreamSpec]
    associations: Optional[StreamSpec]
    list_memberships: Optional[StreamSpec]

    @classmethod
    def from_specs(cls, portal_id, specs):
        object_streams = {spec.object_type_id: spec for spec in specs
                          if spec.kind == discovery.KIND_CRM_OBJECT and spec.object_type_id}
        by_kind = {spec.kind: spec for spec in specs}
        return cls(int(portal_id), object_streams, by_kind.get(discovery.KIND_ASSOCIATIONS),
                   by_kind.get(discovery.KIND_LIST_MEMBERSHIPS))


class Change:
    """One event's effect on one row, rendered as one record."""
    __slots__ = ("stream_id", "key", "key_fields", "occurred_at", "action", "full", "columns", "cleared",
                 "deleted_at", "crm", "gdpr")

    def __init__(self, stream_id, key_fields, occurred_at, action, *, full=False, columns=None,
                 cleared=None, deleted_at=None, crm=True, gdpr=False):
        self.stream_id = stream_id
        self.key_fields = key_fields
        self.key = (stream_id,) + tuple(key_fields.values())
        self.occurred_at = occurred_at
        self.action = action
        self.full = full
        self.columns = dict(columns or {})
        self.cleared = set(cleared or ())
        self.deleted_at = deleted_at
        self.crm = crm
        self.gdpr = gdpr


class BatchResult(NamedTuple):
    # [(stream id, record)] in occurredAt order, then batch order.
    records: List[Tuple[str, dict]]
    # [(object type id, object id)] that need a per-object snapshot, in first-seen order.
    snapshot_requests: List[Tuple[str, str]]
    counts: collections.Counter
    # [(object type id, object id)] of the records a snapshot event imaged, in first-seen order.
    snapshot_ids: List[Tuple[str, str]]
    # The status ids of the tap's bulk snapshots that had events in the batch.
    bulk_status_ids: List[str]
    # The contact ids the batch's GDPR deletions name.
    gdpr_deleted_ids: List[str]
    # [(object type id, object id, the latest occurredAt as ISO)] whose selected sensitive properties
    # changed, in first-seen order.
    sensitive_reads: List[Tuple[str, str, str]] = []
    # [(object type id, object id, property, epoch ms)]: the batch's clears of streams whose baseline is in
    # progress, each at its latest.
    baseline_clears: List[Tuple[str, str, str, int]] = []
    # Values the batch's baseline rows left out, because the journal cleared them after the row's stamp.
    baseline_values_dropped: int = 0
    # [(object type id, object id)] a bulk snapshot of the tap's imaged, in first-seen order, for the
    # association re-read even after its baseline is complete.
    bulk_snapshot_ids: List[Tuple[str, str]] = []
    # The status ids of the tap's per-object snapshots that had events in the batch.
    object_status_ids: List[str] = []


def merged_changes(stream_id, survivor_id, merged_ids, occurred_at):
    """A delete row per merged-away id, pointing at the survivor."""
    return [Change(stream_id, {"id": merged_id}, occurred_at, "MERGE",
                   columns={discovery.MERGED_INTO: survivor_id}, deleted_at=to_iso(occurred_at))
            for merged_id in merged_ids]


def _event_type(event):
    return event.get("type") if isinstance(event.get("type"), str) else "<missing>"


class _Builder:  # pylint: disable=too-many-instance-attributes
    def __init__(self, routing, bulk_snapshots=None, baseline_clears=None, object_snapshots=None):
        self.routing = routing
        self.bulk_snapshots = bulk_snapshots or {}
        self.object_snapshots = object_snapshots or {}
        self.baseline_clears = baseline_clears or {}
        # (object type id, object id) -> {property: epoch ms} of this batch's clears.
        self.batch_clears = {}
        # [(object type id, change)] of the bulk snapshot rows, filtered once every clear is in.
        self.baseline_rows = []
        self.bulk_seen = {}
        self.bulk_imaged = {}
        self.object_seen = {}
        self.counts = collections.Counter()
        self.changes = []
        self.snapshot_requests = {}
        self.snapshot_ids = {}
        self.sensitive_reads = {}

    def _count(self, bucket, event_type=None):
        self.counts[bucket if event_type is None else "{}:{}".format(bucket, event_type)] += 1

    def _add(self, change):
        self.changes.append(change)

    def add_event(self, event):
        self._count(READ)
        if not isinstance(event, dict):
            self._count(INVALID, "<not an object>")
            return
        event_type = _event_type(event)
        if event_type not in KNOWN_EVENT_TYPES:
            self._count(UNKNOWN_TYPE, event_type)
            return
        occurred_at = parse_instant(event.get("occurredAt"))
        if occurred_at is None:
            self._count(INVALID, event_type)
            return
        portal_id = event.get("portalId")
        if not is_digits(portal_id):
            self._count(INVALID, event_type)
            return
        if int(portal_id) != self.routing.portal_id:
            self._count(OTHER_PORTAL)
            return
        handler = {
            EVENT_CRM_OBJECT: self._crm_object,
            EVENT_SNAPSHOT: self._snapshot,
            EVENT_ASSOCIATION: self._association,
            EVENT_LIST_MEMBERSHIP: self._list_membership,
            EVENT_GDPR: self._gdpr,
        }[event_type]
        outcome = handler(event, occurred_at)
        self._count(outcome, event_type)

    def _object_spec(self, event):
        """(spec, object id), (None, bucket) when the event can't be routed."""
        object_type_id, object_id = event.get("objectTypeId"), event.get("objectId")
        if not is_object_type_id(object_type_id) or not is_digits(object_id):
            return None, INVALID
        spec = self.routing.object_streams.get(object_type_id)
        if spec is None:
            return None, UNROUTED
        return spec, str(object_id)

    def _crm_object(self, event, occurred_at):
        action = event.get("action")
        if action not in OBJECT_ACTIONS:
            return INVALID
        spec, object_id = self._object_spec(event)
        if spec is None:
            return object_id
        key_fields = {"id": object_id}
        if action == "DELETE":
            self._add(Change(spec.stream_id, key_fields, occurred_at, action, deleted_at=to_iso(occurred_at)))
            return ROUTED
        property_changes = event.get("propertyChanges")
        if property_changes is None:
            property_changes = {}
        if not isinstance(property_changes, dict):
            return INVALID
        merged_ids = event.get("mergedObjectIds") or []
        if action == "MERGE" and not isinstance(merged_ids, list):
            return INVALID
        sensitive = event.get("sensitivePropertiesChanged")
        sensitive = sensitive if isinstance(sensitive, list) else []
        if any(isinstance(name, str) and name in spec.sensitive_kinds for name in sensitive):
            key = (spec.object_type_id, object_id)
            self.sensitive_reads[key] = max(self.sensitive_reads.get(key, occurred_at), occurred_at)
        if action == "UPDATE" and not property_changes and sensitive:
            # A record without columns would only move the row's _hs_occurred_at.
            self.counts[SENSITIVE_ONLY_UPDATES] += 1
            return ROUTED
        columns, cleared = convert_properties(property_changes, spec, self.counts)
        self._add(Change(spec.stream_id, key_fields, occurred_at, action, columns=columns, cleared=cleared))
        if cleared and spec.object_type_id in self.baseline_clears:
            clears = self.batch_clears.setdefault((spec.object_type_id, object_id), {})
            at = to_millis(occurred_at)
            for name in cleared:
                clears[name] = max(clears.get(name, at), at)
        if action == "MERGE":
            # The journal emits no DELETE for the records merged away.
            merged_ids = [str(merged_id) for merged_id in merged_ids
                          if is_digits(merged_id) and str(merged_id) != object_id]
            for change in merged_changes(spec.stream_id, object_id, merged_ids, occurred_at):
                self._add(change)
        if action in ("MERGE", "RESTORE"):
            self.snapshot_requests.setdefault((spec.object_type_id, object_id), None)
        return ROUTED

    def _snapshot(self, event, occurred_at):  # pylint: disable=too-many-return-statements
        if event.get("action") != SNAPSHOT:
            return INVALID
        spec, object_id = self._object_spec(event)
        if spec is None:
            return object_id
        properties = event.get("properties")
        if properties is None:
            properties = {}
        if not isinstance(properties, dict):
            return INVALID
        status_id = event.get("snapshotStatusId")
        status_id = status_id if isinstance(status_id, str) else None
        bulk = self.bulk_snapshots.get(status_id)
        bulk_mode = bulk.mode if bulk else None
        key = (spec.object_type_id, object_id)
        if bulk:
            self.bulk_seen.setdefault(status_id, None)
            self.bulk_imaged.setdefault(key, None)
            # A bulk event's occurredAt is its request time, after changes the image may lag behind.
            occurred_at = bulk.floor or occurred_at
        elif status_id in self.object_snapshots:
            self.object_seen.setdefault(status_id, None)
        else:
            return self._foreign_snapshot(spec, object_id, occurred_at, properties)
        if not properties:
            # Live: a bulk export lists a record whose properties haven't reached it yet with none, and
            # one filtered by updatedAfter lists every record, with none for those unchanged since.
            # Neither is an image, so the row is kept rather than emptied.
            self.counts[SNAPSHOTS_WITHOUT_PROPERTIES] += 1
            self.snapshot_ids.setdefault(key, None)
            if bulk_mode == BULK_INCREMENTAL:
                return ROUTED
            self._add(Change(spec.stream_id, {"id": object_id}, occurred_at, SNAPSHOT))
            if bulk_mode == BULK_FULL:
                self.snapshot_requests.setdefault(key, None)
            return ROUTED
        # An updatedAfter export carries only the properties changed since, so it is partial.
        full = bulk_mode != BULK_INCREMENTAL
        # A full image: a column it leaves out, empty ones included, is empty at the source.
        columns, cleared = convert_properties(properties, spec, self.counts)
        imaged_at = snapshot_time(occurred_at, properties)
        omitted = OBJECT_SNAPSHOT_OMITTED.intersection(spec.value_kinds).difference(properties) \
            if full and not bulk else ()
        if omitted:
            # Full but for the columns a per-object image may leave out, which stay as stored. The sensitive
            # columns are read as for a full image.
            full = False
            cleared = set(spec.value_kinds).difference(columns, omitted)
            if spec.sensitive_kinds:
                self.sensitive_reads[key] = max(self.sensitive_reads.get(key, imaged_at), imaged_at)
        image = Change(spec.stream_id, {"id": object_id}, imaged_at, SNAPSHOT, full=full, columns=columns,
                       cleared=() if full else cleared)
        self._add(image)
        if bulk and spec.object_type_id in self.baseline_clears:
            self.baseline_rows.append((spec.object_type_id, image))
        self._merged_away(spec, object_id, properties, imaged_at)
        self.snapshot_ids.setdefault(key, None)
        return ROUTED

    def _foreign_snapshot(self, spec, object_id, occurred_at, properties):
        """
        A snapshot the tap didn't request may be an updatedAfter export, which
        holds only changed properties, so it is partial and clears nothing. It
        is stamped at its own last-modified value, which it holds at least:
        its occurredAt can be its request time, after changes a bulk export
        lags behind. Without one, it emits only its merged-away delete rows.
        """
        self.counts[FOREIGN_SNAPSHOTS] += 1
        key = (spec.object_type_id, object_id)
        self.snapshot_ids.setdefault(key, None)
        if not properties:
            self.counts[SNAPSHOTS_WITHOUT_PROPERTIES] += 1
            return ROUTED
        imaged_at = modified_time(properties)
        if imaged_at is None:
            self.counts[FOREIGN_SNAPSHOTS_WITHOUT_MODIFIED] += 1
        else:
            columns, _ = convert_properties(properties, spec, self.counts)
            self._add(Change(spec.stream_id, {"id": object_id}, imaged_at, SNAPSHOT, columns=columns))
        self._merged_away(spec, object_id, properties, imaged_at or occurred_at)
        return ROUTED

    def _merged_away(self, spec, object_id, properties, imaged_at):
        # A merge the journal's MERGE event may not have covered, as after a gap.
        for change in merged_changes(spec.stream_id, object_id, merged_away_ids(properties, object_id), imaged_at):
            self._add(change)

    def drop_cleared_values(self):
        """
        Leave out of each bulk snapshot row the properties cleared after its
        stamp, by an earlier batch or by this one, since this batch's records
        go out in occurredAt order and an older row may precede its clear.
        Returns how many values were left out.
        """
        dropped = 0
        for type_id, change in self.baseline_rows:
            object_id = change.key_fields["id"]
            stamp = to_millis(change.occurred_at)
            dropped += drop_cleared(change.columns, self.baseline_clears[type_id].get(object_id), stamp)
            dropped += drop_cleared(change.columns, self.batch_clears.get((type_id, object_id)), stamp)
        return dropped

    def _gdpr(self, event, occurred_at):
        if event.get("action") != GDPR_DELETE:
            return INVALID
        object_type_id = event.get("objectTypeId", CONTACTS_TYPE_ID)
        if object_type_id != CONTACTS_TYPE_ID or not is_digits(event.get("objectId")):
            return INVALID
        spec = self.routing.object_streams.get(CONTACTS_TYPE_ID)
        if spec is None:
            return UNROUTED
        self._add(Change(spec.stream_id, {"id": str(event["objectId"])}, occurred_at,
                         GDPR_DELETE, full=True, deleted_at=to_iso(occurred_at), gdpr=True))
        return ROUTED

    def _association(self, event, occurred_at):
        action = event.get("action")
        spec = self.routing.associations
        from_type, to_type = event.get("fromObjectTypeId"), event.get("toObjectTypeId")
        from_id, to_id = event.get("fromObjectId"), event.get("toObjectId")
        type_id = event.get("associationTypeId")
        if (action not in ASSOCIATION_ACTIONS or not is_object_type_id(from_type) or not is_object_type_id(to_type)
                or not is_digits(from_id) or not is_digits(to_id) or not is_digits(type_id)):
            return INVALID
        if spec is None or from_type not in self.routing.object_streams or to_type not in self.routing.object_streams:
            return UNROUTED
        key_fields = {"from_object_type_id": from_type, "from_object_id": str(from_id),
                      "to_object_type_id": to_type, "to_object_id": str(to_id),
                      "association_type_id": int(type_id)}
        columns = {}
        if isinstance(event.get("associationCategory"), str):
            columns["association_category"] = event["associationCategory"]
        if isinstance(event.get("isPrimary"), bool):
            columns["is_primary"] = event["isPrimary"]
        columns = {name: value for name, value in columns.items() if name in spec.schema["properties"]}
        self._add(Change(spec.stream_id, key_fields, occurred_at, action, full=True,
                         columns=columns, crm=False,
                         deleted_at=to_iso(occurred_at) if action == "ASSOCIATION_REMOVED" else None))
        return ROUTED

    def _list_membership(self, event, occurred_at):
        action = event.get("action")
        spec = self.routing.list_memberships
        object_type_id, object_id, list_id = event.get("objectTypeId"), event.get("objectId"), event.get("listId")
        if (action not in LIST_ACTIONS or not is_object_type_id(object_type_id) or not is_digits(object_id)
                or not is_digits(list_id)):
            return INVALID
        if spec is None:
            return UNROUTED
        key_fields = {"list_id": str(list_id), "object_type_id": object_type_id, "object_id": str(object_id)}
        columns = {}
        if is_digits(event.get("listVersion")):
            columns["list_version"] = int(event["listVersion"])
        if isinstance(event.get("source"), str):
            columns["source"] = event["source"]
        columns = {name: value for name, value in columns.items() if name in spec.schema["properties"]}
        self._add(Change(spec.stream_id, key_fields, occurred_at, action, full=True,
                         columns=columns, crm=False,
                         deleted_at=to_iso(occurred_at) if action == "REMOVED_FROM_LIST" else None))
        return ROUTED


# Ordering

def order(changes, counts, gdpr_keys=frozenset(), deleted_contacts=frozenset()):
    """
    The changes in occurredAt order, ties in batch order, without exact
    duplicates. A key with a GDPR deletion, in the batch or in `gdpr_keys`,
    keeps only its GDPR records, and an association or list membership row
    naming a contact in `deleted_contacts` is dropped, so no personal data
    from around the deletion is emitted again.
    """
    gdpr_keys = set(gdpr_keys) | {change.key for change in changes if change.gdpr}
    seen = set()
    ordered = []
    for change in sorted(changes, key=lambda c: c.occurred_at):
        if (change.key in gdpr_keys and not change.gdpr) or \
                (not change.crm and names_deleted_contact(change.key_fields, deleted_contacts)):
            counts[SUPPRESSED_BY_GDPR] += 1
            continue
        record = render(change)
        identity = (change.stream_id, json.dumps(record, sort_keys=True, default=str))
        if identity in seen:
            counts[DUPLICATES_DROPPED] += 1
            continue
        seen.add(identity)
        ordered.append((change.stream_id, record))
    return ordered


def make_record(key_fields, occurred_at, action, *, full, columns=None, cleared=None, deleted_at=None):
    """
    Every record the tap emits: the key, the columns, then the metadata
    columns. `cleared` is None for records without _hs_cleared_properties.
    """
    record = dict(key_fields)
    record.update(columns or {})
    record[discovery.OCCURRED_AT] = to_iso(occurred_at)
    record[discovery.ACTION] = action
    record[discovery.FULL_RECORD] = full
    if cleared is not None:
        record[discovery.CLEARED] = json.dumps(sorted(cleared), separators=(",", ":")) if cleared else None
    record[discovery.DELETED_AT] = deleted_at
    return record


def render(change):
    return make_record(change.key_fields, change.occurred_at, change.action, full=change.full,
                       columns=None if change.gdpr else change.columns,
                       cleared=change.cleared if change.crm and not change.full else None,
                       deleted_at=change.deleted_at)


def records_for_batch(events, routing, bulk_snapshots=None,  # pylint: disable=too-many-arguments
                      gdpr_deleted=frozenset(), baseline_clears=None, object_snapshots=None):
    """
    Every event of one journal batch as records, one per event, exact duplicates
    dropped. `bulk_snapshots` maps the status id of each bulk snapshot the tap
    requested to its BulkSnapshot, and `object_snapshots` holds the status ids
    of the per-object snapshots it requested: a snapshot event of any other is
    read as partial. `gdpr_deleted` holds the contact ids deleted for GDPR in
    earlier batches, whose records are dropped too, along with the association
    and list membership rows that name them.
    `baseline_clears` maps the object type id of each stream whose baseline is
    in progress to the clears read for it so far, {object id: {property:
    epoch ms}}: its clears are collected, and its bulk snapshot rows leave out
    what was cleared after them.
    """
    builder = _Builder(routing, bulk_snapshots, baseline_clears, object_snapshots)
    for event in events:
        builder.add_event(event)
    dropped = builder.drop_cleared_values()
    contacts = routing.object_streams.get(CONTACTS_TYPE_ID)
    batch_deleted = [change.key_fields["id"] for change in builder.changes if change.gdpr]
    deleted = set(gdpr_deleted) | set(batch_deleted)
    gdpr_keys = {(contacts.stream_id, contact_id) for contact_id in deleted} if contacts else set()
    records = order(builder.changes, builder.counts, gdpr_keys, deleted)

    def kept(pair):
        return not (pair[0] == CONTACTS_TYPE_ID and pair[1] in deleted)
    return BatchResult(records, [pair for pair in builder.snapshot_requests if kept(pair)], builder.counts,
                       [pair for pair in builder.snapshot_ids if kept(pair)], list(builder.bulk_seen),
                       list(dict.fromkeys(batch_deleted)),
                       [pair + (to_iso(at),) for pair, at in builder.sensitive_reads.items() if kept(pair)],
                       [pair + (name, at) for pair, clears in builder.batch_clears.items() if kept(pair)
                        for name, at in clears.items()],
                       dropped, [pair for pair in builder.bulk_imaged if kept(pair)], list(builder.object_seen))
