"""Fakes and builders shared by the tests. Nothing here touches the network."""
import copy
import datetime
import threading
import uuid
from unittest.mock import MagicMock

import singer
from dateutil import parser as dateutil_parser
from jsonschema import Draft4Validator, FormatChecker

from tap_hubspot_v2 import discovery
from tap_hubspot_v2.http_util import redact
from tap_hubspot_v2.journal_client import ClientError, JournalError
from tap_hubspot_v2.output import Emitter, RunSummary

PORTAL_ID = 123


def utc(*args):
    return datetime.datetime(*args, tzinfo=datetime.timezone.utc)


def off(name):
    """A journal offset, which the journal issues as a UUID."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, "offset-" + name))


def status_id(name):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, "status-" + name))


def response(status_code, body=None, text="", headers=None):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = body
    resp.text = text
    resp.headers = headers or {}
    return resp


def iso(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# Events

def crm_event(action, object_id, occurred_at, object_type_id="0-1", changes=None, merged=None, portal_id=PORTAL_ID):
    return {"type": "crmObject", "portalId": portal_id, "occurredAt": occurred_at, "objectTypeId": object_type_id,
            "objectId": object_id, "propertyChanges": changes or {}, "action": action,
            "mergedObjectIds": merged or []}


def snapshot_event(object_id, occurred_at, properties, object_type_id="0-1", snapshot_status_id=None):
    return {"type": "crmObjectSnapshot", "portalId": PORTAL_ID, "occurredAt": occurred_at, "appId": 9,
            "objectTypeId": object_type_id, "objectId": object_id, "properties": properties, "action": "SNAPSHOT",
            "snapshotStatusId": snapshot_status_id or status_id("s")}


def association_event(action, from_type, from_id, to_type, to_id, occurred_at, type_id=1):
    return {"type": "association", "portalId": PORTAL_ID, "occurredAt": occurred_at, "fromObjectTypeId": from_type,
            "fromObjectId": from_id, "toObjectTypeId": to_type, "toObjectId": to_id, "associationTypeId": type_id,
            "associationCategory": "HUBSPOT_DEFINED", "isPrimary": False, "action": action}


def list_event(action, list_id, object_id, occurred_at, object_type_id="0-1"):
    return {"type": "listMembership", "portalId": PORTAL_ID, "occurredAt": occurred_at,
            "objectTypeId": object_type_id, "objectId": object_id, "listId": list_id, "listVersion": 4,
            "source": "MANUAL", "action": action}


def gdpr_event(object_id, occurred_at):
    return {"type": "gdprPrivacyDeletion", "portalId": PORTAL_ID, "occurredAt": occurred_at, "objectTypeId": "0-1",
            "objectId": object_id, "action": "GDPR_DELETE"}


# Catalogs

CONTACT_PROPERTIES = [
    {"name": "email", "type": "string"},
    {"name": "firstname", "type": "string"},
    {"name": "lastname", "type": "string"},
    {"name": "lastmodifieddate", "type": "datetime"},
    {"name": "birthday", "type": "date"},
    {"name": "num_employees", "type": "number"},
    {"name": "is_vip", "type": "bool"},
    {"name": "ssn", "type": "string", "dataSensitivity": "highly_sensitive"},
    {"name": "salary", "type": "number", "dataSensitivity": "sensitive"},
]
COMPANY_PROPERTIES = [{"name": "name", "type": "string"}, {"name": "domain", "type": "string"}]


def properties_answer(properties):
    """A FakeCrm answer for GET /crm/v3/properties: like the API, one sensitivity level per call."""
    def answer(params):
        level = (params or {}).get("dataSensitivity", "non_sensitive")
        return {"results": [prop for prop in properties if prop.get("dataSensitivity", "non_sensitive") == level]}
    return answer


def select(entry, deselect_fields=(), select_fields=()):
    entry = copy.deepcopy(entry)
    for item in entry["metadata"]:
        if not item["breadcrumb"]:
            item["metadata"]["selected"] = True
        elif item["breadcrumb"][-1] in deselect_fields:
            item["metadata"]["selected"] = False
        elif item["breadcrumb"][-1] in select_fields:
            item["metadata"]["selected"] = True
    return entry


def catalog(*names, deselect_fields=(), select_fields=()):
    """A catalog with the named streams selected. A sensitive column (contacts' ssn) only with select_fields."""
    entries = [
        discovery.object_stream_entry("contacts", "0-1", CONTACT_PROPERTIES),
        discovery.object_stream_entry("companies", "0-2", COMPANY_PROPERTIES),
        discovery.object_stream_entry("deals", "0-3", [{"name": "dealname", "type": "string"}]),
        discovery.associations_entry(),
        discovery.list_memberships_entry(),
    ] + discovery.rest_entries()
    return {"streams": [select(entry, deselect_fields, select_fields) if entry["tap_stream_id"] in names else entry
                        for entry in entries]}


# Output

FORMAT_CHECKER = FormatChecker()


@FORMAT_CHECKER.checks("date-time", raises=ValueError)
def _is_date_time(value):
    # jsonschema checks date-time only when an RFC 3339 library is installed
    if isinstance(value, str):
        dateutil_parser.isoparse(value)
    return True


class Captured:
    """Collects the Singer messages a run writes. With validate=True, a RECORD that
    breaks the latest SCHEMA of its stream fails the test at the moment it is written.
    A stream whose SCHEMA the test never wrote is not validated."""

    def __init__(self, validate=True):
        self.messages = []
        self.summary = RunSummary()
        self.validate = validate
        self._validators = {}
        self.emitter = Emitter(self.summary, write=self._write)

    def _write(self, message):
        if self.validate:
            if isinstance(message, singer.SchemaMessage):
                self._validators[message.stream] = Draft4Validator(message.schema, format_checker=FORMAT_CHECKER)
            elif isinstance(message, singer.RecordMessage):
                validator = self._validators.get(message.stream)
                errors = sorted(validator.iter_errors(message.record), key=lambda e: list(e.path)) if validator else []
                assert not errors, f"RECORD in {message.stream!r} breaks its SCHEMA: " + "; ".join(
                    f"{'.'.join(str(p) for p in e.path) or '<record>'}: {e.message}" for e in errors)
        if isinstance(message, singer.StateMessage):
            # The emitter hands over the live state, as singer.write_message serializes it at once.
            message = singer.StateMessage(value=copy.deepcopy(message.value))
        self.messages.append(message)

    def records(self, stream_id=None):
        return [m.record for m in self.messages if isinstance(m, singer.RecordMessage)
                and (stream_id is None or m.stream == stream_id)]

    def versions(self, stream_id):
        """The version of each of the stream's records."""
        return [m.version for m in self.messages if isinstance(m, singer.RecordMessage) and m.stream == stream_id]

    def activations(self):
        return [(m.stream, m.version) for m in self.messages if isinstance(m, singer.ActivateVersionMessage)]

    def lines(self):
        """The messages as the JSON lines a target reads."""
        return [singer.format_message(m) for m in self.messages]

    def states(self):
        return [m.value for m in self.messages if isinstance(m, singer.StateMessage)]

    def schemas(self):
        return [m.stream for m in self.messages if isinstance(m, singer.SchemaMessage)]

    def kinds(self):
        """The message sequence as 'RECORD:<stream>' / 'STATE' / 'SCHEMA:<stream>'."""
        out = []
        for message in self.messages:
            if isinstance(message, singer.RecordMessage):
                out.append("RECORD:" + message.stream)
            elif isinstance(message, singer.StateMessage):
                out.append("STATE")
            elif isinstance(message, singer.ActivateVersionMessage):
                out.append("ACTIVATE_VERSION:" + message.stream)
            else:
                out.append("SCHEMA:" + message.stream)
        return out


# Clock

class FakeClock:
    """Time moves only when the code sleeps, or a test advances it."""

    def __init__(self, start=None):
        self._now = start or utc(2026, 12, 3, 12, 0, 0)
        self._mono = 1000.0
        self.sleeps = []
        # (clock, seconds) -> None, called on every sleep, e.g. to set the stop event.
        self.on_sleep = None

    def now(self):
        return self._now

    def monotonic(self):
        return self._mono

    def advance(self, seconds):
        self._now += datetime.timedelta(seconds=seconds)
        self._mono += seconds

    def sleep(self, seconds, stop):
        self.sleeps.append(seconds)
        self.advance(seconds)
        if self.on_sleep:
            self.on_sleep(self, seconds)


def stop_event():
    return threading.Event()


# Journal

class FakeJournalClient:  # pylint: disable=too-many-instance-attributes
    """
    Keeps subscriptions the way the server does, replays scripted journal pages,
    and records the calls that matter to the tests.
    """

    def __init__(self, portal_id=PORTAL_ID, pages=None, latest=None):
        self.portal_id = portal_id
        self.log = []
        self.subscriptions = {}
        self.pages = list(pages or [])
        self.latest = latest if latest is not None else off("latest")
        self.files = {}
        self.write_status = "ACTIVE"
        self.reads_until_active = {}
        # subscriptionType -> exception the write raises.
        self.failing_writes = {}
        self.bulk_errors = []
        self.bulk_ids = []
        self.bulk_updated_after = []
        self.bulk_property_names = []
        self.statuses = {}
        self.snapshot_requests = []
        self.snapshot_errors = []
        self.delete_errors = []
        self._next_id = 1000

    def redact(self, message):
        return redact(message)

    def check_available(self):
        self.log.append(("check_available",))

    def put_subscription(self, body, status="ACTIVE", subscription_id=None):
        subscription_id = subscription_id or self._new_id()
        self.subscriptions[subscription_id] = dict(body, id=subscription_id, status=status, deletedAt=None)
        return subscription_id

    def _new_id(self):
        self._next_id += 1
        return self._next_id

    def write_subscription(self, body, _description):
        self.log.append(("write", body["subscriptionType"], body.get("objectTypeId"),
                         tuple(body.get("associatedObjectTypeIds") or ()) or None))
        error = self.failing_writes.get(body["subscriptionType"])
        if error:
            raise error
        existing = [sid for sid, sub in self.subscriptions.items()
                    if sub["subscriptionType"] == body["subscriptionType"]
                    and sub.get("objectTypeId") == body.get("objectTypeId")]
        subscription_id = existing[0] if existing else self._new_id()
        self.put_subscription(body, self.write_status, subscription_id)
        return dict(self.subscriptions[subscription_id])

    def get_subscription(self, subscription_id):
        self.log.append(("read_subscription", subscription_id))
        current = self.subscriptions.get(subscription_id)
        if current is None:
            return None
        if current["status"] != "ACTIVE":
            remaining = self.reads_until_active.get(subscription_id, 0)
            if remaining > 0:
                self.reads_until_active[subscription_id] = remaining - 1
            else:
                current["status"] = "ACTIVE"
        return dict(current)

    def delete_subscription(self, subscription_id):
        self.log.append(("delete", subscription_id))
        if self.delete_errors:
            raise self.delete_errors.pop(0)
        self.subscriptions.pop(subscription_id, None)

    def latest_offset(self):
        self.log.append(("latest",))
        return self.latest

    def entries_after(self, offset, count=100):
        self.log.append(("entries_after", offset, count))
        page = self.pages.pop(0) if self.pages else []
        if isinstance(page, Exception):
            raise page
        return page

    def download_entry(self, url):
        return {"offset": "x", "journalEvents": self.files[url], "publishedAt": "2026-12-03T12:00:00Z"}

    def request_bulk_snapshot(self, object_type_id, updated_after=None, property_names=()):
        self.log.append(("bulk", object_type_id))
        self.bulk_property_names.append(list(property_names))
        self.bulk_updated_after.append(updated_after)
        if self.bulk_errors:
            error = self.bulk_errors.pop(0)
            if error is not None:
                raise error
        return self.bulk_ids.pop(0) if self.bulk_ids else status_id("bulk-" + object_type_id + str(len(self.log)))

    def snapshot_status(self, snapshot_status_id):
        self.log.append(("status", snapshot_status_id))
        return self.statuses.get(snapshot_status_id)

    def request_object_snapshots(self, objects):
        self.log.append(("snapshots", len(objects)))
        if self.snapshot_errors:
            error = self.snapshot_errors.pop(0)
            if error is not None:
                raise error
        self.snapshot_requests.append(list(objects))
        return [{"snapshotStatusId": status_id(str(o))} for o in objects]


def page(*entries):
    return [{"url": url, "currentOffset": offset, "expiresAt": "2026-12-03T13:00:00Z"} for offset, url in entries]


def gate_error(status=403, sub_category="BULK_SNAPSHOT_NOT_ENABLED"):
    return ClientError("HTTP {} {}".format(status, sub_category), status, sub_category)


def server_error():
    return JournalError("HTTP 500 after retries")


# CRM

class FakeCrm:
    """GET and POST answers keyed by path. A callable answer gets (params or body)."""

    def __init__(self, gets=None, posts=None):
        self.gets = gets or {}
        self.posts = posts or {}
        self.calls = []

    def _answer(self, table, path, arg):
        answer = table[path]
        if isinstance(answer, Exception):
            raise answer
        return answer(arg) if callable(answer) else copy.deepcopy(answer)

    def get(self, path, params=None):
        self.calls.append(("GET", path, dict(params or {})))
        return self._answer(self.gets, path, params)

    def get_list(self, path, params=None):
        return self.get(path, params)

    def post(self, path, body):
        self.calls.append(("POST", path, copy.deepcopy(body)))
        return self._answer(self.posts, path, body)

    def get_page(self, path, params=None):
        data = self.get(path, params)
        return data.get("results") or [], ((data.get("paging") or {}).get("next") or {}).get("after")

    def paginate(self, path, params=None):
        params = dict(params or {})
        while True:
            results, after = self.get_page(path, params)
            yield from results
            if not after:
                return
            params["after"] = after
