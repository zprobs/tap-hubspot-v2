"""
Where each stream is read from: the Webhooks Journal or HubSpot's REST API.
A stream's entry here is the one place that says so, so moving a stream to the
journal once it carries that data is a change to its entry. `associations` and
`list_memberships` are journal streams of their own kinds. See docs/STREAMS.md.
"""
from typing import NamedTuple, Optional, Tuple

JOURNAL = "journal"
REST = "rest"

FULL_TABLE = "FULL_TABLE"
INCREMENTAL = "INCREMENTAL"


class Source(NamedTuple):
    stream_id: str
    source: str
    # A journal CRM object stream's object type id.
    object_type_id: Optional[str] = None
    key_properties: Tuple[str, ...] = ("id",)
    # A REST stream's replication: a full read under a new table version, or a bookmark.
    replication: Optional[str] = None
    # The row field that is a REST record's _hs_occurred_at. Without one, the read's start time is.
    occurred_at: Optional[str] = None
    selected_by_default: bool = True


def _journal(stream_id, object_type_id):
    return Source(stream_id, JOURNAL, object_type_id)


def _rest(stream_id, key_properties, replication, occurred_at, selected_by_default=False):
    return Source(stream_id, REST, None, key_properties, replication, occurred_at, selected_by_default)


# Legacy engagements (0-4) are rejected by the 2027-03-beta subscriptions API,
# so each engagement subtype is its own stream. The REST streams that need more
# than the CRM scopes are opt-in.
STREAMS = (
    _journal("contacts", "0-1"),
    _journal("companies", "0-2"),
    _journal("deals", "0-3"),
    _journal("tickets", "0-5"),
    _journal("notes", "0-46"),
    _journal("meetings", "0-47"),
    _journal("calls", "0-48"),
    _journal("emails", "0-49"),
    _journal("tasks", "0-27"),
    _journal("communications", "0-18"),
    _journal("postal_mail", "0-116"),
    _rest("owners", ("id",), FULL_TABLE, "updatedAt", selected_by_default=True),
    _rest("deal_pipelines", ("id",), FULL_TABLE, "updatedAt", selected_by_default=True),
    _rest("ticket_pipelines", ("id",), FULL_TABLE, "updatedAt", selected_by_default=True),
    _rest("forms", ("guid",), FULL_TABLE, "updatedAt"),
    _rest("workflows", ("id",), FULL_TABLE, "updatedAt"),
    _rest("campaigns", ("id",), FULL_TABLE, None),
    _rest("contact_lists", ("listId",), FULL_TABLE, "updatedAt"),
    _rest("email_events", ("id",), INCREMENTAL, "created"),
    _rest("subscription_changes", ("timestamp", "portalId", "recipient"), INCREMENTAL, "timestamp"),
    _rest("form_submissions", ("conversionId",), INCREMENTAL, "submittedAt"),
)

BY_ID = {source.stream_id: source for source in STREAMS}


def journal_objects():
    """(stream id, object type id) of each journal CRM object stream."""
    return tuple((source.stream_id, source.object_type_id) for source in STREAMS
                 if source.source == JOURNAL and source.object_type_id)


def rest_sources():
    return tuple(source for source in STREAMS if source.source == REST)
