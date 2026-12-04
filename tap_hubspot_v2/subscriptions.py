"""
The journal subscriptions the selected streams need. A subscription is keyed by
(app, portal, type, object type), so taps and integrations on the same app and
portal share it, and a write replaces it (events that match it are dropped until
it applies). The tap therefore writes the widest subscription, only when the one
it stored doesn't cover what it needs, and accepts any wider one. A deselected
stream's stored subscriptions are deleted, so the app stops recording changes
nobody reads, unless delete_unused_subscriptions is false, which is for an app
that more than one tap or integration uses on the same portal: then they are only
forgotten.
"""
from typing import NamedTuple, Optional, Tuple

import singer

from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.events import (ASSOCIATION_ACTIONS, CONTACTS_TYPE_ID, GDPR_DELETE, LIST_ACTIONS,
                                   OBJECT_ACTIONS, to_iso)
from tap_hubspot_v2.http_util import is_digits
from tap_hubspot_v2.journal_client import ClientError, JournalError

LOGGER = singer.get_logger()

OBJECT = "OBJECT"
ASSOCIATION = "ASSOCIATION"
LIST_MEMBERSHIP = "LIST_MEMBERSHIP"
GDPR_PRIVACY_DELETION = "GDPR_PRIVACY_DELETION"

ACTIONS = {
    OBJECT: OBJECT_ACTIONS,
    ASSOCIATION: ASSOCIATION_ACTIONS,
    LIST_MEMBERSHIP: LIST_ACTIONS,
    GDPR_PRIVACY_DELETION: (GDPR_DELETE,),
}
# Settings that narrow which changes match. The tap never sets them, so one set
# on the server means the subscription doesn't cover what the tap needs.
FILTER_FIELDS = ("properties", "objectIds", "listIds", "actionOverrides")
# An OBJECT subscription opted in to name the sensitive properties that changed (2027-03-beta).
INCLUDE_SENSITIVE = "includeSensitivePropertiesChanged"

ACTIVE = "ACTIVE"
POLL_INITIAL_SECONDS = 2
POLL_MAX_SECONDS = 10
ACTIVATION_TIMEOUT_SECONDS = 180
# A subscription can read as ACTIVE a few seconds before it matches every change.
ACTIVATION_MARGIN_SECONDS = 10


class Wanted(NamedTuple):
    subscription_type: str
    object_type_id: Optional[str]
    # The streams whose events come from it.
    stream_ids: Tuple[str, ...]
    # Gated features degrade to a warning instead of making a stream unavailable.
    gated: bool = False

    @property
    def state_key(self):
        if self.object_type_id is None:
            return self.subscription_type
        return "{}:{}".format(self.subscription_type, self.object_type_id)


def wanted_subscriptions(routing):
    wanted = []
    object_types = sorted(routing.object_streams)
    for object_type_id in object_types:
        spec = routing.object_streams[object_type_id]
        wanted.append(Wanted(OBJECT, object_type_id, (spec.stream_id,)))
    if routing.associations is not None:
        for object_type_id in object_types:
            wanted.append(Wanted(ASSOCIATION, object_type_id, (routing.associations.stream_id,)))
    if routing.list_memberships is not None:
        wanted.append(Wanted(LIST_MEMBERSHIP, None, (routing.list_memberships.stream_id,), gated=True))
    if CONTACTS_TYPE_ID in routing.object_streams:
        wanted.append(Wanted(GDPR_PRIVACY_DELETION, CONTACTS_TYPE_ID,
                             (routing.object_streams[CONTACTS_TYPE_ID].stream_id,), gated=True))
    return wanted


def body(wanted, portal_id):
    written = {"subscriptionType": wanted.subscription_type, "portalId": portal_id,
               "actions": list(ACTIONS[wanted.subscription_type])}
    if wanted.object_type_id is not None:
        written["objectTypeId"] = wanted.object_type_id
    if wanted.subscription_type == OBJECT:
        written[INCLUDE_SENSITIVE] = True
    return written


def _string_set(value):
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return set(value)
    return None


def _same_key(server, wanted, portal_id):
    """Whether the server's subscription is the one for the wanted (type, portal, object type)."""
    return (server.get("subscriptionType") == wanted.subscription_type
            and is_digits(server.get("portalId")) and int(server["portalId"]) == int(portal_id)
            and (wanted.object_type_id is None or server.get("objectTypeId") == wanted.object_type_id))


def covers(server, wanted, portal_id):
    """Whether the server's subscription delivers every event the tap needs for `wanted`, whatever else it delivers."""
    if not _same_key(server, wanted, portal_id):
        return False
    actions = _string_set(server.get("actions"))
    if actions is None or not set(ACTIONS[wanted.subscription_type]) <= actions:
        return False
    if any(server.get(field) for field in FILTER_FIELDS):
        return False
    if wanted.subscription_type == OBJECT and server.get(INCLUDE_SENSITIVE) is not True:
        return False
    # The server returns an empty list of to-types as null or as an empty list.
    return not (wanted.subscription_type == ASSOCIATION and server.get("associatedObjectTypeIds"))


def _is_active(subscription):
    return subscription.get("status") == ACTIVE


class SetUpResult:
    def __init__(self):
        # State keys of the subscriptions in use (ACTIVE).
        self.active = set()
        # State keys written this run.
        self.written = set()
        # State key -> why it couldn't be set up.
        self.failed = {}


def _write(client, wanted):
    return client.write_subscription(body(wanted, client.portal_id),
                                     "Writing the {} subscription".format(wanted.state_key))


def _stored(client, wanted, stored_id):
    """The server's subscription under the stored id, or None when there is none or it is no longer the one."""
    if not is_digits(stored_id):
        return None
    server = client.get_subscription(stored_id)
    if server is not None and not server.get("deletedAt") and _same_key(server, wanted, client.portal_id):
        return server
    LOGGER.info("Subscription %s (%s) is missing or changed; writing it again", stored_id, wanted.state_key)
    return None


def _set_up_one(state, client, wanted, now):
    """(subscription id, whether it is ACTIVE, whether it was written, whether it was a narrower one rewritten)."""
    subscriptions = tap_state.journal(state)[tap_state.SUBSCRIPTIONS]
    stored = subscriptions.get(wanted.state_key)
    server = _stored(client, wanted, stored.get("id") if isinstance(stored, dict) else None)
    if server is not None and covers(server, wanted, client.portal_id):
        subscriptions[wanted.state_key] = {"id": server["id"], "verified_at": to_iso(now())}
        return server["id"], _is_active(server), False, False
    written = _write(client, wanted)
    subscriptions[wanted.state_key] = {"id": written["id"], "verified_at": to_iso(now())}
    return written["id"], _is_active(written), True, server is not None


def _fail(state, wanted, reason, result, summary, now):
    result.failed[wanted.state_key] = reason
    if wanted.gated:
        LOGGER.warning("%s is not available, continuing without it: %s", wanted.state_key, reason)
        tap_state.note_gated(state, wanted.state_key, reason, to_iso(now()))
        summary.gate(wanted.state_key, reason)
    else:
        LOGGER.error("Skipping %s for this run: the %s subscription can't be set up: %s",
                     ", ".join(wanted.stream_ids), wanted.state_key, reason)
        for stream_id in wanted.stream_ids:
            summary.stream_unavailable(stream_id, "{} subscription: {}".format(wanted.state_key, reason))


def set_up(state, client, wanted_list, clock, summary, stop, emit_state=lambda: None):
    """
    Make sure every wanted subscription is in use before anything is pinned or
    baselined. A 4xx degrades (a gated feature) or skips the stream; any other
    error fails the run. STATE is written after each write, so a run that fails
    later still knows the id of the subscription it wrote.
    """
    result = SetUpResult()
    waiting = {}
    for wanted in wanted_list:
        try:
            subscription_id, active, written, widened = _set_up_one(state, client, wanted, clock.now)
        except ClientError as exc:
            _fail(state, wanted, client.redact(exc), result, summary, clock.now)
            continue
        if wanted.gated:
            tap_state.clear_gated(state, wanted.state_key)
        if widened:
            LOGGER.warning("The %s subscription was narrower than the tap needs, so it was widened. Another "
                           "integration on the same app, such as tap-hubspot's journal mode, may have narrowed it; "
                           "the two will keep rewriting each other until both write supersets.", wanted.state_key)
            summary.note("subscription_widened")
        if written:
            result.written.add(wanted.state_key)
            emit_state()
        if active:
            result.active.add(wanted.state_key)
        else:
            waiting[wanted.state_key] = (wanted, subscription_id)

    activated = _await_active(client, waiting, clock, stop, result)
    for wanted, _ in waiting.values():
        if wanted.state_key not in result.active:
            reason = result.failed.get(wanted.state_key) or "not ACTIVE after {} seconds".format(
                ACTIVATION_TIMEOUT_SECONDS)
            _fail(state, wanted, reason, result, summary, clock.now)
    if (result.written & result.active) or activated:
        clock.sleep(ACTIVATION_MARGIN_SECONDS, stop)
    return result


def _is_for(server, state_key, portal_id):
    """Whether the server's subscription is still the one the tap stored under `state_key`."""
    subscription_type, _, object_type_id = state_key.partition(":")
    return (server.get("subscriptionType") == subscription_type
            and (not object_type_id or server.get("objectTypeId") == object_type_id)
            and is_digits(server.get("portalId")) and int(server["portalId"]) == int(portal_id))


def _forget_or_delete(client, state_key, stored):
    """
    Delete a stored subscription the selection no longer uses, when the server
    still has it as the tap wrote it. Returns whether to forget it: False only
    when a request failed, so it is tried again next run.
    """
    subscription_id = stored.get("id") if isinstance(stored, dict) else None
    if not is_digits(subscription_id):
        return True
    try:
        server = client.get_subscription(subscription_id)
        if server is None or server.get("deletedAt"):
            LOGGER.info("Subscription %s (%s), which the selection no longer uses, is already gone",
                        subscription_id, state_key)
            return True
        if not _is_for(server, state_key, client.portal_id):
            LOGGER.warning("Subscription %s is no longer this portal's %s subscription; forgetting it without "
                           "deleting it", subscription_id, state_key)
            return True
        client.delete_subscription(subscription_id)
    except JournalError as exc:
        LOGGER.warning("Could not delete subscription %s (%s), which the selection no longer uses; trying again "
                       "next run: %s", subscription_id, state_key, client.redact(exc))
        return False
    LOGGER.info("Deleted subscription %s (%s), which the selection no longer uses", subscription_id, state_key)
    return True


def retire_unused(state, client, wanted_list, summary, emit_state, delete):
    """
    Forget the stored subscriptions the selected streams don't need, deleting
    them from the server first when `delete` is set, so the app stops recording
    those changes. A failed delete is retried next run and never fails this one.
    Without `delete` they stay on the server, which other taps may share.
    """
    stored = tap_state.journal(state)[tap_state.SUBSCRIPTIONS]
    in_use = {wanted.state_key for wanted in wanted_list}
    unused = [key for key in stored if key not in in_use]
    for key in unused:
        if not delete or _forget_or_delete(client, key, stored[key]):
            del stored[key]
            tap_state.clear_gated(state, key)
            if delete:
                summary.note("subscriptions_deleted")
        else:
            summary.note("subscription_deletes_failed")
    if unused:
        emit_state()


def _await_active(client, waiting, clock, stop, result):
    """Poll the subscriptions that aren't ACTIVE yet, against one deadline. Returns whether any became ACTIVE."""
    if not waiting:
        return False
    remaining = dict(waiting)
    activated = False
    deadline = clock.monotonic() + ACTIVATION_TIMEOUT_SECONDS
    interval = POLL_INITIAL_SECONDS
    while remaining and not stop.is_set():
        clock.sleep(max(min(interval, deadline - clock.monotonic()), 0), stop)
        interval = min(interval * 2, POLL_MAX_SECONDS)
        for key, (_, subscription_id) in list(remaining.items()):
            try:
                server = client.get_subscription(subscription_id)
            except ClientError as exc:
                result.failed[key] = client.redact(exc)
                del remaining[key]
                continue
            if server is not None and _is_active(server):
                result.active.add(key)
                activated = True
                del remaining[key]
        if clock.monotonic() >= deadline:
            break
    return activated
