"""Setting up the journal subscriptions the selected streams need."""
import logging

import pytest

from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2 import subscriptions
from tap_hubspot_v2.events import OBJECT_ACTIONS, Routing
from tap_hubspot_v2.journal_client import ClientError
from tap_hubspot_v2.output import RunSummary
from tap_hubspot_v2.streams import selected_streams

from tests.fakes import PORTAL_ID, FakeClock, FakeJournalClient, catalog, gate_error, server_error, stop_event


def routing(*names):
    return Routing.from_specs(PORTAL_ID, selected_streams(catalog(*names)))


def set_up(client, state, *names, clock=None):
    tap_state.start(state, PORTAL_ID)
    summary = RunSummary()
    clock = clock or FakeClock()
    result = subscriptions.set_up(state, client, subscriptions.wanted_subscriptions(routing(*names)), clock,
                                  summary, stop_event())
    return result, summary, clock


def writes(client):
    return [entry[1:] for entry in client.log if entry[0] == "write"]


def test_wanted_subscriptions_follow_the_selected_streams():
    wanted = subscriptions.wanted_subscriptions(routing("contacts", "companies", "associations", "list_memberships"))
    assert [item.state_key for item in wanted] == [
        "OBJECT:0-1", "OBJECT:0-2", "ASSOCIATION:0-1", "ASSOCIATION:0-2", "LIST_MEMBERSHIP",
        "GDPR_PRIVACY_DELETION:0-1"]
    assert [item.gated for item in wanted] == [False, False, False, False, True, True]


def test_bodies():
    wanted = subscriptions.wanted_subscriptions(routing("contacts", "associations", "list_memberships"))
    bodies = {item.state_key: subscriptions.body(item, PORTAL_ID) for item in wanted}
    assert bodies["OBJECT:0-1"] == {"subscriptionType": "OBJECT", "portalId": PORTAL_ID, "objectTypeId": "0-1",
                                    "actions": list(OBJECT_ACTIONS),
                                    "includeSensitivePropertiesChanged": True}
    assert bodies["ASSOCIATION:0-1"]["actions"] == ["ASSOCIATION_ADDED", "ASSOCIATION_REMOVED"]
    assert "associatedObjectTypeIds" not in bodies["ASSOCIATION:0-1"]
    assert bodies["LIST_MEMBERSHIP"] == {"subscriptionType": "LIST_MEMBERSHIP", "portalId": PORTAL_ID,
                                         "actions": ["ADDED_TO_LIST", "REMOVED_FROM_LIST"]}
    assert bodies["GDPR_PRIVACY_DELETION:0-1"] == {"subscriptionType": "GDPR_PRIVACY_DELETION",
                                                   "portalId": PORTAL_ID, "objectTypeId": "0-1",
                                                   "actions": ["GDPR_DELETE"]}
    # Only OBJECT subscriptions accept the sensitive opt-in.
    assert [key for key, body in bodies.items() if "includeSensitivePropertiesChanged" in body] == ["OBJECT:0-1"]


def test_missing_subscriptions_are_written_and_the_margin_is_waited():
    client = FakeJournalClient()
    state = {}
    result, _, clock = set_up(client, state, "companies")
    assert writes(client) == [("OBJECT", "0-2", None)]
    assert result.written == {"OBJECT:0-2"} and result.active == {"OBJECT:0-2"}
    assert tap_state.journal(state)["subscriptions"]["OBJECT:0-2"]["id"] == 1001
    assert clock.sleeps == [subscriptions.ACTIVATION_MARGIN_SECONDS]


def test_stored_subscription_still_in_place_is_not_written():
    client = FakeJournalClient()
    state = {}
    set_up(client, state, "companies")
    client.log.clear()
    result, _, clock = set_up(client, state, "companies")
    assert writes(client) == []
    assert result.written == set() and result.active == {"OBJECT:0-2"}
    assert clock.sleeps == []


def wanted_for(*names, index=0):
    return subscriptions.wanted_subscriptions(routing(*names))[index]


def server_copy(wanted, **changes):
    return dict(subscriptions.body(wanted, PORTAL_ID), status="ACTIVE", **changes)


def test_covers_rules():
    wanted = wanted_for("contacts", "associations", index=1)
    server = server_copy(wanted)
    assert subscriptions.covers(server, wanted, PORTAL_ID)
    assert subscriptions.covers(dict(server, associatedObjectTypeIds=[]), wanted, PORTAL_ID)
    assert subscriptions.covers(dict(server, associatedObjectTypeIds=None), wanted, PORTAL_ID)
    assert subscriptions.covers(dict(server, actions=server["actions"] + ["SOMETHING_ELSE"]), wanted, PORTAL_ID)
    assert not subscriptions.covers(dict(server, associatedObjectTypeIds=["0-1", "0-2"]), wanted, PORTAL_ID)
    assert not subscriptions.covers(dict(server, actions=server["actions"][:1]), wanted, PORTAL_ID)
    assert not subscriptions.covers(dict(server, actions=None), wanted, PORTAL_ID)
    assert not subscriptions.covers(dict(server, portalId=999), wanted, PORTAL_ID)
    assert not subscriptions.covers(dict(server, subscriptionType="OBJECT"), wanted, PORTAL_ID)
    assert not subscriptions.covers(dict(server, objectTypeId="0-2"), wanted, PORTAL_ID)
    for field, value in (("objectIds", [5]), ("properties", ["email"]), ("listIds", [1]),
                         ("actionOverrides", {"UPDATE": []})):
        assert not subscriptions.covers(dict(server, **{field: value}), wanted, PORTAL_ID)


def test_an_object_subscription_covers_only_when_it_names_changed_sensitive_properties():
    wanted = wanted_for("contacts")
    server = server_copy(wanted)
    assert server["includeSensitivePropertiesChanged"] is True
    assert subscriptions.covers(server, wanted, PORTAL_ID)
    without = {key: value for key, value in server.items() if key != "includeSensitivePropertiesChanged"}
    assert not subscriptions.covers(without, wanted, PORTAL_ID)
    for value in (False, None, "true"):
        assert not subscriptions.covers(dict(server, includeSensitivePropertiesChanged=value), wanted, PORTAL_ID)


def stored_state(key, subscription_id):
    state = {}
    tap_state.start(state, PORTAL_ID)
    tap_state.journal(state)["subscriptions"][key] = {"id": subscription_id, "verified_at": "x"}
    return state


def test_a_stored_superset_with_extra_actions_is_used_as_it_is():
    client = FakeJournalClient()
    wanted = wanted_for("companies")
    client.put_subscription(server_copy(wanted, actions=list(OBJECT_ACTIONS) + ["SOMETHING_ELSE"]), subscription_id=77)
    state = stored_state("OBJECT:0-2", 77)
    result, summary, clock = set_up(client, state, "companies")
    assert writes(client) == []
    assert result.written == set() and result.active == {"OBJECT:0-2"}
    assert tap_state.journal(state)["subscriptions"]["OBJECT:0-2"]["id"] == 77
    assert "subscription_widened" not in summary.notes
    assert clock.sleeps == []


@pytest.mark.parametrize("narrowing", [
    {"actions": ["CREATE"]},
    {"objectIds": [5]},
    {"properties": ["email"]},
    {"includeSensitivePropertiesChanged": False},
    {"includeSensitivePropertiesChanged": None},
])
def test_a_narrower_stored_subscription_is_widened_with_a_warning_and_a_note(narrowing, caplog):
    client = FakeJournalClient()
    state = {}
    set_up(client, state, "companies")
    client.subscriptions[1001].update(narrowing)
    client.log.clear()
    with caplog.at_level(logging.WARNING):
        result, summary, _ = set_up(client, state, "companies")
    assert writes(client) == [("OBJECT", "0-2", None)]
    assert result.written == {"OBJECT:0-2"}
    assert summary.notes["subscription_widened"] == 1
    assert any("may have narrowed it" in record.getMessage() and "OBJECT:0-2" in record.getMessage()
               for record in caplog.records)
    assert set(client.subscriptions[1001]["actions"]) == set(OBJECT_ACTIONS)
    assert not client.subscriptions[1001].get("objectIds") and not client.subscriptions[1001].get("properties")
    assert client.subscriptions[1001]["includeSensitivePropertiesChanged"] is True


def test_an_association_subscription_with_typed_to_types_is_widened():
    client = FakeJournalClient()
    wanted = wanted_for("contacts", "associations", index=1)
    client.put_subscription(server_copy(wanted, associatedObjectTypeIds=["0-2"]), subscription_id=88)
    result, summary, _ = set_up(client, stored_state("ASSOCIATION:0-1", 88), "contacts", "associations")
    assert ("write", "ASSOCIATION", "0-1", None) in client.log
    assert "ASSOCIATION:0-1" in result.written
    assert summary.notes["subscription_widened"] == 1
    assert not client.subscriptions[88].get("associatedObjectTypeIds")


def test_fresh_state_writes_the_superset_and_records_its_id_without_a_widening_note():
    client = FakeJournalClient()
    state = {}
    result, summary, _ = set_up(client, state, "companies", "contacts")
    assert [entry for entry in client.log if entry[0] == "read_subscription"] == []
    assert writes(client) == [("OBJECT", "0-1", None), ("OBJECT", "0-2", None), ("GDPR_PRIVACY_DELETION", "0-1", None)]
    assert result.written == {"OBJECT:0-1", "OBJECT:0-2", "GDPR_PRIVACY_DELETION:0-1"}
    recorded = {key: entry["id"] for key, entry in tap_state.journal(state)["subscriptions"].items()}
    assert set(recorded.values()) == set(client.subscriptions)
    assert "subscription_widened" not in summary.notes


def test_a_stored_subscription_that_is_gone_is_written_again_without_a_widening_note():
    client = FakeJournalClient()
    state = stored_state("OBJECT:0-2", 1234)
    result, summary, _ = set_up(client, state, "companies")
    assert writes(client) == [("OBJECT", "0-2", None)]
    assert result.written == {"OBJECT:0-2"}
    assert tap_state.journal(state)["subscriptions"]["OBJECT:0-2"]["id"] != 1234
    assert "subscription_widened" not in summary.notes


def test_pending_subscription_is_waited_for_until_active():
    client = FakeJournalClient()
    client.write_status = "PENDING"
    client.reads_until_active[1001] = 2
    result, _, clock = set_up(client, {}, "companies")
    assert result.active == {"OBJECT:0-2"}
    assert clock.sleeps == [2, 4, 8, subscriptions.ACTIVATION_MARGIN_SECONDS]


def test_subscription_never_active_makes_the_stream_unavailable():
    client = FakeJournalClient()
    client.write_status = "PENDING"
    client.reads_until_active[1001] = 10 ** 6
    result, summary, _ = set_up(client, {}, "companies")
    assert result.active == set()
    assert "companies" in summary.unavailable


def test_gated_list_membership_degrades_and_is_noted():
    client = FakeJournalClient()
    client.failing_writes["LIST_MEMBERSHIP"] = gate_error(403, "FEATURE_NOT_ENABLED")
    state = {}
    result, summary, _ = set_up(client, state, "contacts", "list_memberships")
    assert "LIST_MEMBERSHIP" in summary.gated
    assert "LIST_MEMBERSHIP" in tap_state.journal(state)["gated"]
    assert "OBJECT:0-1" in result.active
    assert "GDPR_PRIVACY_DELETION:0-1" in result.active
    assert summary.unavailable == {}


def test_object_subscription_refused_makes_its_stream_unavailable_only():
    client = FakeJournalClient()
    client.failing_writes["OBJECT"] = ClientError("HTTP 403", 403)
    result, summary, _ = set_up(client, {}, "companies")
    assert result.active == set()
    assert "companies" in summary.unavailable


def retire_unused(client, state, *names, delete=True):
    summary = RunSummary()
    emitted = []
    subscriptions.retire_unused(state, client, subscriptions.wanted_subscriptions(routing(*names)), summary,
                                lambda: emitted.append(True), delete)
    return summary, emitted


def test_subscriptions_of_deselected_streams_are_deleted():
    client = FakeJournalClient()
    state = {}
    set_up(client, state, "contacts", "companies")
    company_id = tap_state.journal(state)["subscriptions"]["OBJECT:0-2"]["id"]
    summary, emitted = retire_unused(client, state, "contacts")
    assert ("delete", company_id) in client.log
    assert company_id not in client.subscriptions
    assert set(tap_state.journal(state)["subscriptions"]) == {"OBJECT:0-1", "GDPR_PRIVACY_DELETION:0-1"}
    assert summary.notes["subscriptions_deleted"] == 1 and emitted


def test_without_deleting_unused_subscriptions_are_forgotten_and_left_on_the_server():
    client = FakeJournalClient()
    state = {}
    set_up(client, state, "contacts", "companies")
    company_id = tap_state.journal(state)["subscriptions"]["OBJECT:0-2"]["id"]
    client.log.clear()
    summary, emitted = retire_unused(client, state, "contacts", delete=False)
    assert client.log == []
    assert company_id in client.subscriptions
    assert set(tap_state.journal(state)["subscriptions"]) == {"OBJECT:0-1", "GDPR_PRIVACY_DELETION:0-1"}
    assert "subscriptions_deleted" not in summary.notes and emitted


def test_a_failed_delete_keeps_the_subscription_stored_for_the_next_run():
    client = FakeJournalClient()
    state = {}
    set_up(client, state, "companies")
    client.delete_errors = [server_error()]
    summary, _ = retire_unused(client, state)
    assert "OBJECT:0-2" in tap_state.journal(state)["subscriptions"]
    assert summary.notes["subscription_deletes_failed"] == 1
    retire_unused(client, state)
    assert tap_state.journal(state)["subscriptions"] == {}


def test_a_subscription_that_is_no_longer_the_taps_is_forgotten_not_deleted():
    client = FakeJournalClient()
    state = {}
    set_up(client, state, "companies")
    client.subscriptions[1001]["objectTypeId"] = "0-3"
    retire_unused(client, state)
    assert [entry for entry in client.log if entry[0] == "delete"] == []
    assert tap_state.journal(state)["subscriptions"] == {}


def test_a_subscription_that_is_already_gone_is_forgotten_not_deleted():
    client = FakeJournalClient()
    state = {}
    set_up(client, state, "companies")
    del client.subscriptions[1001]
    retire_unused(client, state)
    assert [entry for entry in client.log if entry[0] == "delete"] == []
    assert tap_state.journal(state)["subscriptions"] == {}


@pytest.mark.parametrize("delete", [True, False])
def test_nothing_is_written_when_every_stored_subscription_is_in_use(delete):
    client = FakeJournalClient()
    state = {}
    set_up(client, state, "companies")
    _, emitted = retire_unused(client, state, "companies", delete=delete)
    assert emitted == [] and [entry for entry in client.log if entry[0] == "delete"] == []


def test_state_is_written_after_each_subscription_write():
    client = FakeJournalClient()
    state = {}
    tap_state.start(state, PORTAL_ID)
    written = []
    subscriptions.set_up(state, client, subscriptions.wanted_subscriptions(routing("contacts", "companies")),
                         FakeClock(), RunSummary(), stop_event(),
                         lambda: written.append(sorted(tap_state.journal(state)["subscriptions"])))
    assert written == [["OBJECT:0-1"], ["OBJECT:0-1", "OBJECT:0-2"],
                       ["GDPR_PRIVACY_DELETION:0-1", "OBJECT:0-1", "OBJECT:0-2"]]
