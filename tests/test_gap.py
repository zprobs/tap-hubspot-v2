"""Coming back after a gap: classification, incremental and full recovery, versions and the association re-read."""
import copy
import datetime
import json

import pytest
import singer

from tap_hubspot_v2 import associations, baseline
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.associations import AssociationRereader
from tap_hubspot_v2.crm_client import CrmError
from tap_hubspot_v2.events import Routing
from tap_hubspot_v2.journal_client import OffsetExpiredError
from tap_hubspot_v2.streams import selected_streams

from tests.fakes import (PORTAL_ID, Captured, FakeClock, FakeCrm, FakeJournalClient, catalog, iso, off, page,
                         snapshot_event, status_id, stop_event, utc)
from tests.test_sync import SlowDownloads, Run, subscribed

NOW = utc(2026, 12, 3, 12, 0, 0)
NOW_MS = int(NOW.timestamp() * 1000)
CONTACTS_LIST = "/crm/v3/objects/0-1"
DONE_FULL = {"status": "done", "mode": "full", "version": 111, "complete": True}
DELAY_SECONDS = baseline.DEFAULT_BULK_SNAPSHOT_DELAY.total_seconds()


def days_ago(days, seconds=0):
    return NOW - datetime.timedelta(days=days, seconds=seconds)


def expired(caught_up_at=None, baselines=None, versions=None):
    """(client, state) whose stored offset has aged out, last caught up at `caught_up_at`."""
    journal = {"portal_id": PORTAL_ID, "offset": off("old"),
               "baselines": copy.deepcopy(baselines or {"contacts": DONE_FULL}),
               "versions": dict(versions or {"contacts": 111})}
    if caught_up_at is not None:
        journal["caught_up_at"] = iso(caught_up_at)
    return subscribed(journal)


def archived_list(rows, live=None):
    """A contacts list that answers archived=true with `rows` and archived=false with `live`."""
    def answer(params):
        return {"results": rows if params.get("archived") == "true" else (live or [])}
    return answer


# Classification

def classify(caught_up_at, entry=None):
    state = {}
    tap_state.start(state, PORTAL_ID)
    if caught_up_at is not None:
        tap_state.journal(state)["caught_up_at"] = iso(caught_up_at)
    tap_state.journal(state)["baselines"]["contacts"] = dict(entry or DONE_FULL)
    return baseline.classify(state, "contacts", NOW)


def test_no_caught_up_at_means_a_full_baseline():
    assert classify(None) == (baseline.FULL, None)


def test_a_gap_of_exactly_90_days_is_incremental():
    assert classify(days_ago(90)) == (baseline.INCREMENTAL, iso(days_ago(90)))


def test_a_gap_just_over_90_days_is_full():
    assert classify(days_ago(90, seconds=1)) == (baseline.FULL, None)


def test_a_finished_baseline_from_before_modes_counts_as_complete():
    assert classify(days_ago(5), {"status": "done"}) == (baseline.INCREMENTAL, iso(days_ago(5)))


def test_an_unfinished_full_baseline_starts_over_whatever_the_gap():
    assert classify(days_ago(1), {"status": "bulk_requested", "mode": "full", "version": 5}) == (baseline.FULL, None)


def test_an_unfinished_incremental_baseline_keeps_its_earlier_start():
    entry = {"status": "bulk_requested", "mode": "incremental", "gap_from": iso(days_ago(20))}
    assert classify(days_ago(1), entry) == (baseline.INCREMENTAL, iso(days_ago(20)))
    entry["gap_from"] = iso(days_ago(95))
    assert classify(days_ago(1), entry) == (baseline.FULL, None)


# caught_up_at

def test_a_caught_up_read_records_caught_up_at():
    run = Run(pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert run.journal()["caught_up_at"] == iso(run.clock.now())


def test_a_run_stopped_before_catching_up_leaves_caught_up_at_alone():
    clock = FakeClock()
    client, state = expired(days_ago(2))
    tap_state.journal(state)["offset"] = off("o0")
    client = SlowDownloads(clock, 30)
    client.subscriptions = copy.deepcopy(subscribed({})[0].subscriptions)
    run = Run(state=state, client=client, clock=clock, pages=[page((off("o1"), "f")), page((off("o2"), "f"))],
              files={"f": []}, max_run_seconds=20, journal_entries_per_batch=1)()
    assert run.journal()["caught_up_at"] == iso(days_ago(2))


# Gaps up to 90 days

def test_a_10_day_gap_requests_changes_since_and_reads_deletions_from_the_archive():
    client, state = expired(days_ago(10))
    client.bulk_ids = [status_id("inc")]
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([
        {"id": "2", "archived": True, "archivedAt": iso(days_ago(5))},
        {"id": "3", "archived": True, "archivedAt": iso(days_ago(20))},
    ])})
    run = Run(state=state, client=client, crm=crm, pages=[OffsetExpiredError("gone")])()
    assert client.bulk_updated_after == [days_ago(10) - datetime.timedelta(hours=1)]
    assert run.out.records("contacts") == [{
        "id": "2", "_hs_occurred_at": iso(days_ago(5)), "_hs_action": "DELETE", "_hs_full_record": False,
        "_hs_cleared_properties": None, "_sdc_deleted_at": iso(days_ago(5))}]
    assert run.out.versions("contacts") == [111]
    entry = run.journal()["baselines"]["contacts"]
    assert entry["mode"] == "incremental" and entry["archived_done"] is True
    assert run.journal()["versions"]["contacts"] == 111
    assert run.out.activations() == []


def test_the_reader_reads_an_incremental_bulk_snapshots_events_as_partial():
    entry = {"status": "bulk_requested", "mode": "incremental", "gap_from": iso(days_ago(10)), "method": "bulk",
             "snapshot_status_id": status_id("s"), "requested_at": iso(NOW), "archived_done": True}
    client, state = expired(days_ago(10), baselines={"contacts": entry})
    tap_state.journal(state)["offset"] = off("o0")
    run = Run(state=state, client=client, pages=[page((off("o1"), "f1"))],
              files={"f1": [snapshot_event(1, iso(NOW), {"firstname": "Ann"}), snapshot_event(2, iso(NOW), {})]})()
    assert [(r["id"], r["_hs_full_record"]) for r in run.out.records("contacts")] == [("1", False)]


def rerun(previous, seconds_later, pages=(), files=None, **config):
    """The next run, from the previous run's state as it would be saved and loaded."""
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(previous.client.subscriptions)
    client.statuses = previous.client.statuses
    client.bulk_ids = previous.client.bulk_ids
    clock = FakeClock(NOW + datetime.timedelta(seconds=seconds_later))
    return Run(*previous.names, state=json.loads(json.dumps(previous.state)), client=client,
               crm=previous.crm, clock=clock, pages=pages, files=files, **config)()


def test_an_incremental_baseline_completes_without_activating_a_version():
    client, state = expired(days_ago(10))
    client.bulk_ids = [status_id("inc")]
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([])})
    first = Run(state=state, client=client, crm=crm, pages=[OffsetExpiredError("gone")])()
    client.statuses[status_id("inc")] = {"status": "SUCCESS"}
    second = rerun(first, 600)
    assert second.journal()["baselines"]["contacts"]["complete"] is True
    assert second.out.activations() == []
    assert second.journal()["caught_up_at"] == iso(NOW + datetime.timedelta(seconds=600) + baseline.READY_DELAY)


def test_the_archived_read_resumes_from_its_cursor():
    entry = {"status": "bulk_requested", "mode": "incremental", "gap_from": iso(days_ago(10)),
             "snapshot_status_id": status_id("inc"), "requested_at": iso(NOW), "archived_after": "a2"}
    client, state = expired(days_ago(10), baselines={"contacts": entry})
    tap_state.journal(state)["offset"] = off("o0")
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([{"id": "4", "archivedAt": iso(days_ago(1))}])})
    run = Run(state=state, client=client, crm=crm)()
    assert crm.calls[0] == ("GET", CONTACTS_LIST, {"limit": 100, "archived": "true", "after": "a2"})
    assert [r["id"] for r in run.out.records("contacts")] == ["4"]


def test_an_archived_record_without_archived_at_is_still_deleted():
    client, state = expired(days_ago(10))
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([{"id": "4", "updatedAt": iso(days_ago(2))}])})
    run = Run(state=state, client=client, crm=crm, pages=[OffsetExpiredError("gone")])()
    assert run.out.records("contacts")[0]["_sdc_deleted_at"] == iso(days_ago(2))
    assert run.out.summary.notes["archived_without_archived_at"] == 1


def test_a_used_up_bulk_cap_still_reads_deletions_from_the_archive_after_the_delay_but_no_records_through_crm():
    baselines = {"contacts": dict(DONE_FULL, bulk_day="2026-12-03", bulk_count=2)}
    client, state = expired(days_ago(10), baselines=baselines)
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([{"id": "2", "archivedAt": iso(days_ago(5))}],
                                                     [{"id": "5", "updatedAt": iso(days_ago(1))}])})
    first = Run(state=state, client=client, crm=crm, pages=[OffsetExpiredError("gone")], no_bulk_ok=True)()
    # The run fails without a bulk snapshot, so it doesn't wait for the archived read either.
    assert crm.calls == [] and "archived_done" not in first.journal()["baselines"]["contacts"]
    assert sum(first.clock.sleeps) < baseline.MIN_BULK_SNAPSHOT_DELAY.total_seconds()
    assert "daily limit" in str(first.error)

    run = rerun(first, DELAY_SECONDS, no_bulk_ok=True)
    assert run.calls("bulk") == []
    assert [call[2]["archived"] for call in crm.calls] == ["true"]
    assert [(r["id"], r["_hs_action"]) for r in run.out.records("contacts")] == [("2", "DELETE")]
    entry = run.journal()["baselines"]["contacts"]
    assert entry["status"] == tap_state.BASELINE_PENDING and entry["mode"] == "incremental"
    assert entry["archived_done"] is True and "complete" not in entry
    assert "daily limit" in str(run.error) and run.out.kinds()[-1] == "STATE"


def test_the_archived_read_waits_for_the_bulk_delay():
    client, state = expired(days_ago(10))
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([{"id": "2", "archivedAt": iso(days_ago(5))}])})
    first = Run(state=state, client=client, crm=crm, pages=[OffsetExpiredError("gone")], max_run_seconds=60)()
    assert crm.calls == [] and first.calls("bulk") == []
    assert first.out.records("contacts") == []
    assert "archived_done" not in first.journal()["baselines"]["contacts"]

    early = rerun(first, DELAY_SECONDS - 1, max_run_seconds=1)
    assert crm.calls == [] and early.out.records("contacts") == []

    second = rerun(first, DELAY_SECONDS)
    assert [call[2] for call in crm.calls] == [{"limit": 100, "archived": "true"}]
    assert [(r["id"], r["_hs_action"]) for r in second.out.records("contacts")] == [("2", "DELETE")]
    assert second.journal()["baselines"]["contacts"]["archived_done"] is True


def test_a_run_waits_out_the_bulk_delay_for_the_archived_read():
    client, state = expired(days_ago(10))
    client.bulk_ids = [status_id("inc")]
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([{"id": "2", "archivedAt": iso(days_ago(5))}])})
    run = Run(state=state, client=client, crm=crm, pages=[OffsetExpiredError("gone")])()
    assert DELAY_SECONDS in run.clock.sleeps
    assert [(r["id"], r["_hs_action"]) for r in run.out.records("contacts")] == [("2", "DELETE")]
    assert run.journal()["baselines"]["contacts"]["archived_done"] is True


def test_a_record_archived_just_before_the_pin_and_listed_later_gets_its_delete_row():
    clock = FakeClock(NOW)
    archived_at = NOW - datetime.timedelta(seconds=4)
    listed_from = NOW + datetime.timedelta(minutes=5)

    def answer(params):
        listed = clock.now() >= listed_from and params.get("archived") == "true"
        return {"results": [{"id": "9", "archived": True, "archivedAt": iso(archived_at)}] if listed else []}

    client, state = expired(days_ago(10))
    client.bulk_ids = [status_id("inc")]
    crm = FakeCrm(gets={CONTACTS_LIST: answer})
    run = Run(state=state, client=client, crm=crm, clock=clock, pages=[OffsetExpiredError("gone")])()
    assert [(r["id"], r["_hs_action"], r["_sdc_deleted_at"]) for r in run.out.records("contacts")] == [
        ("9", "DELETE", iso(archived_at))]


def test_a_partly_done_archived_read_continues_without_waiting_for_the_delay():
    entry = {"status": "bulk_requested", "mode": "incremental", "gap_from": iso(days_ago(10)), "method": "bulk",
             "began_at": iso(NOW), "snapshot_status_id": status_id("inc"), "requested_at": iso(NOW),
             "archived_after": "a2"}
    client, state = expired(days_ago(10), baselines={"contacts": entry})
    tap_state.journal(state)["offset"] = off("o0")
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([{"id": "4", "archivedAt": iso(days_ago(1))}])})
    run = Run(state=state, client=client, crm=crm, max_run_seconds=1)()
    assert crm.calls == [("GET", CONTACTS_LIST, {"limit": 100, "archived": "true", "after": "a2"})]
    assert [r["id"] for r in run.out.records("contacts")] == ["4"]
    assert run.journal()["baselines"]["contacts"]["archived_done"] is True


def test_a_refused_archived_read_keeps_its_backoff_and_is_not_taken_for_an_older_crm_v3_baseline():
    entry = {"status": "unavailable", "mode": "incremental", "gap_from": iso(days_ago(10)), "method": "bulk",
             "snapshot_status_id": status_id("inc"), "requested_at": iso(days_ago(0, seconds=1800)),
             "unavailable_count": 1, "unavailable_at": iso(days_ago(0, seconds=600)), "reason": "HTTP 403"}
    client, state = expired(days_ago(10), baselines={"contacts": entry})
    tap_state.journal(state)["offset"] = off("o0")
    run = Run(state=state, client=client)()
    assert run.calls("bulk") == [] and run.crm.calls == []
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_UNAVAILABLE
    assert "contacts" in run.out.summary.unavailable and run.error is None


def test_a_failed_incremental_bulk_snapshot_is_requested_again_for_the_same_window():
    entry = {"status": "bulk_requested", "mode": "incremental", "gap_from": iso(days_ago(10)),
             "snapshot_status_id": status_id("inc"), "requested_at": iso(NOW), "archived_done": True,
             "bulk_day": "2026-12-03", "bulk_count": 1}
    client, state = expired(days_ago(10), baselines={"contacts": entry})
    tap_state.journal(state)["offset"] = off("o0")
    client.statuses[status_id("inc")] = {"status": "FAILED"}
    run = Run(state=state, client=client)()
    assert client.bulk_updated_after == [days_ago(10) - datetime.timedelta(hours=1)]
    entry = run.journal()["baselines"]["contacts"]
    assert (entry["mode"], entry["gap_from"], entry["archived_done"]) == ("incremental", iso(days_ago(10)), True)


# Gaps over 90 days and first runs

def test_a_120_day_gap_takes_a_full_baseline_under_a_new_version_and_activates_it():
    client, state = expired(days_ago(120))
    client.bulk_ids = [status_id("full")]
    first = Run(state=state, client=client, pages=[OffsetExpiredError("gone"), page((off("o1"), "f1"))],
                files={"f1": [snapshot_event(1, iso(NOW), {"firstname": "Ann", "lastmodifieddate": iso(NOW)})]})()
    assert client.bulk_updated_after == [None]
    assert first.journal()["versions"]["contacts"] == NOW_MS
    assert first.out.versions("contacts") == [NOW_MS]
    assert first.out.activations() == []

    client.statuses[status_id("full")] = {"status": "SUCCESS"}
    second = rerun(first, 600, pages=[page((off("o2"), "f2"))],
                   files={"f2": [snapshot_event(2, iso(NOW), {"firstname": "Bo", "lastmodifieddate": iso(NOW)})]})
    assert second.out.versions("contacts") == [NOW_MS]
    assert second.out.activations() == [("contacts", NOW_MS)]
    kinds = second.out.kinds()
    assert kinds.index("RECORD:contacts") < kinds.index("ACTIVATE_VERSION:contacts")
    assert second.journal()["baselines"]["contacts"]["complete"] is True
    # The run waited for a caught-up read that started 2 minutes after SUCCESS was seen.
    assert second.journal()["caught_up_at"] == iso(NOW + datetime.timedelta(seconds=600) + baseline.READY_DELAY)


def test_activation_waits_for_a_read_that_started_after_success_plus_the_ready_delay():
    client, state = expired(days_ago(120))
    client.bulk_ids = [status_id("full")]
    first = Run(state=state, client=client, pages=[OffsetExpiredError("gone")])()
    assert first.journal()["baselines"]["contacts"]["status"] == "bulk_requested"

    client.statuses[status_id("full")] = {"status": "SUCCESS"}
    second = rerun(first, 900, max_run_seconds=10)
    assert second.out.activations() == []
    entry = second.journal()["baselines"]["contacts"]
    assert entry["status"] == "done" and "complete" not in entry
    assert entry["success_at"] == iso(NOW + datetime.timedelta(seconds=900))

    third = rerun(second, 900 + 450)
    assert third.out.activations() == [("contacts", NOW_MS)]
    assert third.clock.sleeps == [150.0]


def test_activation_also_waits_until_the_snapshots_events_have_stopped():
    client, state = expired(days_ago(120))
    client.bulk_ids = [status_id("full")]
    first = Run(state=state, client=client, pages=[OffsetExpiredError("gone")])()
    client.statuses[status_id("full")] = {"status": "SUCCESS"}
    late = NOW + datetime.timedelta(seconds=900 + 590)
    tap_state.journal(first.state)["baselines"]["contacts"].update(success_at=iso(NOW + datetime.timedelta(seconds=900)),
                                                                    status="done", last_event_at=iso(late))
    second = rerun(first, 900 + 600)
    assert second.out.activations() == [("contacts", NOW_MS)]
    assert second.journal()["caught_up_at"] == iso(late + baseline.EVENT_QUIET)


def test_a_bulk_image_is_stamped_no_later_than_the_baselines_start():
    client, state = expired(days_ago(120))
    client.bulk_ids = [status_id("full")]
    first = Run(state=state, client=client, pages=[OffsetExpiredError("gone")])()
    entry = first.journal()["baselines"]["contacts"]
    assert entry["began_at"] == iso(NOW)
    assert entry["bulk_not_before"] == iso(NOW + baseline.DEFAULT_BULK_SNAPSHOT_DELAY)
    assert entry["requested_at"] == iso(NOW + baseline.DEFAULT_BULK_SNAPSHOT_DELAY)
    second = rerun(first, 900, pages=[page((off("o1"), "f1"))], files={"f1": [
        snapshot_event(1, iso(NOW + datetime.timedelta(seconds=600)), {"firstname": "A"},
                       snapshot_status_id=status_id("full"))]})
    assert second.out.records("contacts")[0]["_hs_occurred_at"] == iso(NOW)


def test_a_bounded_run_that_ends_before_the_delay_requests_the_bulk_snapshot_next_run():
    client, state = expired(days_ago(120))
    first = Run(state=state, client=client, pages=[OffsetExpiredError("gone")], max_run_seconds=60)()
    assert first.calls("bulk") == []
    assert first.journal()["baselines"]["contacts"]["bulk_not_before"] == iso(NOW + baseline.DEFAULT_BULK_SNAPSHOT_DELAY)
    second = rerun(first, DELAY_SECONDS + 1)
    assert second.calls("bulk") == [("bulk", "0-1")]


def test_a_bulk_gate_noted_in_state_reads_nothing_through_crm_and_fails_without_waiting():
    client, state = expired(days_ago(120))
    tap_state.journal(state)["gated"] = {"bulk_snapshot": {"noted_at": iso(days_ago(0, seconds=3600)), "reason": "x"}}
    run = Run(state=state, client=client, pages=[OffsetExpiredError("gone")], no_bulk_ok=True)()
    assert run.calls("bulk") == [] and run.crm.calls == []
    entry = run.journal()["baselines"]["contacts"]
    assert entry["status"] == tap_state.BASELINE_PENDING and entry["version"] == NOW_MS
    assert run.out.activations() == []
    assert "not available for this app and portal" in str(run.error)
    assert run.clock.sleeps == []


def test_a_first_run_is_a_full_baseline_whose_records_carry_its_version():
    run = Run(pages=[page((off("o1"), "f1"))], files={"f1": [snapshot_event(1, iso(NOW), {"firstname": "A", "lastmodifieddate": iso(NOW)})]})()
    assert run.journal()["baselines"]["contacts"]["mode"] == "full"
    assert run.out.versions("contacts") == [run.journal()["versions"]["contacts"]]
    assert run.journal()["versions"]["contacts"] >= NOW_MS


def test_a_new_version_is_always_above_the_last_one():
    client, state = expired(days_ago(120), versions={"contacts": NOW_MS + 5})
    run = Run(state=state, client=client, pages=[OffsetExpiredError("gone")])()
    assert run.journal()["versions"]["contacts"] == NOW_MS + 6


# The association re-read

def v4_path(from_type, to_type):
    return "/crm/v4/associations/{}/{}/batch/read".format(from_type, to_type)


def association_crm():
    def contacts_to_companies(body):
        results = []
        for item in body["inputs"]:
            if item["id"] == "1" and item.get("after") is None:
                results.append({"from": {"id": "1"}, "to": [{"toObjectId": 9, "associationTypes": [
                    {"category": "HUBSPOT_DEFINED", "typeId": 1, "label": "Primary"},
                    {"category": "HUBSPOT_DEFINED", "typeId": 279, "label": None}]}],
                    "paging": {"next": {"after": "p2"}}})
            elif item["id"] == "1":
                results.append({"from": {"id": "1"}, "to": [{"toObjectId": 10, "associationTypes": [
                    {"category": "USER_DEFINED", "typeId": 28, "label": "Billing"}]}]})
        return {"status": "COMPLETE", "results": results}

    return FakeCrm(posts={
        v4_path("0-1", "0-1"): {"results": []},
        v4_path("0-1", "0-2"): contacts_to_companies,
        v4_path("0-2", "0-1"): {"results": [{"from": {"id": "9"}, "to": [{"toObjectId": 1, "associationTypes": [
            {"category": "HUBSPOT_DEFINED", "typeId": 280}]}]}]},
        v4_path("0-2", "0-2"): CrmError("HTTP 400 no such association", 400),
    })


def association_keys(records):
    return sorted((r["from_object_id"], r["to_object_id"], r["association_type_id"]) for r in records)


def test_a_full_baseline_rereads_associations_under_its_version_and_activates_them_last():
    client = FakeJournalClient()
    client.bulk_ids = [status_id("c"), status_id("co")]
    client.statuses.update({status_id("c"): {"status": "SUCCESS"}, status_id("co"): {"status": "SUCCESS"}})
    crm = association_crm()
    run = Run("contacts", "companies", "associations", client=client, crm=crm,
              pages=[page((off("o1"), "f1"))],
              files={"f1": [snapshot_event(1, iso(NOW), {}), snapshot_event(2, iso(NOW), {}),
                            snapshot_event(9, iso(NOW), {}, object_type_id="0-2")]})()
    version = run.journal()["versions"]["contacts"]
    read_at = datetime.datetime.fromtimestamp(version / 1000, datetime.timezone.utc)
    rows = run.out.records("associations")
    assert association_keys(rows) == [("1", "10", 28), ("1", "9", 1), ("1", "9", 279), ("9", "1", 280)]
    assert rows[0] == {"from_object_type_id": "0-1", "from_object_id": "1", "to_object_type_id": "0-2",
                       "to_object_id": "9", "association_type_id": 1, "association_category": "HUBSPOT_DEFINED",
                       "_hs_occurred_at": iso(read_at), "_hs_action": "SNAPSHOT", "_hs_full_record": False,
                       "_sdc_deleted_at": None}
    assert set(run.out.versions("associations")) == {version}
    assert run.out.activations() == [("contacts", version), ("companies", version), ("associations", version)]
    first_post = [call for call in crm.calls if call[1] == v4_path("0-1", "0-2")][0]
    assert first_post[2] == {"inputs": [{"id": "1"}, {"id": "2"}]}
    assert run.out.summary.notes["association_reread_pairs_refused"] == 1
    assert "association_reread" not in run.journal()


def test_an_incremental_baseline_rereads_associations_under_a_new_version():
    client, state = expired(days_ago(10), baselines={"contacts": DONE_FULL, "companies": DONE_FULL})
    client.put_subscription({"subscriptionType": "OBJECT", "portalId": PORTAL_ID, "objectTypeId": "0-2",
                             "actions": ["CREATE", "UPDATE", "DELETE", "MERGE", "RESTORE"],
                             "includeSensitivePropertiesChanged": True}, subscription_id=7)
    tap_state.journal(state)["subscriptions"]["OBJECT:0-2"] = {"id": 7, "verified_at": "x"}
    for sub_id, type_id in ((8, "0-1"), (9, "0-2")):
        client.put_subscription({"subscriptionType": "ASSOCIATION", "portalId": PORTAL_ID, "objectTypeId": type_id,
                                 "actions": ["ASSOCIATION_ADDED", "ASSOCIATION_REMOVED"],
                                 "associatedObjectTypeIds": []}, subscription_id=sub_id)
        tap_state.journal(state)["subscriptions"]["ASSOCIATION:" + type_id] = {"id": sub_id, "verified_at": "x"}
    crm = association_crm()
    crm.gets.update({CONTACTS_LIST: archived_list([]), "/crm/v3/objects/0-2": archived_list([])})
    run = Run("contacts", "companies", "associations", state=state, client=client, crm=crm,
              pages=[OffsetExpiredError("gone"), page((off("o1"), "f1"))],
              files={"f1": [snapshot_event(1, iso(NOW), {})]})()
    assert run.journal()["baselines"]["contacts"]["mode"] == "incremental"
    assert association_keys(run.out.records("associations")) == [("1", "10", 28), ("1", "9", 1), ("1", "9", 279)]
    assert set(run.out.versions("associations")) == {NOW_MS}
    assert run.journal()["versions"] == {"contacts": 111, "associations": NOW_MS}
    assert run.out.activations() == []


# Every record's associations after a gap of up to 90 days

CONTACT_TO_CONTACT = 449


def expired_with_associations(caught_up_at, baselines=None):
    """expired(), with the contacts ASSOCIATION subscription in place and an earlier associations version."""
    client, state = expired(caught_up_at, baselines=baselines, versions={"contacts": 111, "associations": 111})
    client.put_subscription({"subscriptionType": "ASSOCIATION", "portalId": PORTAL_ID, "objectTypeId": "0-1",
                             "actions": ["ASSOCIATION_ADDED", "ASSOCIATION_REMOVED"], "associatedObjectTypeIds": []},
                            subscription_id=8)
    tap_state.journal(state)["subscriptions"]["ASSOCIATION:0-1"] = {"id": 8, "verified_at": "x"}
    return client, state


def contact_links(links):
    """A contacts-to-contacts v4 batch read answering each from-id with its to-ids in `links`."""
    def answer(body):
        return {"results": [{"from": {"id": item["id"]}, "to": [
            {"toObjectId": int(to_id), "associationTypes": [{"category": "HUBSPOT_DEFINED",
                                                             "typeId": CONTACT_TO_CONTACT}]}
            for to_id in links[item["id"]]]} for item in body["inputs"] if item["id"] in links]}
    return answer


def v4_inputs(crm):
    return [[item["id"] for item in call[2]["inputs"]] for call in crm.calls if call[1] == v4_path("0-1", "0-1")]


def recover_from_10_day_gap(v4_answer):
    """An incremental recovery whose bulk snapshot lists contact 1 unchanged and contact 2 changed."""
    client, state = expired_with_associations(days_ago(10))
    client.bulk_ids = [status_id("inc")]
    client.statuses[status_id("inc")] = {"status": "SUCCESS"}
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([])}, posts={v4_path("0-1", "0-1"): v4_answer})
    # The snapshot's events come in a page read after it was requested, the delay after the pin.
    return Run("contacts", "associations", state=state, client=client, crm=crm,
               pages=[OffsetExpiredError("gone"), page((off("o0"), "f0")), page((off("oa"), "f0")),
                      page((off("o1"), "f1"))],
               files={"f0": [],
                      "f1": [snapshot_event(1, iso(NOW), {}, snapshot_status_id=status_id("inc")),
                             snapshot_event(2, iso(NOW), {"firstname": "Bo"}, snapshot_status_id=status_id("inc"))]})()


def test_an_association_only_change_during_a_10_day_gap_is_recovered():
    run = recover_from_10_day_gap(contact_links({"1": ["3"]}))
    assert [r["id"] for r in run.out.records("contacts")] == ["2"]
    assert v4_inputs(run.crm) == [["1", "2"]]
    assert association_keys(run.out.records("associations")) == [("1", "3", CONTACT_TO_CONTACT)]
    assert set(run.out.versions("associations")) == {NOW_MS}
    assert run.out.activations() == [("associations", NOW_MS)]
    assert run.journal()["versions"]["contacts"] == 111
    assert "association_reread" not in run.journal()


def test_an_association_removed_during_a_10_day_gap_is_swept():
    run = recover_from_10_day_gap(contact_links({"1": ["3"]}))
    # The target's associations table: 1 -> 4 was there before the gap and was removed during it.
    table = {("1", "3", CONTACT_TO_CONTACT): 111, ("1", "4", CONTACT_TO_CONTACT): 111}
    for message in run.out.messages:
        if getattr(message, "stream", None) != "associations":
            continue
        if isinstance(message, singer.RecordMessage):
            table[(message.record["from_object_id"], message.record["to_object_id"],
                   message.record["association_type_id"])] = message.version
        elif isinstance(message, singer.ActivateVersionMessage):
            table = {key: version for key, version in table.items() if version >= message.version}
    assert table == {("1", "3", CONTACT_TO_CONTACT): NOW_MS}


def test_a_refused_pair_keeps_an_incremental_rereads_version_from_being_activated():
    run = recover_from_10_day_gap(CrmError("HTTP 403 scope", 403))
    assert run.journal()["baselines"]["contacts"]["complete"] is True
    assert run.out.activations() == []
    assert run.out.summary.notes["association_version_not_activated"] == 1
    assert "association_reread" not in run.journal()


def test_an_unfinished_incremental_reread_resumes_under_its_version_on_the_next_run():
    client, state = expired_with_associations(days_ago(10))
    client.bulk_ids = [status_id("inc")]
    client.statuses[status_id("inc")] = {"status": "SUCCESS"}
    crm = FakeCrm(gets={CONTACTS_LIST: archived_list([])}, posts={v4_path("0-1", "0-1"): CrmError("HTTP 500", 500)})
    first = Run("contacts", "associations", state=state, client=client, crm=crm,
                pages=[OffsetExpiredError("gone"), page((off("o0"), "f0")), page((off("oa"), "f0")),
                       page((off("o1"), "f1"))],
                files={"f0": [], "f1": [snapshot_event(1, iso(NOW), {}, snapshot_status_id=status_id("inc"))]},
                max_run_seconds=2500)()
    reread = first.journal()["association_reread"]
    assert (reread["version"], reread["pending"]) == (NOW_MS, {"0-1": ["1"]})
    assert first.out.activations() == []

    crm.posts[v4_path("0-1", "0-1")] = contact_links({"1": ["3"]})
    second = rerun(first, 600)
    assert set(second.out.versions("associations")) == {NOW_MS}
    assert second.out.activations() == [("associations", NOW_MS)]
    assert "association_reread" not in second.journal()


def rereader_for(state, crm, out=None, clock=None):
    out = out or Captured()
    routing = Routing.from_specs(PORTAL_ID, selected_streams(catalog("contacts", "associations")))
    return AssociationRereader(state, crm, routing, out.emitter, out.summary, clock or FakeClock(), stop_event()), out


def pending_state(ids):
    state = {}
    tap_state.start(state, PORTAL_ID)
    tap_state.journal(state)["association_reread"] = {"version": None, "streams": ["contacts"],
                                                      "pending": {"0-1": list(ids)}}
    return state


def test_the_reread_reads_1000_ids_at_a_time_and_resumes_after_a_stop():
    state = pending_state(str(i) for i in range(2500))
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): {"results": []}})
    rereader, out = rereader_for(state, crm)
    rereader.drain(deadline_reached=lambda: len(crm.calls) >= 2)
    assert [len(call[2]["inputs"]) for call in crm.calls] == [1000, 1000]
    saved = json.loads(json.dumps(out.states()[-1]))
    assert saved["bookmarks"]["_journal"]["association_reread"]["pending"]["0-1"][0] == "2000"

    crm = FakeCrm(posts={v4_path("0-1", "0-1"): {"results": []}})
    rereader, _ = rereader_for(saved, crm)
    rereader.drain()
    assert [len(call[2]["inputs"]) for call in crm.calls] == [500]
    assert tap_state.journal(saved)["association_reread"]["pending"] == {}


def test_a_reread_turn_writes_state_once_and_says_more_is_left(monkeypatch):
    monkeypatch.setattr(associations, "CHUNKS_PER_TURN", 2)
    state = pending_state(str(i) for i in range(2500))
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): {"results": []}})
    rereader, out = rereader_for(state, crm)
    assert rereader.drain() is True
    assert [len(call[2]["inputs"]) for call in crm.calls] == [1000, 1000]
    assert len(out.states()) == 1
    assert rereader.drain() is False
    assert tap_state.journal(state)["association_reread"]["pending"] == {}


def test_trim_reads_the_pending_ids_down_to_the_bound_and_leaves_state_to_the_caller(monkeypatch):
    monkeypatch.setattr(associations, "MAX_PENDING", 1500)
    state = pending_state(str(i) for i in range(3200))
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): {"results": []}})
    rereader, out = rereader_for(state, crm)
    rereader.trim()
    assert [len(call[2]["inputs"]) for call in crm.calls] == [1000, 1000]
    assert len(tap_state.journal(state)["association_reread"]["pending"]["0-1"]) == 1200
    assert out.states() == []


def test_a_failed_reread_keeps_its_ids_pending():
    state = pending_state(["1", "2"])
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): CrmError("HTTP 500", 500)})
    rereader, out = rereader_for(state, crm)
    rereader.drain()
    assert tap_state.journal(state)["association_reread"]["pending"] == {"0-1": ["1", "2"]}
    assert out.summary.notes["association_reread_failures"] == 1


def test_collect_only_takes_registered_streams_and_drops_duplicates():
    state = pending_state(["1"])
    rereader, _ = rereader_for(state, FakeCrm())
    rereader.collect([("0-1", "1"), ("0-1", "2"), ("0-1", "2"), ("0-2", "9")])
    assert tap_state.journal(state)["association_reread"]["pending"] == {"0-1": ["1", "2"]}


@pytest.mark.parametrize("status, activated", [("complete", True), ("unavailable", False)])
def test_the_reread_activates_its_version_only_when_every_stream_was_read(status, activated):
    state = pending_state([])
    tap_state.journal(state)["association_reread"]["version"] = 42
    rereader, out = rereader_for(state, FakeCrm())
    assert rereader.finish_if_complete(lambda _stream_id: "in_progress") is False
    assert rereader.finish_if_complete(lambda _stream_id: status) is True
    assert out.activations() == ([("associations", 42)] if activated else [])
    assert "association_reread" not in tap_state.journal(state)


def test_a_pair_refused_with_403_is_kept_and_blocks_the_version():
    state = pending_state(["1"])
    tap_state.journal(state)["association_reread"]["version"] = 42
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): CrmError("HTTP 403 scope", 403)})
    rereader, out = rereader_for(state, crm)
    rereader.drain()
    assert tap_state.journal(state)["association_reread"]["refused"] == {"0-1>0-1": 403}
    saved = json.loads(json.dumps(state))
    rereader, out = rereader_for(saved, FakeCrm())
    assert rereader.finish_if_complete(lambda _stream_id: "complete") is True
    assert out.activations() == []
    assert out.summary.notes["association_version_not_activated"] == 1


def test_reread_rows_are_stamped_with_the_reads_start():
    clock = FakeClock()
    started = clock.now()

    def slow_read(_body):
        clock.advance(30)
        return {"results": [{"from": {"id": "1"}, "to": [{"toObjectId": 2, "associationTypes": [
            {"category": "HUBSPOT_DEFINED", "typeId": 1}]}]}]}

    state = pending_state(["1"])
    rereader, out = rereader_for(state, FakeCrm(posts={v4_path("0-1", "0-1"): slow_read}), clock=clock)
    rereader.drain()
    assert out.records("associations")[0]["_hs_occurred_at"] == iso(started)


def test_a_single_stream_baseline_also_rereads_the_reverse_direction_toward_it():
    state = {}
    tap_state.start(state, PORTAL_ID)
    tap_state.journal(state)["association_reread"] = {"version": None, "streams": ["companies"],
                                                      "pending": {"0-2": ["9"]}}
    crm = FakeCrm(posts={
        v4_path("0-2", "0-1"): {"results": [{"from": {"id": "9"}, "to": [
            {"toObjectId": 1, "associationTypes": [{"category": "HUBSPOT_DEFINED", "typeId": 280}]},
            {"toObjectId": 2, "associationTypes": [{"category": "HUBSPOT_DEFINED", "typeId": 280}]}]}]},
        v4_path("0-2", "0-2"): {"results": []},
        v4_path("0-1", "0-2"): {"results": [{"from": {"id": "1"}, "to": [{"toObjectId": 9, "associationTypes": [
            {"category": "HUBSPOT_DEFINED", "typeId": 279}]}]}]},
    })
    out = Captured()
    routing = Routing.from_specs(PORTAL_ID, selected_streams(catalog("contacts", "companies", "associations")))
    AssociationRereader(state, crm, routing, out.emitter, out.summary, FakeClock(), stop_event()).drain()
    reverse = [call for call in crm.calls if call[1] == v4_path("0-1", "0-2")]
    assert reverse == [("POST", v4_path("0-1", "0-2"), {"inputs": [{"id": "1"}, {"id": "2"}]})]
    assert not any(call[1] == v4_path("0-1", "0-1") for call in crm.calls)
    assert association_keys(out.records("associations")) == [("1", "9", 279), ("9", "1", 280), ("9", "2", 280)]
    assert tap_state.journal(state)["association_reread"]["pending"] == {}


def test_pending_ids_of_a_type_no_longer_selected_are_dropped():
    state = pending_state(["1"])
    tap_state.journal(state)["association_reread"]["pending"]["0-3"] = ["5"]
    tap_state.journal(state)["association_reread"]["streams"].append("deals")
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): {"results": []}})
    rereader, _ = rereader_for(state, crm)
    rereader.drain()
    assert [call[1] for call in crm.calls] == [v4_path("0-1", "0-1")]
    assert tap_state.journal(state)["association_reread"]["streams"] == ["contacts"]


def test_the_reread_is_drained_after_each_journal_batch():
    client = FakeJournalClient()
    files = {"f{}".format(i): [snapshot_event(i, iso(NOW), {})] for i in (1, 2, 3)}
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): {"results": []}})
    run = Run("contacts", "associations", client=client, crm=crm, journal_entries_per_batch=1,
              pages=[page((off("o1"), "f1")), page((off("o2"), "f2")), page((off("o3"), "f3"))], files=files)()
    pending_sizes = [len((s["bookmarks"]["_journal"].get("association_reread") or {}).get("pending", {}).get("0-1", []))
                     for s in run.out.states()]
    assert max(pending_sizes) == 1
    assert [call[2]["inputs"] for call in crm.calls if call[0] == "POST"] == [[{"id": "1"}], [{"id": "2"}],
                                                                              [{"id": "3"}]]


def test_the_reread_leaves_out_rows_of_gdpr_deleted_contacts():
    client = FakeJournalClient()
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): {"results": [
        {"from": {"id": "1"}, "to": [{"toObjectId": 2, "associationTypes": [{"category": "HUBSPOT_DEFINED",
                                                                              "typeId": 1}]},
                                     {"toObjectId": 3, "associationTypes": [{"category": "HUBSPOT_DEFINED",
                                                                              "typeId": 1}]}]}]}})
    state = {}
    tap_state.start(state, PORTAL_ID)
    tap_state.journal(state)["gdpr_deleted"] = {"3": iso(NOW)}
    run = Run("contacts", "associations", state=state, client=client, crm=crm,
              pages=[page((off("o1"), "f1"))], files={"f1": [snapshot_event(1, iso(NOW), {})]})()
    assert association_keys(run.out.records("associations")) == [("1", "2", 1)]
    assert run.out.summary.notes["association_rows_suppressed_by_gdpr"] == 1


def test_a_gdpr_deletion_drops_the_contacts_pending_reread():
    state = pending_state(["1", "2"])
    rereader, _ = rereader_for(state, FakeCrm())
    rereader.forget("0-1", ["2"])
    assert tap_state.journal(state)["association_reread"]["pending"] == {"0-1": ["1"]}


def test_ids_read_under_an_earlier_version_are_collected_again_for_a_new_one():
    state = pending_state([])
    crm = FakeCrm(posts={v4_path("0-1", "0-1"): {"results": []}})
    rereader, _ = rereader_for(state, crm)
    rereader.use_version(41)
    rereader.collect([("0-1", "1")])
    rereader.drain()
    rereader.collect([("0-1", "1")])
    assert tap_state.journal(state)["association_reread"]["pending"] == {}
    rereader.use_version(42)
    rereader.collect([("0-1", "1")])
    assert tap_state.journal(state)["association_reread"]["pending"] == {"0-1": ["1"]}
