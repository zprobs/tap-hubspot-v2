"""A journal clear keeps an older baseline row from bringing the cleared value back."""
import logging

from tap_hubspot_v2 import baseline_clears, events
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.events import records_for_batch
from tap_hubspot_v2.output import RunSummary

from tests.fakes import PORTAL_ID, FakeJournalClient, crm_event, iso, off, page, snapshot_event, status_id, utc
from tests.test_end_to_end import Target
from tests.test_events import routing
from tests.test_gap import rerun
from tests.test_sync import Run

BEGAN = utc(2026, 12, 3, 12, 0, 0)
CREATED = utc(2026, 12, 3, 12, 1, 0)
CLEARED = utc(2026, 12, 3, 12, 5, 0)
BULK = status_id("bulk")


def ms(moment):
    return events.to_millis(moment)


def bulk_client():
    client = FakeJournalClient()
    client.bulk_ids = [BULK]
    return client


def live_changes():
    """Contact 1 is created with a first name, which a live change then clears."""
    return [crm_event("CREATE", 1, iso(CREATED), changes={"firstname": "Ann", "email": "a@b.c"}),
            crm_event("UPDATE", 1, iso(CLEARED), changes={"firstname": ""})]


def bulk_row(modified, **properties):
    return snapshot_event(1, iso(BEGAN), dict(properties, lastmodifieddate=iso(modified)), snapshot_status_id=BULK)


def test_a_bulk_row_read_before_a_clear_loaded_first_leaves_the_cleared_column_empty():
    client = bulk_client()
    client.statuses[BULK] = {"status": "SUCCESS"}
    # The export read contact 1 before its first name was cleared, so its stamp is older than the clear.
    run = Run(client=client, pages=[page((off("o1"), "f1")), [], page((off("o2"), "f2"))], files={
        "f1": live_changes(), "f2": [bulk_row(CREATED, firstname="Ann", email="a@b.c", lastname="Lee")]})()
    snapshots = [r for r in run.out.records("contacts") if r["_hs_action"] == "SNAPSHOT"]
    assert "firstname" not in snapshots[0] and snapshots[0]["lastname"] == "Lee"
    assert run.out.summary.notes[events.BASELINE_VALUES_DROPPED] == 1

    row = Target().load(run).rows()["1"]
    assert row["firstname"] is None
    assert row["lastname"] == "Lee" and row["email"] == "a@b.c"


def test_a_bulk_row_newer_than_the_clear_keeps_its_value():
    client = bulk_client()
    client.statuses[BULK] = {"status": "SUCCESS"}
    refilled = utc(2026, 12, 3, 12, 6, 0)
    run = Run(client=client, pages=[page((off("o1"), "f1")), [], page((off("o2"), "f2"))], files={
        "f1": live_changes(), "f2": [bulk_row(refilled, firstname="Annie", email="a@b.c")]})()
    assert run.out.summary.notes[events.BASELINE_VALUES_DROPPED] == 0
    assert Target().load(run).rows()["1"]["firstname"] == "Annie"


def test_clears_survive_a_state_round_trip_mid_baseline_and_go_once_it_completes():
    client = bulk_client()
    first = Run(client=client, pages=[page((off("o1"), "f1"))], files={"f1": live_changes()})()
    entry = first.journal()["baselines"]["contacts"]
    assert entry["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert entry[tap_state.BASELINE_CLEARS] == {"1": {"firstname": ms(CLEARED)}}

    first.client.statuses[BULK] = {"status": "SUCCESS"}
    second = rerun(first, 7200, pages=[page((off("o2"), "f2"))], files={
        "f2": [bulk_row(CREATED, firstname="Ann", email="a@b.c")]})
    snapshots = [r for r in second.out.records("contacts") if r["_hs_action"] == "SNAPSHOT"]
    assert "firstname" not in snapshots[0]
    entry = second.journal()["baselines"]["contacts"]
    assert entry["complete"] is True and tap_state.BASELINE_CLEARS not in entry
    assert Target().load(first).load(second).rows()["1"]["firstname"] is None


def test_a_clear_in_the_same_batch_as_an_older_bulk_row_is_applied_to_it():
    result = records_for_batch([bulk_row(CREATED, firstname="Ann", email="a@b.c")] + live_changes(),
                               routing("contacts"), {BULK: events.BulkSnapshot("full", BEGAN)},
                               baseline_clears={"0-1": {}})
    snapshot = next(record for _, record in result.records if record["_hs_action"] == "SNAPSHOT")
    assert "firstname" not in snapshot and snapshot["email"] == "a@b.c"
    assert result.baseline_values_dropped == 1
    assert result.baseline_clears == [("0-1", "1", "firstname", ms(CLEARED))]


def test_clears_are_not_collected_for_a_stream_without_a_baseline_in_progress():
    result = records_for_batch(live_changes(), routing("contacts"), baseline_clears={})
    assert result.baseline_clears == []


def tracker(entry):
    state = {}
    tap_state.start(state, PORTAL_ID)
    tap_state.journal(state)["baselines"]["contacts"] = entry
    summary = RunSummary()
    return baseline_clears.BaselineClears(state, routing("contacts"), summary), summary


def test_past_the_cap_the_newest_clears_are_kept_with_a_note_and_one_warning(monkeypatch, caplog):
    monkeypatch.setattr(baseline_clears, "MAX_TRACKED", 3)
    entry = {"status": "bulk_requested", "mode": "full"}
    clears, summary = tracker(entry)
    with caplog.at_level(logging.WARNING):
        clears.record([("0-1", str(object_id), "firstname", 1000 + object_id) for object_id in range(5)])
        clears.record([("0-1", "9", "email", 2000)])
    assert entry[tap_state.BASELINE_CLEARS] == {"3": {"firstname": 1003}, "4": {"firstname": 1004},
                                                 "9": {"email": 2000}}
    assert summary.notes[baseline_clears.OVERFLOW] == 3
    assert len([r for r in caplog.records if "journal clears are kept" in r.getMessage()]) == 1


def test_a_clear_again_keeps_its_latest_time_and_malformed_entries_are_dropped():
    entry = {"status": "bulk_requested", "mode": "full",
             tap_state.BASELINE_CLEARS: {"1": {"firstname": 5000, "email": "x"}, "2": "bad"}}
    clears, _ = tracker(entry)
    assert clears.tracked() == {"0-1": {"1": {"firstname": 5000}}}
    clears.record([("0-1", "1", "firstname", 4000), ("0-1", "1", "lastname", 6000)])
    assert entry[tap_state.BASELINE_CLEARS] == {"1": {"firstname": 5000, "lastname": 6000}}


def test_a_complete_baseline_keeps_no_clears():
    entry = {"status": "done", "mode": "full", "complete": True, tap_state.BASELINE_CLEARS: {"1": {"firstname": 1}}}
    clears, _ = tracker(entry)
    assert clears.tracked() == {}
    assert tap_state.BASELINE_CLEARS not in entry


def test_a_restarted_baseline_keeps_its_clears():
    state = {}
    tap_state.start(state, PORTAL_ID)
    tap_state.journal(state)["baselines"]["contacts"] = {
        "status": "bulk_requested", "mode": "full", tap_state.BASELINE_CLEARS: {"1": {"firstname": 1}}}
    tap_state.restart_baseline(state, "contacts")
    assert tap_state.baseline(state, "contacts")[tap_state.BASELINE_CLEARS] == {"1": {"firstname": 1}}
    tap_state.reset_baseline(state, "contacts", mode="full")
    assert tap_state.BASELINE_CLEARS not in tap_state.baseline(state, "contacts")
