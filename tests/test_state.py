"""The tap's state."""
import json

from tap_hubspot_v2 import state as tap_state


def test_start_creates_the_journal_state():
    state = {}
    tap_state.start(state, 123)
    assert state == {"bookmarks": {"_journal": {"portal_id": 123, "subscriptions": {}, "baselines": {},
                                                "pending_snapshots": [], "gated": {}, "versions": {},
                                                "bulk_usage": {}}}}


def test_start_drops_state_of_another_portal_and_malformed_parts():
    state = {"bookmarks": {"_journal": {"portal_id": 9, "offset": "x"}}}
    tap_state.start(state, 123)
    assert "offset" not in tap_state.journal(state)
    state = {"bookmarks": {"_journal": {"portal_id": 123, "offset": "x", "subscriptions": [],
                                        "pending_snapshots": "bad"}}}
    tap_state.start(state, 123)
    assert tap_state.journal(state)["offset"] == "x"
    assert tap_state.journal(state)["subscriptions"] == {}
    assert tap_state.journal(state)["pending_snapshots"] == []


def test_reset_baseline_leaves_the_bulk_usage_alone():
    state = {}
    tap_state.start(state, 1)
    tap_state.set_bulk_used(state, "0-1", "2026-12-03", 1)
    tap_state.baseline(state, "contacts").update(status="done", snapshot_status_id="s")
    tap_state.reset_baseline(state, "contacts")
    tap_state.restart_baseline(state, "contacts")
    assert tap_state.baseline(state, "contacts") == {"status": "pending"}
    assert tap_state.bulk_used(state, "0-1", "2026-12-03") == 1


def test_bulk_usage_is_per_type_and_day_and_other_days_are_pruned():
    state = {}
    tap_state.start(state, 1)
    tap_state.set_bulk_used(state, "0-1", "2026-12-02", 2)
    tap_state.set_bulk_used(state, "0-2", "2026-12-03", 1)
    tap_state.journal(state)["bulk_usage"]["0-3"] = {"date": "2026-12-03", "count": "many"}
    assert tap_state.bulk_used(state, "0-1", "2026-12-03") == 0
    assert tap_state.journal(state)["bulk_usage"] == {"0-2": {"date": "2026-12-03", "count": 1}}


def test_start_adds_the_bulk_usage_to_older_state():
    state = {"bookmarks": {"_journal": {"portal_id": 1, "baselines": {}}}}
    tap_state.start(state, 1)
    assert tap_state.journal(state)["bulk_usage"] == {}


def test_a_stream_bulk_count_of_older_state_moves_into_the_bulk_usage():
    state = {}
    tap_state.start(state, 1)
    tap_state.baseline(state, "contacts").update(status="done", bulk_day="2026-12-03", bulk_count=2)
    tap_state.set_bulk_used(state, "0-1", "2026-12-03", 1)
    tap_state.adopt_bulk_count(state, "contacts", "0-1")
    assert tap_state.baseline(state, "contacts") == {"status": "done"}
    assert tap_state.journal(state)["bulk_usage"] == {"0-1": {"date": "2026-12-03", "count": 2}}
    tap_state.adopt_bulk_count(state, "companies", "0-2")
    assert "0-2" not in tap_state.journal(state)["bulk_usage"]


def test_pending_snapshots_are_deduplicated_and_survive_a_round_trip():
    state = {}
    tap_state.start(state, 1)
    tap_state.add_pending_snapshots(state, [("0-1", "5"), ("0-1", "5"), ("0-2", "6")])
    state = json.loads(json.dumps(state))
    assert tap_state.pending_snapshots(state) == [("0-1", "5"), ("0-2", "6")]
    tap_state.add_pending_snapshots(state, [("0-1", "5")])
    tap_state.remove_pending_snapshots(state, [("0-1", "5")])
    assert tap_state.pending_snapshots(state) == [("0-2", "6")]


def test_rest_bookmarks_live_under_their_stream_ids():
    state = {}
    tap_state.rest_bookmark(state, "owners")["last_polled_at"] = "t"
    assert state == {"bookmarks": {"owners": {"last_polled_at": "t"}}}


def test_malformed_pending_snapshots_are_skipped_and_dropped_on_removal():
    state = {}
    tap_state.start(state, 1)
    tap_state.journal(state)["pending_snapshots"] = [["0-1", "5"], 7, ["0-1"], None, ["0-2", "6"]]
    assert tap_state.pending_snapshots(state) == [("0-1", "5"), ("0-2", "6")]
    tap_state.add_pending_snapshots(state, [("0-1", "5")])
    tap_state.remove_pending_snapshots(state, [("0-1", "5")])
    assert tap_state.journal(state)["pending_snapshots"] == [["0-2", "6"]]


def test_reasons_kept_in_state_are_cut_to_1_kb():
    state = {}
    tap_state.start(state, 1)
    tap_state.note_gated(state, "bulk_snapshot", "x" * 5000, "t")
    assert len(tap_state.journal(state)["gated"]["bulk_snapshot"]["reason"]) == tap_state.MAX_REASON_LENGTH
    assert tap_state.reason("short") == "short"
