"""The list_memberships baseline, read through the lists API when one is owed, and never otherwise."""
import copy
import datetime
import io
import json
import sqlite3

import pytest

from tap_hubspot_v2 import baseline, rest_streams
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.crm_client import CrmAccessError, CrmError
from tap_hubspot_v2.events import parse_instant
from tap_hubspot_v2.journal_client import OffsetExpiredError
from tools.reference_target.target import SqliteTarget

from tests.fakes import FakeClock, FakeCrm, FakeJournalClient, gate_error, iso, list_event, off, page, utc
from tests.test_sync import Run

NOW = utc(2026, 12, 3, 12, 0, 0)
JOINED = utc(2026, 1, 5)
SEARCH = "/crm/v3/lists/search"
STREAM = "list_memberships"


def members_path(list_id):
    return "/crm/v3/lists/{}/memberships".format(list_id)


def member(record_id, joined=None):
    row = {"recordId": record_id}
    if joined is not None:
        row["membershipTimestamp"] = iso(joined)
    return row


def lists_crm(members, object_type_ids=None, on_get=None):
    """
    A lists API with the lists in `members` (list id -> membership rows). The
    search pages 2 lists at a time and each memberships page holds 2 rows.
    `on_get(list_id, params)` is called on each memberships read.
    """
    lists = [{"listId": list_id, "objectTypeId": (object_type_ids or {}).get(list_id, "0-1"), "name": "L" + list_id}
             for list_id in members]

    def search(body):
        start = body.get("offset", 0)
        return {"lists": lists[start:start + 2], "hasMore": start + 2 < len(lists), "offset": start + 2,
                "total": len(lists)}

    def memberships(list_id, rows):
        def answer(params):
            if on_get:
                on_get(list_id, params)
            start = int(params.get("after") or 0)
            data = {"results": rows[start:start + 2]}
            if start + 2 < len(rows):
                data["paging"] = {"next": {"after": str(start + 2)}}
            return data
        return answer

    return FakeCrm(gets={members_path(list_id): memberships(list_id, rows) for list_id, rows in members.items()},
                   posts={SEARCH: search})


def entry(run):
    return run.journal()["baselines"][STREAM]


def version(run):
    return run.journal()["versions"][STREAM]


def again(previous, *names, seconds_later=60, crm=None, pages=(), files=None, client=None, **config):
    """The next run, from the previous run's state as it would be saved and loaded."""
    if client is None:
        client = FakeJournalClient()
        client.subscriptions = copy.deepcopy(previous.client.subscriptions)
    clock = FakeClock(previous.clock.now() + datetime.timedelta(seconds=seconds_later))
    return Run(*(names or previous.names), state=json.loads(json.dumps(previous.state)), client=client,
               crm=crm if crm is not None else FakeCrm(), clock=clock, pages=pages, files=files, **config)()


def first_run(members=None, **kwargs):
    crm = lists_crm(members or {"1": [member("11", JOINED), member("12")], "2": [member("21")]})
    return Run(STREAM, crm=crm, pages=[page((off("o1"), "f1"))], files={"f1": []}, **kwargs)()


def baseline_records(run):
    return [record for record in run.out.records(STREAM) if record["_hs_action"] == "SNAPSHOT"]


def test_a_first_run_reads_every_lists_memberships_and_activates_the_version():
    requested = []

    def on_get(_list_id, _params):
        # Each request takes 5 seconds, so a stamp taken after it would be later than its start.
        requested.append(iso(run.clock.now()))
        run.clock.advance(5)

    members = {"1": [member("11", JOINED), member("12")], "2": [member("21"), member("22"), member("23")]}
    run = Run(STREAM, crm=lists_crm(members, on_get=on_get), pages=[page((off("o1"), "f1"))], files={"f1": []})
    run()
    records = baseline_records(run)
    assert records[:2] == [
        {"list_id": "1", "object_type_id": "0-1", "object_id": "11", "_hs_occurred_at": requested[0],
         "_hs_action": "SNAPSHOT", "_hs_full_record": False, "_sdc_deleted_at": None},
        {"list_id": "1", "object_type_id": "0-1", "object_id": "12", "_hs_occurred_at": requested[0],
         "_hs_action": "SNAPSHOT", "_hs_full_record": False, "_sdc_deleted_at": None}]
    assert [(r["list_id"], r["object_id"], r["_hs_occurred_at"]) for r in records[2:]] == [
        ("2", "21", requested[1]), ("2", "22", requested[1]), ("2", "23", requested[2])]
    assert len(set(requested)) == 3
    assert set(run.out.versions(STREAM)) == {version(run)}
    assert run.out.activations() == [(STREAM, version(run))]
    assert entry(run)["complete"] is True and entry(run)["lists_done"] == 2
    gets = [(path, params) for method, path, params in run.crm.calls if method == "GET"]
    assert gets == [(members_path("1"), {"limit": 250}), (members_path("2"), {"limit": 250}),
                    (members_path("2"), {"limit": 250, "after": "2"})]


def test_the_baseline_is_owed_before_the_pin():
    run = Run(STREAM, crm=lists_crm({"1": []}), pages=[page((off("o1"), "f1"))], files={"f1": []})

    def stopped_at_the_pin():
        raise RuntimeError("stopped at the pin")
    run.client.latest_offset = stopped_at_the_pin
    with pytest.raises(RuntimeError):
        run()
    assert run.out.states()[-1]["bookmarks"]["_journal"]["baselines"][STREAM]["mode"] == baseline.FULL


def test_lists_of_other_object_types_key_their_rows_by_the_lists_type():
    crm = lists_crm({"1": [member("5")]}, object_type_ids={"1": "0-2"})
    run = Run(STREAM, crm=crm, pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert [(r["object_type_id"], r["object_id"]) for r in baseline_records(run)] == [("0-2", "5")]


def test_steady_state_reads_only_the_journal():
    first = first_run()
    files = {"f2": [list_event("ADDED_TO_LIST", 1, 77, "2026-12-03T12:05:00Z")]}
    second = again(first, crm=FakeCrm(), pages=[page((off("o2"), "f2"))], files=files)
    assert second.crm.calls == []
    assert [r["_hs_action"] for r in second.out.records(STREAM)] == ["ADDED_TO_LIST"]
    assert second.out.versions(STREAM) == [version(first)]
    assert second.out.activations() == []


def test_a_gated_list_membership_subscription_reads_nothing_through_rest():
    client = FakeJournalClient()
    client.failing_writes["LIST_MEMBERSHIP"] = gate_error(403, "FEATURE_NOT_ENABLED")
    run = Run(STREAM, client=client, crm=FakeCrm(), pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert run.crm.calls == []
    assert run.out.activations() == []


def test_a_reselected_stream_gets_a_new_baseline():
    first = first_run()
    deselected = again(first, "owners", crm=FakeCrm(gets={"/crm/v3/owners": {"results": []}}))
    assert STREAM not in deselected.journal()["baselines"]
    crm = lists_crm({"1": [member("11")]})
    reselected = again(deselected, STREAM, crm=crm, pages=[page((off("o2"), "f2"))], files={"f2": []})
    assert [r["object_id"] for r in baseline_records(reselected)] == ["11"]
    assert version(reselected) > version(first)
    assert reselected.out.activations() == [(STREAM, version(reselected))]


def test_a_rewritten_subscription_gets_a_new_baseline():
    first = first_run()
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    stored = first.journal()["subscriptions"]["LIST_MEMBERSHIP"]["id"]
    client.subscriptions[stored]["actions"] = ["ADDED_TO_LIST"]
    second = again(first, client=client, crm=lists_crm({"1": [member("11")]}), pages=[page((off("o2"), "f2"))],
                   files={"f2": []})
    assert [r["object_id"] for r in baseline_records(second)] == ["11"]
    assert second.out.activations() == [(STREAM, version(second))]


def test_an_expired_offset_gets_a_full_baseline_whatever_the_gap():
    first = first_run()
    assert first.journal()["caught_up_at"]
    crm = lists_crm({"1": [member("11")]})
    returned = again(first, seconds_later=5 * 86400, crm=crm,
                     pages=[OffsetExpiredError("gone"), page((off("o2"), "f2"))], files={"f2": []})
    assert returned.out.summary.notes["offset_expired"] == 1
    assert entry(returned)["mode"] == baseline.FULL
    assert [r["object_id"] for r in baseline_records(returned)] == ["11"]
    assert version(returned) > version(first)
    assert returned.out.activations() == [(STREAM, version(returned))]


def test_a_stopped_read_resumes_mid_list():
    holder = {}

    def on_get(list_id, params):
        if list_id == "2" and params.get("after") == "2":
            holder["run"].stop.set()

    members = {"1": [member("11")], "2": [member("21"), member("22"), member("23"), member("24"), member("25")]}
    run = Run(STREAM, crm=lists_crm(members, on_get=on_get), pages=[page((off("o1"), "f1"))], files={"f1": []})
    holder["run"] = run
    run()
    stopped = entry(run)
    assert stopped["status"] == tap_state.BASELINE_LIST_IN_PROGRESS
    assert stopped["lists"] == [["2", "0-1"]] and stopped["after"] == "4" and stopped["lists_done"] == 1
    assert run.out.activations() == []

    resumed = again(run, crm=lists_crm(members), pages=[page((off("o2"), "f2"))], files={"f2": []})
    assert [(method, path, params) for method, path, params in resumed.crm.calls] == [
        ("GET", members_path("2"), {"limit": 250, "after": "4"})]
    read = [(r["list_id"], r["object_id"]) for r in baseline_records(run) + baseline_records(resumed)]
    assert read == [("1", "11"), ("2", "21"), ("2", "22"), ("2", "23"), ("2", "24"), ("2", "25")]
    assert resumed.out.activations() == [(STREAM, version(run))]


def test_the_journal_is_read_between_turns_of_a_large_read():
    journal_reads = []

    def on_get(_list_id, _params):
        journal_reads.append(len(run.calls("entries_after")))

    rows = [member(str(100 + i)) for i in range(2 * (3 * rest_streams.PAGES_PER_TURN + 1))]
    run = Run(STREAM, crm=lists_crm({"1": rows}, on_get=on_get), pages=[page((off("o1"), "f1"))], files={"f1": []})
    run()
    pages_per_journal_read = [journal_reads.count(count) for count in sorted(set(journal_reads))]
    assert pages_per_journal_read == [rest_streams.PAGES_PER_TURN] * 3 + [1]
    assert len(baseline_records(run)) == len(rows)


def memberships_table(target):
    cursor = target.execute('SELECT * FROM "list_memberships"')
    names = [d[0] for d in cursor.description]
    return {(row["list_id"], row["object_id"]): row
            for row in (dict(zip(names, values)) for values in cursor.fetchall())}


def test_a_journal_event_read_during_the_baseline_survives_its_activation():
    first = first_run({"1": [member("11"), member("50")]})
    files = {"f2": [list_event("ADDED_TO_LIST", 1, 99, iso(first.clock.now() + datetime.timedelta(days=5)))]}
    returned = again(first, seconds_later=5 * 86400, crm=lists_crm({"1": [member("11")]}),
                     pages=[OffsetExpiredError("gone"), page((off("o2"), "f2"))], files=files)
    journal_rows = [m for m in returned.out.messages
                    if getattr(m, "record", {}).get("_hs_action") == "ADDED_TO_LIST"]
    assert [m.version for m in journal_rows] == [version(returned)]
    assert returned.out.activations() == [(STREAM, version(returned))]

    conn = sqlite3.connect(":memory:")
    target = SqliteTarget(conn, out=io.StringIO(), err=io.StringIO(), now=returned.clock.now)
    target.run(first.out.lines() + returned.out.lines())
    rows = memberships_table(conn)
    assert rows[("1", "11")]["_sdc_deleted_at"] is None
    assert rows[("1", "99")]["_sdc_deleted_at"] is None
    assert rows[("1", "50")]["_sdc_deleted_at"] is not None


def test_a_membership_removed_and_added_again_during_a_gap_is_restored():
    first = first_run({"1": [member("11"), member("50", JOINED)]})
    removed_at = first.clock.now() + datetime.timedelta(hours=1)
    removed = again(first, seconds_later=2 * 3600, pages=[page((off("o2"), "f2"))],
                    files={"f2": [list_event("REMOVED_FROM_LIST", 1, 50, iso(removed_at))]})
    # Added again during the gap; membershipTimestamp is older than the removal, and is not used.
    returned = again(removed, seconds_later=5 * 86400,
                     crm=lists_crm({"1": [member("11"), member("50", JOINED)]}),
                     pages=[OffsetExpiredError("gone"), page((off("o3"), "f3"))], files={"f3": []})
    restored = [r for r in baseline_records(returned) if r["object_id"] == "50"]
    assert parse_instant(restored[0]["_hs_occurred_at"]) > removed_at

    conn = sqlite3.connect(":memory:")
    target = SqliteTarget(conn, out=io.StringIO(), err=io.StringIO(), now=returned.clock.now)
    target.run(first.out.lines() + removed.out.lines())
    assert memberships_table(conn)[("1", "50")]["_sdc_deleted_at"] == iso(removed_at)
    target.run(returned.out.lines())
    rows = memberships_table(conn)
    assert rows[("1", "50")]["_sdc_deleted_at"] is None
    assert rows[("1", "11")]["_sdc_deleted_at"] is None


def test_a_search_that_misses_lists_is_not_activated():
    crm = FakeCrm(posts={SEARCH: lambda body: {"lists": [{"listId": "1", "objectTypeId": "0-1"}], "hasMore": True,
                                              "offset": rest_streams.LIST_SEARCH_MAX_OFFSET, "total": 5}},
                  gets={members_path("1"): {"results": [member("11")]}})
    run = Run(STREAM, crm=crm, pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert [r["object_id"] for r in baseline_records(run)] == ["11"]
    assert run.out.activations() == []
    assert entry(run)["complete"] is True
    assert run.out.summary.notes["baseline_list_search_incomplete"] == 1
    assert run.out.summary.notes["baselines_not_activated"] == 1


def test_a_list_that_fails_is_skipped_and_the_version_is_not_activated():
    crm = lists_crm({"1": [member("11")], "2": [member("21")], "3": [member("31")]})
    crm.gets[members_path("2")] = CrmError("HTTP 400 bad request", 400)
    # A failed read is tried again on the next turn, after the next journal batch.
    pages = [page((off("o{}".format(i)), "f")) for i in range(4)]
    run = Run(STREAM, crm=crm, pages=pages, files={"f": []}, journal_entries_per_batch=1)()
    assert [r["list_id"] for r in baseline_records(run)] == ["1", "3"]
    assert len([call for call in crm.calls if call[1] == members_path("2")]) == baseline.CRM_FAILURES_UNAVAILABLE
    assert run.out.activations() == []
    assert run.out.summary.notes["baseline_lists_failed"] == 1
    assert entry(run)["complete"] is True


@pytest.mark.parametrize("status", [429, 503])
def test_a_list_rate_limited_or_failing_on_the_server_is_read_again_not_skipped(status):
    crm = lists_crm({"1": [member("11")], "2": [member("21")]})
    answer = crm.gets[members_path("2")]
    failures = []

    def flaky(params):
        if len(failures) < baseline.CRM_FAILURES_UNAVAILABLE + 1:
            failures.append(params)
            raise CrmError("HTTP {} after retries".format(status), status)
        return answer(params)

    crm.gets[members_path("2")] = flaky
    pages = [page((off("o{}".format(i)), "f")) for i in range(6)]
    run = Run(STREAM, crm=crm, pages=pages, files={"f": []}, journal_entries_per_batch=1)()
    assert [r["list_id"] for r in baseline_records(run)] == ["1", "2"]
    assert run.out.activations() == [(STREAM, version(run))]
    assert len(failures) == baseline.CRM_FAILURES_UNAVAILABLE + 1
    assert "baseline_lists_failed" not in run.out.summary.notes and run.error is None


def test_a_list_deleted_since_the_search_is_skipped():
    crm = lists_crm({"1": [member("11")], "2": [member("21")]})
    crm.gets[members_path("1")] = CrmAccessError("HTTP 404", 404)
    run = Run(STREAM, crm=crm, pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert [r["list_id"] for r in baseline_records(run)] == ["2"]
    assert run.out.activations() == []


def test_a_refused_read_marks_the_baseline_unavailable_and_the_journal_is_still_read():
    crm = FakeCrm(posts={SEARCH: CrmAccessError("HTTP 403 missing crm.lists.read", 403)})
    files = {"f1": [list_event("ADDED_TO_LIST", 1, 77, "2026-12-03T11:00:00Z")]}
    run = Run(STREAM, crm=crm, pages=[page((off("o1"), "f1"))], files=files, unavailable_ok=True)()
    assert entry(run)["status"] == tap_state.BASELINE_UNAVAILABLE
    # Its journal changes were read, so the run warns rather than fails.
    assert STREAM in run.out.summary.unavailable and run.error is None
    assert [r["_hs_action"] for r in run.out.records(STREAM)] == ["ADDED_TO_LIST"]
    assert run.journal()["offset"] == off("o1")

    waiting = again(run, seconds_later=60, crm=FakeCrm(), unavailable_ok=True)
    assert waiting.crm.calls == []
    retried = again(waiting, seconds_later=int(baseline.UNAVAILABLE_RETRY_FIRST.total_seconds()),
                    crm=lists_crm({"1": [member("11")]}))
    assert [r["object_id"] for r in baseline_records(retried)] == ["11"]
    assert retried.out.activations() == [(STREAM, version(run))]


def test_a_refused_memberships_read_marks_the_baseline_unavailable():
    crm = lists_crm({"1": [member("11")]})
    crm.gets[members_path("1")] = CrmAccessError("HTTP 403", 403)
    run = Run(STREAM, crm=crm, pages=[page((off("o1"), "f1"))], files={"f1": []}, unavailable_ok=True)()
    assert entry(run)["status"] == tap_state.BASELINE_UNAVAILABLE
    assert run.out.activations() == []


def test_memberships_of_a_contact_deleted_for_gdpr_are_not_emitted():
    crm = lists_crm({"1": [member("11"), member("12")]})
    run = Run(STREAM, crm=crm, pages=[page((off("o1"), "f1"))], files={"f1": []})
    tap_state.start(run.state, 123)
    tap_state.note_gdpr_deleted(run.state, ["12"], iso(NOW))
    run()
    assert [r["object_id"] for r in baseline_records(run)] == ["11"]
