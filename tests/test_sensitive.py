"""Selected sensitive columns: queued by events and full images, read through CRM v3, refused gracefully."""
import json
import logging

import pytest

from tap_hubspot_v2 import events, sensitive
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.crm_client import CrmAccessError, CrmError

from tests.fakes import FakeClock, FakeCrm, crm_event, iso, off, page, snapshot_event, status_id
from tests.test_end_to_end import Target
from tests.test_sync import CONTACTS_BATCH_READ, Run, steady_contacts

T0 = "2026-12-03T10:59:00.000Z"
T1 = "2026-12-03T11:00:00.000Z"
T2 = "2026-12-03T11:00:01.000Z"
T3 = "2026-12-03T11:00:02.000Z"
SENSITIVE = ("salary", "ssn")
SECONDS_PER_READ = 7


def stamp(occurred_at):
    return events.to_iso(events.parse_instant(occurred_at))


def changed(object_id, names, changes=None, occurred_at=T1):
    return dict(crm_event("UPDATE", object_id, occurred_at, changes=changes), sensitivePropertiesChanged=names)


class SensitiveCrm(FakeCrm):
    """Answers the sensitive batch read, which takes SECONDS_PER_READ."""

    def __init__(self, clock, values=None, error=None, log=None):
        self.clock = clock
        self.values = values or {}
        self.error = error
        self.log = log
        self.started = []
        super().__init__(posts={CONTACTS_BATCH_READ: self.batch_read})

    def batch_read(self, body):
        self.started.append(self.clock.now())
        if self.log is not None:
            self.log.append(("sensitive_read", len(body["inputs"])))
        self.clock.advance(SECONDS_PER_READ)
        if self.error:
            raise self.error
        return {"results": [{"id": item["id"], "properties": dict(
            self.values.get(item["id"], {"ssn": "s" + item["id"], "salary": "100"}),
            hs_object_id=item["id"], lastmodifieddate="2026-12-01T09:00:00.000Z")} for item in body["inputs"]]}

    def sensitive_reads(self):
        return [call[2] for call in self.calls if call[0] == "POST" and set(call[2]["properties"]) <= set(SENSITIVE)]


def sensitive_run(files, crm=None, clock=None, state=None, client=None, select_fields=SENSITIVE, **kwargs):
    clock = clock or FakeClock()
    if client is None:
        client, steady = steady_contacts()
        state = steady if state is None else state
    pages = [page((off("o{}".format(index)), name)) for index, name in enumerate(sorted(files), 1)]
    return Run(state=state, client=client, crm=crm or SensitiveCrm(clock), clock=clock, pages=pages, files=files,
               select_fields=select_fields, **kwargs)


def test_a_selected_sensitive_change_is_read_and_stamped_with_the_queuing_event():
    clock = FakeClock()
    crm = SensitiveCrm(clock, values={"2": {"ssn": None, "salary": "2500"}})
    run = sensitive_run({"f1": [changed(1, ["ssn"]), changed(2, ["salary"], changes={"firstname": "b"},
                                                             occurred_at=T2)]}, crm=crm, clock=clock)()
    assert crm.sensitive_reads() == [{"properties": ["salary", "ssn"], "inputs": [{"id": "1"}, {"id": "2"}]}]
    records = run.out.records("contacts")
    assert records[0]["firstname"] == "b" and "ssn" not in records[0]
    assert records[1:] == [
        {"id": "1", "ssn": "s1", "salary": 100, "_hs_occurred_at": stamp(T1), "_hs_action": "SNAPSHOT",
         "_hs_full_record": False, "_hs_cleared_properties": None, "_sdc_deleted_at": None},
        {"id": "2", "salary": 2500, "_hs_occurred_at": stamp(T2), "_hs_action": "SNAPSHOT",
         "_hs_full_record": False, "_hs_cleared_properties": '["ssn"]', "_sdc_deleted_at": None}]
    assert all(stamp(T2) < iso(moment) for moment in crm.started)
    assert run.out.summary.events["sensitive_only_updates"] == 1
    assert run.journal().get("sensitive_reads") in (None, {})


def test_a_change_the_journal_delivers_after_the_read_still_wins_in_the_target():
    clock = FakeClock()
    crm = SensitiveCrm(clock)
    # S (T1) queues the read, which runs before E (T3, made before the read) is read in the next batch.
    run = sensitive_run({"f1": [crm_event("CREATE", 1, T0, changes={"firstname": "old"}), changed(1, ["ssn"])],
                         "f2": [crm_event("UPDATE", 1, T3, changes={"firstname": "new"})]},
                        crm=crm, clock=clock, journal_entries_per_batch=1)()
    assert iso(crm.started[0]) > stamp(T3)
    assert [record.get("firstname", record.get("ssn")) for record in run.out.records("contacts")] == [
        "old", "s1", "new"]
    row = Target().load(run).rows()["1"]
    assert (row["firstname"], row["ssn"]) == ("new", "s1")


def test_records_emitted_before_the_read_raise_the_stamp_across_batches_and_a_state_round_trip():
    clock = FakeClock()
    first = sensitive_run({"f1": [changed(1, ["ssn"]), crm_event("UPDATE", 1, T2, changes={"firstname": "a"})]},
                          crm=SensitiveCrm(clock, error=CrmError("POST failed: HTTP 503", 503)), clock=clock)()
    assert first.journal()["sensitive_reads"] == {"0-1": {"1": stamp(T2)}}
    saved = json.loads(json.dumps(first.state))
    first.client.pages.append(page((off("o2"), "f2")))
    first.client.files["f2"] = [crm_event("DELETE", 1, T3)]
    crm = SensitiveCrm(clock)
    second = Run(state=saved, client=first.client, crm=crm, clock=clock, select_fields=SENSITIVE)()
    assert [record["_hs_occurred_at"] for record in second.out.records("contacts") if "ssn" in record] == [
        stamp(T3)]


class ChangingValues(SensitiveCrm):
    """Answers each sensitive read with the next of `answers`, an ssn per read."""

    def __init__(self, clock, answers):
        super().__init__(clock)
        self.answers = list(answers)

    def batch_read(self, body):
        if not set(body["properties"]) - set(SENSITIVE):
            self.values = {item["id"]: {"ssn": self.answers.pop(0), "salary": "100"} for item in body["inputs"]}
        return super().batch_read(body)


def test_a_late_sensitive_event_is_stamped_with_a_newer_record_emitted_in_an_earlier_batch():
    clock = FakeClock()
    crm = ChangingValues(clock, ["old", "new"])
    # The UPDATE at T3 is emitted a batch before the sensitive change made at T1 is delivered.
    run = sensitive_run({"f1": [changed(1, ["ssn"], occurred_at=T0)],
                         "f2": [crm_event("UPDATE", 1, T3, changes={"firstname": "b"})],
                         "f3": [changed(1, ["ssn"], occurred_at=T1)]},
                        crm=crm, clock=clock, journal_entries_per_batch=1)()
    assert [(record.get("ssn"), record["_hs_occurred_at"]) for record in run.out.records("contacts")] == [
        ("old", stamp(T0)), (None, stamp(T3)), ("new", stamp(T3))]
    row = Target().load(run).rows()["1"]
    assert (row["firstname"], row["ssn"]) == ("b", "new")


def test_the_emitted_stamps_kept_are_bounded(monkeypatch):
    monkeypatch.setattr(sensitive, "EMITTED_KEPT", 2)
    clock = FakeClock()
    crm = SensitiveCrm(clock)
    run = sensitive_run({"f1": [crm_event("UPDATE", i, T3, changes={"firstname": "b"}) for i in (1, 2, 3)],
                         "f2": [changed(1, ["ssn"], occurred_at=T1), changed(3, ["ssn"], occurred_at=T1)]},
                        crm=crm, clock=clock, journal_entries_per_batch=1)()
    # Record 1 is the least recently emitted, so its stamp was forgotten.
    assert [(record["id"], record["_hs_occurred_at"]) for record in run.out.records("contacts") if "ssn" in record] \
        == [("1", stamp(T1)), ("3", stamp(T3))]


def test_an_unselected_sensitive_change_reads_nothing():
    crm = SensitiveCrm(FakeClock())
    run = sensitive_run({"f1": [changed(1, ["ssn"]), changed(2, ["ssn"], changes={"firstname": "b"})]}, crm=crm,
                        select_fields=())()
    assert crm.sensitive_reads() == []
    assert [record["id"] for record in run.out.records("contacts")] == ["2"]
    assert "ssn" not in run.out.records("contacts")[0]


def test_reads_take_up_to_100_ids_each_and_the_journal_is_read_between_turns():
    clock = FakeClock()
    client, state = steady_contacts()
    crm = SensitiveCrm(clock, log=client.log)
    files = {"f1": [changed(i, ["ssn"]) for i in range(1, 1102)], "f2": [changed(5000, ["ssn"])]}
    sensitive_run(files, crm=crm, clock=clock, client=client, state=state)()
    order = [entry[:2] if entry[0] == "sensitive_read" else entry[0] for entry in client.log
             if entry[0] in ("entries_after", "sensitive_read")]
    assert order[:13] == (["entries_after"] + [("sensitive_read", 100)] * sensitive.READS_PER_TURN
                          + ["entries_after", ("sensitive_read", 100)])
    read = [item["id"] for body in crm.sensitive_reads() for item in body["inputs"]]
    assert sorted(read, key=int) == [str(i) for i in range(1, 1102)] + ["5000"]


def test_a_queue_longer_than_the_bound_is_read_down_before_the_journal_moves_on(monkeypatch):
    monkeypatch.setattr(sensitive, "READS_PER_TURN", 1)
    monkeypatch.setattr(sensitive, "MAX_PENDING", 150)
    clock = FakeClock()
    client, state = steady_contacts()
    crm = SensitiveCrm(clock, log=client.log)
    run = sensitive_run({"f1": [changed(i, ["ssn"]) for i in range(1, 451)], "f2": []}, crm=crm, clock=clock,
                        client=client, state=state)()
    order = [entry[0] for entry in client.log if entry[0] in ("entries_after", "sensitive_read")]
    # Three reads bring the queue under the bound, then a turn of one, then the journal.
    assert order[:6] == ["entries_after"] + ["sensitive_read"] * 4 + ["entries_after"]
    queued = [len(s["bookmarks"]["_journal"].get("sensitive_reads", {}).get("0-1", {})) for s in run.out.states()]
    assert max(queued) <= 150


def test_state_is_written_once_per_turn_of_reads_not_per_read():
    clock = FakeClock()
    crm = SensitiveCrm(clock)
    run = sensitive_run({"f1": [changed(i, ["ssn"]) for i in range(1, 1001)]}, crm=crm, clock=clock)()
    assert len(crm.sensitive_reads()) == sensitive.READS_PER_TURN
    after_batch = [s for s in run.out.states() if s["bookmarks"]["_journal"].get("offset") == off("o1")]
    assert [len(s["bookmarks"]["_journal"].get("sensitive_reads", {}).get("0-1", {})) for s in after_batch][:2] == [
        1000, 0]


def test_a_full_image_queues_a_read_since_it_leaves_the_sensitive_columns_out():
    clock = FakeClock()
    crm = SensitiveCrm(clock)
    client, state = steady_contacts()
    tap_state.note_object_snapshots(state, [status_id("s")], iso(clock.now()))
    run = sensitive_run({"f1": [snapshot_event(1, T1, {"email": "a"}), crm_event("DELETE", 2, T1)]}, crm=crm,
                        clock=clock, client=client, state=state)()
    assert [body["inputs"] for body in crm.sensitive_reads()] == [[{"id": "1"}]]
    full, _, partial = run.out.records("contacts")
    assert full["_hs_full_record"] is True and "ssn" not in full
    assert partial["ssn"] == "s1" and partial["_hs_occurred_at"] == full["_hs_occurred_at"]


def test_a_refused_read_warns_once_marks_the_columns_and_does_not_fail_the_run(caplog):
    clock = FakeClock()
    crm = SensitiveCrm(clock, error=CrmAccessError(
        "POST /crm/v3/objects/0-1/batch/read failed: HTTP 403 SENSITIVE_DATA_PERMISSION_DENIED "
        "Bearer abc.def", 403))
    with caplog.at_level(logging.WARNING):
        run = sensitive_run({"f1": [changed(1, ["ssn"])], "f2": [changed(2, ["ssn"], changes={"firstname": "b"})]},
                            crm=crm, clock=clock, journal_entries_per_batch=1)()
    assert len(crm.sensitive_reads()) == 1
    warnings = [r.getMessage() for r in caplog.records if "sensitive columns of contacts" in r.getMessage()]
    assert len(warnings) == 1 and "abc.def" not in warnings[0]
    summary = run.out.summary.as_dict()
    assert summary["notes"]["sensitive_properties_refused"] == 1
    assert summary["unavailable_columns"]["contacts"]["columns"] == ["salary", "ssn"]
    assert "abc.def" not in summary["unavailable_columns"]["contacts"]["reason"]
    assert summary["unavailable_streams"] == {} and run.error is None
    assert [record["firstname"] for record in run.out.records("contacts")] == ["b"]
    assert run.journal().get("sensitive_reads") in (None, {})
    assert summary["notes"]["sensitive_reads_skipped"] == 2


def test_a_failed_read_stays_queued_for_the_next_turn():
    clock = FakeClock()
    crm = SensitiveCrm(clock, error=CrmError("POST failed: HTTP 503", 503))
    run = sensitive_run({"f1": [changed(1, ["ssn"])]}, crm=crm, clock=clock)()
    assert run.journal()["sensitive_reads"] == {"0-1": {"1": stamp(T1)}}
    assert run.out.summary.notes["sensitive_read_failures"] >= 1


def test_pending_reads_survive_a_crash_and_are_read_by_the_next_run():
    clock = FakeClock()

    class Crash(Exception):
        pass

    crashing = SensitiveCrm(clock, error=Crash("killed"))
    first = sensitive_run({"f1": [changed(1, ["ssn"]), changed(2, ["ssn"])]}, crm=crashing, clock=clock)
    with pytest.raises(Crash):
        first()
    saved = json.loads(json.dumps(first.out.states()[-1]))
    assert saved["bookmarks"]["_journal"]["sensitive_reads"] == {"0-1": {"1": stamp(T1), "2": stamp(T1)}}
    assert saved["bookmarks"]["_journal"]["offset"] == off("o1")

    crm = SensitiveCrm(clock)
    second = Run(state=saved, client=first.client, crm=crm, clock=clock, select_fields=SENSITIVE)()
    assert [body["inputs"] for body in crm.sensitive_reads()] == [[{"id": "1"}, {"id": "2"}]]
    assert [(record["ssn"], record["_hs_occurred_at"]) for record in second.out.records("contacts")] == [
        ("s1", stamp(T1)), ("s2", stamp(T1))]
    assert second.journal().get("sensitive_reads") in (None, {})


def test_queued_reads_of_a_type_without_selected_sensitive_columns_are_dropped():
    client, state = steady_contacts()
    state["bookmarks"]["_journal"]["sensitive_reads"] = {"0-1": {"1": T1}, "0-2": {"2": T1}}
    crm = SensitiveCrm(FakeClock())
    run = sensitive_run({"f1": []}, crm=crm, client=client, state=state, select_fields=())()
    assert crm.sensitive_reads() == []
    assert "sensitive_reads" not in run.journal()


def test_malformed_queued_entries_are_dropped():
    client, state = steady_contacts()
    state["bookmarks"]["_journal"]["sensitive_reads"] = {
        "0-1": {"1": "not a time", "x": T1, "2": T1, "3": 5}, "0-2": ["4"]}
    crm = SensitiveCrm(FakeClock())
    run = sensitive_run({"f1": []}, crm=crm, client=client, state=state)()
    assert [body["inputs"] for body in crm.sensitive_reads()] == [[{"id": "2"}]]
    assert run.out.records("contacts")[0]["_hs_occurred_at"] == stamp(T1)
