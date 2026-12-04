"""
Snapshot events are read by who requested them: the tap's own bulk and per-object
snapshots as before, any other as partial. Also the GDPR suppression of association
and list membership rows, and late bulk events after an association re-read closed.
"""
import datetime
import json
import logging

import pytest

from tap_hubspot_v2 import baseline, discovery, events
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.events import Routing, records_for_batch
from tap_hubspot_v2.streams import selected_streams
from tap_hubspot_v2.sync import Settings

from tests.fakes import (PORTAL_ID, FakeJournalClient, association_event, catalog, crm_event, gdpr_event, iso,
                         list_event, off, page, select, snapshot_event, status_id, utc)
from tests.test_end_to_end import fixture_first_run  # pylint: disable=unused-import
from tests.test_gap import NOW, NOW_MS, contact_links, recover_from_10_day_gap, rerun, v4_inputs
from tests.test_sync import Run, steady_contacts

T1 = "2026-12-01T10:00:00.000Z"
T2 = "2026-12-01T10:00:01.000Z"
MODIFIED = "2026-12-01T09:30:00.000Z"
FOREIGN = status_id("another-integration")
OBJECT = status_id("object")
BULK = status_id("bulk")
FLOOR = events.parse_instant("2026-12-01T09:00:00.000Z")


def routing(*names):
    return Routing.from_specs(PORTAL_ID, selected_streams(catalog(*(names or ("contacts",)))))


def batch(event_list, *names, bulk=None, objects=None, gdpr_deleted=frozenset()):
    return records_for_batch(event_list, routing(*names), bulk or {}, gdpr_deleted,
                             object_snapshots=objects or {OBJECT: T1})


def only(result, stream_id="contacts"):
    records = [record for stream, record in result.records if stream == stream_id]
    assert len(records) == 1, records
    return records[0]


# Snapshots another integration requested

def test_a_snapshot_of_a_status_id_the_tap_never_requested_is_partial_and_clears_nothing():
    result = batch([snapshot_event(1, T2, {"firstname": "Bo", "lastname": "", "lastmodifieddate": MODIFIED},
                                   snapshot_status_id=FOREIGN)])
    assert only(result) == {"id": "1", "firstname": "Bo", "lastmodifieddate": "2026-12-01T09:30:00.000000Z",
                            "_hs_occurred_at": "2026-12-01T09:30:00.000000Z", "_hs_action": "SNAPSHOT",
                            "_hs_full_record": False, "_hs_cleared_properties": None, "_sdc_deleted_at": None}
    assert result.counts[events.FOREIGN_SNAPSHOTS] == 1
    assert result.bulk_status_ids == [] and result.bulk_snapshot_ids == []


def test_a_foreign_snapshot_without_last_modified_emits_no_record_since_nothing_dates_its_values():
    result = batch([snapshot_event(1, T2, {"firstname": "Bo"}, snapshot_status_id=FOREIGN)])
    assert result.records == []
    assert result.counts[events.FOREIGN_SNAPSHOTS] == 1
    assert result.counts[events.FOREIGN_SNAPSHOTS_WITHOUT_MODIFIED] == 1


def test_a_snapshot_without_a_status_id_is_foreign():
    event = snapshot_event(1, T1, {"firstname": "Bo", "lastmodifieddate": MODIFIED})
    del event["snapshotStatusId"]
    result = batch([event])
    assert only(result)["_hs_full_record"] is False
    assert result.counts[events.FOREIGN_SNAPSHOTS] == 1


def test_a_foreign_snapshot_without_properties_emits_nothing_and_asks_for_nothing():
    result = batch([snapshot_event(1, T1, {}, snapshot_status_id=FOREIGN)])
    assert result.records == [] and result.snapshot_requests == []
    assert result.counts[events.FOREIGN_SNAPSHOTS] == 1


def test_a_foreign_snapshot_still_reports_the_merges_its_image_holds():
    result = batch([snapshot_event(7, T1, {"firstname": "Bo", "hs_merged_object_ids": "5;7"},
                                   snapshot_status_id=FOREIGN)])
    rows = {record["id"]: record for _, record in result.records}
    assert set(rows) == {"5"}
    assert rows["5"]["_hs_merged_into"] == "7" and rows["5"]["_hs_occurred_at"] == "2026-12-01T10:00:00.000000Z"


def test_a_per_object_snapshot_the_tap_requested_is_a_full_image():
    record = only(batch([snapshot_event(1, T1, {"firstname": "Bo", "lastname": ""}, snapshot_status_id=OBJECT)]))
    assert record["_hs_full_record"] is True and "_hs_cleared_properties" not in record
    assert "lastname" not in record


def test_a_full_bulk_snapshot_the_tap_requested_is_still_a_full_image_at_its_floor():
    result = batch([snapshot_event(1, T2, {"firstname": "Bo"}, snapshot_status_id=BULK)],
                   bulk={BULK: events.BulkSnapshot("full", FLOOR)})
    record = only(result)
    assert record["_hs_full_record"] is True and record["_hs_occurred_at"] == "2026-12-01T09:00:00.000000Z"
    assert result.bulk_status_ids == [BULK] and result.bulk_snapshot_ids == [("0-1", "1")]
    assert result.counts[events.FOREIGN_SNAPSHOTS] == 0


def stored_row_after(first_run, event):
    """The contacts row 1 the reference target holds after the first run, then a run that reads `event`."""
    first, target = first_run
    later = rerun(first, 3600, pages=[page((off("o2"), "f2"))], files={"f2": [event]})
    return target.load(later).rows()["1"], later


def test_a_foreign_incremental_bulk_event_does_not_empty_a_stored_row(first_run):
    at = NOW + datetime.timedelta(minutes=30)
    event = snapshot_event(1, iso(at), {"lastname": "Lee", "lastmodifieddate": iso(at)}, snapshot_status_id=FOREIGN)
    row, later = stored_row_after(first_run, event)
    assert row["firstname"] == "Ann" and row["lastname"] == "Lee" and row["_sdc_deleted_at"] is None
    assert later.out.summary.events[events.FOREIGN_SNAPSHOTS] == 1


def test_a_full_bulk_event_of_the_tap_still_replaces_the_stored_row(first_run):
    at = NOW + datetime.timedelta(minutes=30)
    row, _ = stored_row_after(first_run, snapshot_event(1, iso(at), {"lastname": "Lee", "lastmodifieddate": iso(at)},
                                                        snapshot_status_id=status_id("first")))
    assert row["firstname"] is None and row["lastname"] == "Lee"


# The tap's own snapshots, remembered apart from their baselines

def test_a_bulk_request_is_remembered_with_its_mode_and_floor(first_run):
    first, _ = first_run
    entry = first.journal()["baselines"]["contacts"]
    assert first.journal()["bulk_snapshot_ids"] == {status_id("first"): {
        "mode": "full", "floor": entry["began_at"], "requested_at": entry["requested_at"]}}


def own_bulk_run(mode, properties):
    """A steady run whose state remembers a bulk snapshot of `mode` that no baseline entry names any more."""
    client, state = steady_contacts()
    tap_state.note_bulk_snapshot(state, BULK, mode, "2026-12-03T09:00:00.000000Z", "2026-12-03T09:10:00.000000Z")
    return Run(state=state, client=client, pages=[page((off("o1"), "f1"))],
               files={"f1": [snapshot_event(1, "2026-12-03T11:00:00.000Z", properties, snapshot_status_id=BULK)]})()


def test_a_reset_baselines_incremental_bulk_snapshot_is_still_read_as_partial():
    record = only_record(own_bulk_run("incremental", {"firstname": "Bo", "lastname": ""}))
    assert record["_hs_full_record"] is False and record["_hs_cleared_properties"] == '["lastname"]'
    assert record["_hs_occurred_at"] == "2026-12-03T09:00:00.000000Z"


def test_a_reset_baselines_full_bulk_snapshot_is_still_a_full_image_at_its_floor():
    run = own_bulk_run("full", {"firstname": "Bo"})
    record = only_record(run)
    assert record["_hs_full_record"] is True and record["_hs_occurred_at"] == "2026-12-03T09:00:00.000000Z"
    assert run.out.summary.events[events.FOREIGN_SNAPSHOTS] == 0
    assert "last_event_at" not in run.journal()["baselines"]["contacts"]


def only_record(run):
    records = run.out.records("contacts")
    assert len(records) == 1, records
    return records[0]


def test_reset_and_restart_keep_the_bulk_snapshots_requested():
    state = {}
    tap_state.start(state, PORTAL_ID)
    tap_state.journal(state)["baselines"]["contacts"] = {
        "status": "bulk_requested", "method": "bulk", "mode": "incremental", "began_at": "2026-12-03T09:00:00.000000Z",
        "snapshot_status_id": BULK}
    tap_state.note_bulk_snapshot(state, BULK, "incremental", "2026-12-03T09:00:00.000000Z", "2026-12-03T09:10:00Z")
    tap_state.restart_baseline(state, "contacts")
    tap_state.reset_baseline(state, "contacts", mode="full")
    loaded = json.loads(json.dumps(state))
    assert baseline.bulk_snapshots(loaded) == {BULK: events.BulkSnapshot("incremental", FLOOR.replace(day=3))}


def test_the_snapshots_requested_expire_after_the_ttl_and_malformed_ones_go():
    state = {}
    tap_state.start(state, PORTAL_ID)
    now = utc(2026, 12, 10, 12)
    tap_state.note_bulk_snapshot(state, "old", "full", None, iso(now - datetime.timedelta(days=7, seconds=1)))
    tap_state.note_bulk_snapshot(state, "recent", "full", None, iso(now - datetime.timedelta(days=6)))
    tap_state.journal(state)["bulk_snapshot_ids"]["broken"] = "x"
    tap_state.note_object_snapshots(state, ["old-object"], iso(now - datetime.timedelta(days=8)))
    tap_state.note_object_snapshots(state, ["recent-object"], iso(now))
    tap_state.journal(state)["object_snapshot_ids"]["unparsable"] = "soon"
    tap_state.expire_requested_snapshots(state, now, events.parse_instant)
    assert list(tap_state.bulk_snapshot_ids(state)) == ["recent"]
    assert list(tap_state.object_snapshot_ids(state)) == ["recent-object"]


def test_past_the_cap_the_oldest_per_object_ids_are_forgotten(monkeypatch):
    monkeypatch.setattr(tap_state, "MAX_OBJECT_SNAPSHOT_IDS", 2)
    state = {}
    tap_state.start(state, PORTAL_ID)
    assert tap_state.note_object_snapshots(state, ["a", "b"], "t1") == 0
    assert tap_state.note_object_snapshots(state, ["c"], "t2") == 1
    assert list(tap_state.object_snapshot_ids(state)) == ["b", "c"]


def requested_id(object_type_id, object_id):
    """The status id FakeJournalClient answers a per-object snapshot request with."""
    return status_id(str((object_type_id, object_id)))


def test_a_per_object_snapshot_requested_after_a_restore_is_read_as_a_full_image():
    client, state = steady_contacts()
    restored = Run(state=state, client=client, pages=[page((off("o1"), "f1"))],
                   files={"f1": [crm_event("RESTORE", 1, T1)]})()
    assert list(restored.journal()["object_snapshot_ids"]) == [requested_id("0-1", "1")]
    own = snapshot_event(1, T2, {"firstname": "Bo"}, snapshot_status_id=requested_id("0-1", "1"))
    run = Run(state=json.loads(json.dumps(restored.state)), client=client, pages=[page((off("o2"), "f2"))], files={
        "f2": [own, dict(own, properties={"firstname": "Bob"}),
               snapshot_event(2, T2, {"firstname": "Cy", "lastmodifieddate": T2}, snapshot_status_id=FOREIGN)]})()
    images = [(record["id"], record["_hs_full_record"]) for record in run.out.records("contacts")
              if record["_hs_action"] == "SNAPSHOT"]
    assert images == [("1", True), ("1", True), ("2", False)]
    assert run.journal()["object_snapshot_ids"] == {}
    redelivered = Run(state=json.loads(json.dumps(run.state)), client=client, pages=[page((off("o3"), "f3"))],
                      files={"f3": [dict(own, properties={"firstname": "Bo", "lastmodifieddate": T2})]})()
    assert [record["_hs_full_record"] for record in redelivered.out.records("contacts")] == [False]


class NoStatusIds(FakeJournalClient):
    def __init__(self, answer):
        super().__init__()
        self.answer = answer

    def request_object_snapshots(self, objects):
        super().request_object_snapshots(objects)
        return self.answer


@pytest.mark.parametrize("answer", [[{}], None, [{"snapshotStatusId": "not-a-uuid"}]])
def test_per_object_requests_answered_without_status_ids_are_noted(answer):
    client = NoStatusIds(answer)
    run = Run(client=client, pages=[page((off("o1"), "f1"))],
              files={"f1": [crm_event("RESTORE", 1, T1), crm_event("RESTORE", 2, T1)]})()
    assert run.out.summary.notes["snapshot_requests_without_status_id"] == 2
    assert run.journal()["object_snapshot_ids"] == {}


# Properties a per-object snapshot leaves out

EMAIL_PROPERTIES = [{"name": "hs_email_subject", "type": "string"}, {"name": "hs_email_html", "type": "string"},
                    {"name": "hs_email_text", "type": "string"},
                    {"name": "hs_email_secret", "type": "string", "dataSensitivity": "sensitive"}]


def email_routing(*select_fields):
    entry = select(discovery.object_stream_entry("emails", "0-49", EMAIL_PROPERTIES), select_fields=select_fields)
    return Routing.from_specs(PORTAL_ID, selected_streams({"streams": [entry]}))


def email_image(properties, routing_=None, bulk=None, status=OBJECT):
    event = snapshot_event(1, T1, properties, object_type_id="0-49", snapshot_status_id=status)
    return records_for_batch([event], routing_ or email_routing(), bulk or {}, object_snapshots={OBJECT: T1})


def test_a_per_object_image_without_the_omitted_email_bodies_leaves_them_as_stored():
    result = email_image({"hs_email_subject": "Hi"})
    record = only(result, "emails")
    assert record["_hs_full_record"] is False
    assert record["hs_email_subject"] == "Hi" and record["_hs_cleared_properties"] is None
    assert result.sensitive_reads == []


def test_a_per_object_image_with_the_email_bodies_is_a_full_image():
    record = only(email_image({"hs_email_subject": "Hi", "hs_email_html": "<p>", "hs_email_text": "p"}), "emails")
    assert record["_hs_full_record"] is True and record["hs_email_html"] == "<p>"


def test_a_per_object_image_with_an_empty_body_clears_it_and_leaves_the_omitted_one():
    record = only(email_image({"hs_email_subject": "", "hs_email_html": ""}), "emails")
    assert record["_hs_cleared_properties"] == '["hs_email_html","hs_email_subject"]'


def test_an_image_left_partial_for_its_bodies_still_queues_its_sensitive_read():
    result = email_image({"hs_email_subject": "Hi"}, email_routing("hs_email_secret"))
    assert result.sensitive_reads == [("0-49", "1", "2026-12-01T10:00:00.000000Z")]


def test_a_bulk_image_is_full_whatever_it_leaves_out():
    record = only(email_image({"hs_email_subject": "Hi"}, bulk={BULK: events.BulkSnapshot("full")}, status=BULK),
                  "emails")
    assert record["_hs_full_record"] is True


# GDPR

def test_association_and_membership_rows_naming_a_deleted_contact_are_suppressed():
    result = batch([association_event("ASSOCIATION_ADDED", "0-1", 5, "0-2", 9, T1),
                    association_event("ASSOCIATION_ADDED", "0-2", 9, "0-1", 5, T1),
                    association_event("ASSOCIATION_ADDED", "0-1", 6, "0-2", 9, T1),
                    list_event("ADDED_TO_LIST", 3, 5, T1),
                    list_event("ADDED_TO_LIST", 3, 5, T1, object_type_id="0-2"),
                    list_event("ADDED_TO_LIST", 3, 6, T1)],
                   "contacts", "companies", "associations", "list_memberships", gdpr_deleted={"5"})
    assert [(stream, record.get("from_object_id"), record.get("object_type_id"), record.get("object_id"))
            for stream, record in result.records] == [
        ("associations", "6", None, None), ("list_memberships", None, "0-2", "5"),
        ("list_memberships", None, "0-1", "6")]
    assert result.counts[events.SUPPRESSED_BY_GDPR] == 3


def test_rows_naming_a_contact_deleted_later_in_the_same_batch_are_suppressed():
    result = batch([association_event("ASSOCIATION_ADDED", "0-2", 9, "0-1", 5, T1),
                    list_event("ADDED_TO_LIST", 3, 5, T1), gdpr_event(5, T2)],
                   "contacts", "companies", "associations", "list_memberships")
    assert [(stream, record["_hs_action"]) for stream, record in result.records] == [("contacts", "GDPR_DELETE")]
    assert result.counts[events.SUPPRESSED_BY_GDPR] == 2


# Late bulk events and the bulk delay

def test_a_late_bulk_event_after_the_association_activation_is_reread_under_the_current_version():
    links = {"1": ["3"]}
    first = recover_from_10_day_gap(contact_links(links))
    assert first.out.activations() == [("associations", NOW_MS)] and "association_reread" not in first.journal()
    links["5"] = ["3"]
    late = rerun(first, 3600, pages=[page((off("o2"), "f2"))], files={"f2": [
        snapshot_event(5, iso(NOW), {"firstname": "Late"}, snapshot_status_id=status_id("inc"))]})
    assert v4_inputs(late.crm)[-1] == ["5"]
    rows = [record for record in late.out.records("associations") if record["from_object_id"] == "5"]
    assert [record["to_object_id"] for record in rows] == ["3"]
    assert set(late.out.versions("associations")) == {NOW_MS}
    assert late.out.activations() == [] and "association_reread" not in late.journal()


def test_a_foreign_bulk_event_after_the_activation_is_not_reread():
    first = recover_from_10_day_gap(contact_links({"1": ["3"]}))
    calls = len(v4_inputs(first.crm))
    late = rerun(first, 3600, pages=[page((off("o2"), "f2"))], files={"f2": [
        snapshot_event(5, iso(NOW), {"firstname": "Late"}, snapshot_status_id=FOREIGN)]})
    assert len(v4_inputs(late.crm)) == calls


def test_a_bulk_delay_below_the_floor_is_raised_with_a_warning(caplog):
    with caplog.at_level(logging.WARNING):
        assert Settings.from_config({"bulk_snapshot_delay_seconds": "0"}).bulk_snapshot_delay_seconds == 900
    assert "bulk_snapshot_delay_seconds" in caplog.text
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        assert Settings.from_config({"bulk_snapshot_delay_seconds": 899}).bulk_snapshot_delay_seconds == 900
    assert "bulk_snapshot_delay_seconds" in caplog.text
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        assert Settings.from_config({"bulk_snapshot_delay_seconds": 900}).bulk_snapshot_delay_seconds == 900
        assert Settings.from_config({}).bulk_snapshot_delay_seconds == 1800
    assert "bulk_snapshot_delay_seconds" not in caplog.text
