"""Journal events to records, per docs/CONTRACT.md."""
import pytest

from tap_hubspot_v2 import events, streams
from tap_hubspot_v2.events import Routing, records_for_batch
from tap_hubspot_v2.streams import selected_streams

from tests.fakes import (PORTAL_ID, association_event, catalog, crm_event, gdpr_event, list_event,
                         snapshot_event, status_id)

T1 = "2026-12-01T10:00:00.000Z"
T2 = "2026-12-01T10:00:01.000Z"
T3 = "2026-12-01T10:00:02.000Z"


def routing(*names, **kwargs):
    return Routing.from_specs(PORTAL_ID, selected_streams(catalog(*names, **kwargs)))


# The per-object snapshot the tap requested, whose status id fakes.snapshot_event gives by default.
REQUESTED = {status_id("s"): T1}


def run(batch, *names, **kwargs):
    return records_for_batch(batch, routing(*(names or ("contacts", "companies")), **kwargs),
                             object_snapshots=REQUESTED)


def only(result, stream_id="contacts"):
    records = [record for stream, record in result.records if stream == stream_id]
    assert len(records) == 1, records
    return records[0]


def stamp(occurred_at):
    return events.to_iso(events.parse_instant(occurred_at))


def sensitive_update(object_id, occurred_at, names, changes=None, action="UPDATE"):
    return dict(crm_event(action, object_id, occurred_at, changes=changes), sensitivePropertiesChanged=names)


class TestSensitivePropertyChanges:
    def test_a_selected_sensitive_change_queues_a_read_and_the_other_changes_are_emitted(self):
        result = run([sensitive_update(1, T1, ["ssn"], changes={"email": "a"})], "contacts",
                     select_fields=("ssn",))
        assert result.sensitive_reads == [("0-1", "1", stamp(T1))]
        assert only(result)["email"] == "a" and "ssn" not in only(result)

    def test_a_sensitive_only_update_emits_no_record_but_queues_the_read_at_the_latest_event(self):
        result = run([sensitive_update(1, T2, ["ssn", "salary"]), sensitive_update(1, T1, ["ssn"])], "contacts",
                     select_fields=("ssn", "salary"))
        assert result.records == []
        assert result.sensitive_reads == [("0-1", "1", stamp(T2))]
        assert result.counts[events.SENSITIVE_ONLY_UPDATES] == 2
        assert result.counts["routed:crmObject"] == 2

    def test_an_unselected_sensitive_change_is_ignored(self):
        result = run([sensitive_update(1, T1, ["ssn"]), sensitive_update(2, T1, ["not_a_column"]),
                      sensitive_update(3, T1, "ssn", changes={"email": "a"})], "contacts")
        assert result.sensitive_reads == []
        assert [record["id"] for _, record in result.records] == ["3"]
        assert result.counts[events.SENSITIVE_ONLY_UPDATES] == 2

    def test_a_create_naming_sensitive_properties_is_still_emitted(self):
        result = run([sensitive_update(1, T1, ["ssn"], action="CREATE")], "contacts", select_fields=("ssn",))
        assert only(result)["_hs_action"] == "CREATE"
        assert result.sensitive_reads == [("0-1", "1", stamp(T1))]

    def test_a_gdpr_deleted_contact_is_not_read(self):
        result = run([sensitive_update(1, T1, ["ssn"]), gdpr_event(1, T2)], "contacts", select_fields=("ssn",))
        assert result.sensitive_reads == []

    def test_a_sensitive_value_in_a_snapshot_is_dropped_since_only_the_crm_read_supplies_it(self):
        result = run([snapshot_event(1, T1, {"email": "a", "ssn": "123"})], "contacts", select_fields=("ssn",))
        assert "ssn" not in only(result)


class TestValues:
    def test_datetime_epoch_millis_becomes_iso_utc(self):
        assert events.convert("1733050800000", streams.VALUE_DATETIME) == "2024-12-01T11:00:00.000000Z"

    def test_negative_epoch_millis_is_before_1970(self):
        assert events.convert("-86400000", streams.VALUE_DATETIME) == "1969-12-31T00:00:00.000000Z"

    def test_iso_date_and_datetime_are_normalized(self):
        assert events.convert("2026-01-05", streams.VALUE_DATETIME) == "2026-01-05T00:00:00.000000Z"
        assert events.convert("2026-01-05T10:00:00+02:00", streams.VALUE_DATETIME) == "2026-01-05T08:00:00.000000Z"

    def test_numbers(self):
        assert events.convert("42", streams.VALUE_NUMBER) == 42
        assert events.convert("-3.5", streams.VALUE_NUMBER) == -3.5
        assert events.convert("12345678901234567890", streams.VALUE_NUMBER) == 12345678901234567890

    @pytest.mark.parametrize("raw,kind", [("N/A", streams.VALUE_NUMBER), ("nan", streams.VALUE_NUMBER),
                                          ("inf", streams.VALUE_NUMBER), ("yes", streams.VALUE_BOOLEAN),
                                          ("not a date", streams.VALUE_DATETIME)])
    def test_a_value_that_wont_convert_stays_the_raw_string(self, raw, kind):
        assert events.convert(raw, kind) == raw

    def test_booleans(self):
        assert events.convert("true", streams.VALUE_BOOLEAN) is True
        assert events.convert("FALSE", streams.VALUE_BOOLEAN) is False

    def test_strings_stay_strings(self):
        assert events.convert("0042", streams.VALUE_STRING) == "0042"


class TestCrmObjectEvents:
    def test_create_is_a_typed_partial_record(self):
        result = run([crm_event("CREATE", 1, T1, changes={
            "email": "a@example.com", "lastmodifieddate": "1733050800000", "num_employees": "12",
            "is_vip": "true", "birthday": "1733011200000"})])
        assert only(result) == {
            "id": "1", "email": "a@example.com", "lastmodifieddate": "2024-12-01T11:00:00.000000Z",
            "num_employees": 12, "is_vip": True, "birthday": "2024-12-01T00:00:00.000000Z",
            "_hs_occurred_at": "2026-12-01T10:00:00.000000Z", "_hs_action": "CREATE", "_hs_full_record": False,
            "_hs_cleared_properties": None, "_sdc_deleted_at": None}

    def test_empty_string_is_a_cleared_property_not_a_column(self):
        record = only(run([crm_event("UPDATE", 1, T1, changes={"email": "", "firstname": "Ann"})]))
        assert "email" not in record
        assert record["firstname"] == "Ann"
        assert record["_hs_cleared_properties"] == '["email"]'

    def test_cleared_properties_are_a_sorted_json_encoded_array(self):
        record = only(run([crm_event("UPDATE", 1, T1, changes={"firstname": "", "email": ""})]))
        assert record["_hs_cleared_properties"] == '["email","firstname"]'

    def test_unknown_sensitive_and_deselected_properties_are_dropped_and_counted(self):
        result = run([crm_event("UPDATE", 1, T1, changes={"email": "a", "ssn": "1", "made_up": "x",
                                                           "lastname": "Lee"})],
                     "contacts", deselect_fields=("lastname",))
        record = only(result)
        assert set(record) & {"ssn", "made_up", "lastname"} == set()
        assert result.counts[events.DROPPED_PROPERTIES] == 3

    def test_delete_is_a_partial_record_with_deleted_at(self):
        record = only(run([crm_event("DELETE", 1, T1, changes={"email": "ignored"})]))
        assert record == {"id": "1", "_hs_occurred_at": "2026-12-01T10:00:00.000000Z", "_hs_action": "DELETE",
                          "_hs_full_record": False, "_hs_cleared_properties": None,
                          "_sdc_deleted_at": "2026-12-01T10:00:00.000000Z"}

    def test_restore_clears_deleted_at_and_asks_for_a_snapshot(self):
        result = run([crm_event("RESTORE", 7, T1)])
        record = only(result)
        assert record["_hs_action"] == "RESTORE"
        assert record["_sdc_deleted_at"] is None
        assert result.snapshot_requests == [("0-1", "7")]

    def test_merge_emits_delete_rows_for_merged_ids_and_asks_for_a_survivor_snapshot(self):
        result = run([crm_event("MERGE", 10, T1, object_type_id="0-2", changes={"name": "Acme"},
                                merged=[11, 12, 10])])
        rows = {record["id"]: record for _, record in result.records}
        assert set(rows) == {"10", "11", "12"}
        assert rows["10"]["name"] == "Acme"
        assert rows["10"]["_sdc_deleted_at"] is None
        assert "_hs_merged_into" not in rows["10"]
        for merged in ("11", "12"):
            assert rows[merged]["_hs_merged_into"] == "10"
            assert rows[merged]["_sdc_deleted_at"] == "2026-12-01T10:00:00.000000Z"
            assert rows[merged]["_hs_action"] == "MERGE"
        assert result.snapshot_requests == [("0-2", "10")]


class TestSnapshots:
    def test_snapshot_is_a_full_record_and_leaves_empty_values_out(self):
        record = only(run([snapshot_event(1, T1, {"email": "a@b.c", "firstname": "", "num_employees": "3"})]))
        assert record == {"id": "1", "email": "a@b.c", "num_employees": 3,
                          "_hs_occurred_at": "2026-12-01T10:00:00.000000Z", "_hs_action": "SNAPSHOT",
                          "_hs_full_record": True, "_sdc_deleted_at": None}

    def test_snapshot_and_partial_for_one_key_are_separate_records(self):
        result = run([crm_event("UPDATE", 1, T2, changes={"firstname": "Bo", "email": ""}),
                      snapshot_event(1, T1, {"email": "a@b.c", "lastname": "Lee"})])
        records = [record for _, record in result.records]
        assert [r["_hs_action"] for r in records] == ["SNAPSHOT", "UPDATE"]
        assert records[0]["_hs_full_record"] is True and records[0]["email"] == "a@b.c"
        assert records[1]["_hs_full_record"] is False and records[1]["_hs_cleared_properties"] == '["email"]'
        assert "lastname" not in records[1]

    def test_two_snapshots_of_one_key_are_both_emitted(self):
        result = run([snapshot_event(1, T2, {"email": "new@b.c"}), snapshot_event(1, T1, {"email": "old@b.c"})])
        assert [(r["email"], r["_hs_occurred_at"]) for _, r in result.records] == [
            ("old@b.c", "2026-12-01T10:00:00.000000Z"), ("new@b.c", "2026-12-01T10:00:01.000000Z")]

    @pytest.mark.parametrize("name", ["lastmodifieddate", "hs_lastmodifieddate"])
    def test_snapshot_is_stamped_with_its_last_modified_time_when_that_is_later(self, name):
        # Live: a merge survivor's snapshot carried the merge's occurredAt, older than the updates it held.
        later = "1796119202000"
        record = only(run([snapshot_event(1, T1, {"email": "a@b.c", name: later})]))
        assert record["_hs_occurred_at"] == "2026-12-01T10:00:02.000000Z"

    def test_snapshot_keeps_occurred_at_when_last_modified_is_earlier_or_unusable(self):
        result = run([snapshot_event(1, T2, {"email": "a@b.c", "lastmodifieddate": "1796119200000"}),
                      snapshot_event(2, T2, {"email": "a@b.c", "lastmodifieddate": "soon"})])
        assert [r["_hs_occurred_at"] for _, r in result.records] == ["2026-12-01T10:00:01.000000Z"] * 2

    def test_duplicate_snapshots_are_dropped(self):
        event = snapshot_event(1, T1, {"email": "a@b.c"})
        result = run([event, dict(event)])
        assert len(result.records) == 1
        assert result.counts["duplicates_dropped"] == 1


def emitted(result, field="firstname"):
    return [(record.get(field), record["_hs_occurred_at"]) for _, record in result.records]


class TestOneRecordPerEvent:
    def test_exact_duplicates_are_dropped_and_counted(self):
        event = crm_event("UPDATE", 1, T1, changes={"firstname": "Ann"})
        result = run([event, dict(event), dict(event)])
        assert len(result.records) == 1
        assert result.counts["read"] == 3
        assert result.counts["routed:crmObject"] == 3
        assert result.counts["duplicates_dropped"] == 2

    def test_same_key_and_time_with_another_payload_is_not_a_duplicate(self):
        result = run([crm_event("UPDATE", 1, T1, changes={"firstname": "A"}),
                      crm_event("UPDATE", 1, T1, changes={"firstname": "B"})])
        assert emitted(result) == [("A", "2026-12-01T10:00:00.000000Z"), ("B", "2026-12-01T10:00:00.000000Z")]
        assert result.counts["duplicates_dropped"] == 0

    def test_stale_retry_keeps_its_own_timestamp(self):
        # A retried old upload lands in the same batch as a newer change. Merged,
        # the old lastname would carry the newer time and overwrite a fresher stored value.
        result = run([crm_event("UPDATE", 1, T3, changes={"firstname": "New"}),
                      crm_event("UPDATE", 1, T1, changes={"firstname": "Old", "lastname": "Stale"})])
        records = [record for _, record in result.records]
        assert len(records) == 2
        assert records[0]["_hs_occurred_at"] == "2026-12-01T10:00:00.000000Z"
        assert records[0]["lastname"] == "Stale" and records[0]["firstname"] == "Old"
        assert records[1]["_hs_occurred_at"] == "2026-12-01T10:00:02.000000Z"
        assert records[1]["firstname"] == "New" and "lastname" not in records[1]

    def test_records_are_in_occurred_at_order_then_batch_order(self):
        result = run([crm_event("UPDATE", 1, T3, changes={"firstname": "c"}),
                      crm_event("UPDATE", 2, T1, changes={"firstname": "a1"}),
                      crm_event("UPDATE", 1, T1, changes={"firstname": "a2"}),
                      crm_event("UPDATE", 1, T2, changes={"firstname": "b"})])
        assert [value for value, _ in emitted(result)] == ["a1", "a2", "b", "c"]

    def test_clear_then_set_are_both_emitted(self):
        result = run([crm_event("UPDATE", 1, T2, changes={"email": "new@x.y"}),
                      crm_event("UPDATE", 1, T1, changes={"email": ""})])
        records = [record for _, record in result.records]
        assert records[0]["_hs_cleared_properties"] == '["email"]' and "email" not in records[0]
        assert records[1]["email"] == "new@x.y" and records[1]["_hs_cleared_properties"] is None

    def test_delete_and_update_are_separate_records(self):
        result = run([crm_event("UPDATE", 1, T2, changes={"firstname": "A"}), crm_event("DELETE", 1, T1)])
        records = [record for _, record in result.records]
        assert [r["_hs_action"] for r in records] == ["DELETE", "UPDATE"]
        assert records[0]["_sdc_deleted_at"] == "2026-12-01T10:00:00.000000Z"
        assert records[1]["_sdc_deleted_at"] is None

    def test_duplicate_merges_emit_their_rows_once(self):
        event = crm_event("MERGE", 10, T1, object_type_id="0-2", merged=[11])
        result = run([event, dict(event)])
        assert sorted(r["id"] for _, r in result.records) == ["10", "11"]
        assert result.counts["duplicates_dropped"] == 2
        assert result.snapshot_requests == [("0-2", "10")]

    def test_keys_are_per_stream(self):
        result = run([crm_event("UPDATE", 1, T1, object_type_id="0-1", changes={"firstname": "A"}),
                      crm_event("UPDATE", 1, T1, object_type_id="0-2", changes={"name": "Co"})])
        assert sorted(stream for stream, _ in result.records) == ["companies", "contacts"]


class TestGdpr:
    def test_gdpr_delete_wipes_the_row(self):
        record = only(run([gdpr_event(5, T1)]))
        assert record == {"id": "5", "_hs_occurred_at": "2026-12-01T10:00:00.000000Z", "_hs_action": "GDPR_DELETE",
                          "_hs_full_record": True, "_sdc_deleted_at": "2026-12-01T10:00:00.000000Z"}

    def test_gdpr_delete_suppresses_the_keys_other_records_in_the_batch(self):
        result = run([crm_event("UPDATE", 5, T1, changes={"email": "a@b.c"}), gdpr_event(5, T2),
                      snapshot_event(5, T3, {"email": "a@b.c"}),
                      crm_event("UPDATE", 6, T3, changes={"firstname": "other contact"})])
        records = {record["id"]: record for _, record in result.records}
        assert set(records) == {"5", "6"}
        assert records["5"]["_hs_action"] == "GDPR_DELETE"
        assert "email" not in records["5"]
        assert records["5"]["_hs_occurred_at"] == "2026-12-01T10:00:01.000000Z"
        assert records["5"]["_sdc_deleted_at"] == "2026-12-01T10:00:01.000000Z"
        assert result.counts["suppressed_by_gdpr"] == 2

    def test_gdpr_without_contacts_selected_is_unrouted(self):
        result = run([gdpr_event(5, T1)], "companies")
        assert result.records == []
        assert result.counts["unrouted:gdprPrivacyDeletion"] == 1


class TestAssociations:
    def test_each_direction_is_its_own_row(self):
        result = run([association_event("ASSOCIATION_ADDED", "0-1", 1, "0-2", 2, T1, type_id=279),
                      association_event("ASSOCIATION_ADDED", "0-2", 2, "0-1", 1, T1, type_id=280)],
                     "contacts", "companies", "associations")
        rows = [record for stream, record in result.records if stream == "associations"]
        assert len(rows) == 2
        assert rows[0] == {"from_object_type_id": "0-1", "from_object_id": "1", "to_object_type_id": "0-2",
                           "to_object_id": "2", "association_type_id": 279,
                           "association_category": "HUBSPOT_DEFINED", "is_primary": False,
                           "_hs_occurred_at": "2026-12-01T10:00:00.000000Z", "_hs_action": "ASSOCIATION_ADDED",
                           "_hs_full_record": True, "_sdc_deleted_at": None}

    def test_added_then_removed_are_both_emitted_in_order(self):
        result = run([association_event("ASSOCIATION_REMOVED", "0-1", 1, "0-2", 2, T2),
                      association_event("ASSOCIATION_ADDED", "0-1", 1, "0-2", 2, T1)],
                     "contacts", "companies", "associations")
        records = [record for stream, record in result.records if stream == "associations"]
        assert [r["_hs_action"] for r in records] == ["ASSOCIATION_ADDED", "ASSOCIATION_REMOVED"]
        assert records[1]["_sdc_deleted_at"] == "2026-12-01T10:00:01.000000Z"

    def test_association_to_an_unselected_type_is_unrouted(self):
        result = run([association_event("ASSOCIATION_ADDED", "0-1", 1, "0-3", 2, T1)],
                     "contacts", "companies", "associations")
        assert result.records == []
        assert result.counts["unrouted:association"] == 1

    def test_association_without_the_stream_selected_is_unrouted(self):
        result = run([association_event("ASSOCIATION_ADDED", "0-1", 1, "0-2", 2, T1)])
        assert result.counts["unrouted:association"] == 1


class TestListMemberships:
    def test_added_and_removed(self):
        result = run([list_event("ADDED_TO_LIST", 77, 1, T1), list_event("REMOVED_FROM_LIST", 78, 1, T1)],
                     "contacts", "list_memberships")
        rows = {record["list_id"]: record for stream, record in result.records if stream == "list_memberships"}
        assert rows["77"] == {"list_id": "77", "object_type_id": "0-1", "object_id": "1", "list_version": 4,
                              "source": "MANUAL", "_hs_occurred_at": "2026-12-01T10:00:00.000000Z",
                              "_hs_action": "ADDED_TO_LIST", "_hs_full_record": True, "_sdc_deleted_at": None}
        assert rows["78"]["_sdc_deleted_at"] == "2026-12-01T10:00:00.000000Z"


class TestUnroutable:
    def test_unknown_types_are_counted_not_fatal(self):
        result = run([{"type": "appLifecycleEvent", "portalId": PORTAL_ID, "occurredAt": T1},
                      {"type": "somethingNew"}, {"no": "type"}, "not an object"])
        assert result.records == []
        assert result.counts["unknown_type:appLifecycleEvent"] == 1
        assert result.counts["unknown_type:somethingNew"] == 1
        assert result.counts["unknown_type:<missing>"] == 1
        assert result.counts["invalid:<not an object>"] == 1

    def test_invalid_events_are_counted(self):
        result = run([crm_event("UPDATE", "abc", T1), crm_event("ASSOCIATION_ADDED", 1, T1),
                      crm_event("UPDATE", 1, "not a time")])
        assert result.records == []
        assert result.counts["invalid:crmObject"] == 3

    def test_unselected_object_types_are_unrouted(self):
        result = run([crm_event("UPDATE", 1, T1, object_type_id="0-3")])
        assert result.counts["unrouted:crmObject"] == 1

    def test_events_for_streams_that_are_not_selected_are_skipped(self):
        # The app's subscriptions are shared, so the journal carries events the selection doesn't read.
        batch = [crm_event("UPDATE", 1, T1, object_type_id="0-3"), list_event("ADDED_TO_LIST", 77, 1, T1),
                 gdpr_event(1, T1), association_event("ASSOCIATION_ADDED", "0-2", 1, "0-3", 2, T1)]
        result = run(batch, "companies")
        assert result.records == []
        assert result.counts["unrouted:crmObject"] == 1
        assert result.counts["unrouted:listMembership"] == 1
        assert result.counts["unrouted:gdprPrivacyDeletion"] == 1
        assert result.counts["unrouted:association"] == 1

    def test_other_portal_is_counted(self):
        result = run([crm_event("UPDATE", 1, T1, portal_id=999)])
        assert result.records == []
        assert result.counts[events.OTHER_PORTAL] == 1


class TestMergedIdsOnSnapshots:
    def test_snapshot_merged_ids_become_delete_rows_at_the_snapshot_time(self):
        result = run([snapshot_event(7, T1, {"email": "a@b.c", "hs_merged_object_ids": "5; 6;7;5;x",
                                             "lastmodifieddate": "2026-12-01T10:00:02.000Z"})])
        rows = {record["id"]: record for _, record in result.records}
        assert set(rows) == {"5", "6", "7"}
        for merged in ("5", "6"):
            assert rows[merged] == {"id": merged, "_hs_merged_into": "7",
                                    "_hs_occurred_at": "2026-12-01T10:00:02.000000Z", "_hs_action": "MERGE",
                                    "_hs_full_record": False, "_hs_cleared_properties": None,
                                    "_sdc_deleted_at": "2026-12-01T10:00:02.000000Z"}
        assert "_hs_merged_into" not in rows["7"]
        assert rows["7"]["_sdc_deleted_at"] is None

    def test_a_change_event_carrying_merged_ids_emits_no_delete_rows(self):
        result = run([crm_event("UPDATE", 7, T1, changes={"hs_merged_object_ids": "5;6"})])
        assert [record["id"] for _, record in result.records] == ["7"]

    # Live: bulk exports listed records with "properties": {} (a record created minutes before the
    # export, and with updatedAfter every record unchanged since), which emptied the row as a full image.
    def test_an_empty_full_bulk_image_keeps_the_row_and_asks_for_a_per_object_snapshot(self):
        result = records_for_batch([snapshot_event(7, T1, {})], routing("contacts"), {status_id("s"): events.BulkSnapshot("full")})
        assert only(result) == {"id": "7", "_hs_occurred_at": "2026-12-01T10:00:00.000000Z",
                                "_hs_action": "SNAPSHOT", "_hs_full_record": False,
                                "_hs_cleared_properties": None, "_sdc_deleted_at": None}
        assert result.snapshot_requests == [("0-1", "7")]
        assert result.snapshot_ids == [("0-1", "7")]
        assert result.counts["snapshots_without_properties"] == 1

    def test_an_empty_per_object_image_keeps_the_row_without_asking_again(self):
        result = run([snapshot_event(7, T1, {})])
        assert only(result)["_hs_full_record"] is False
        assert result.snapshot_requests == []

    def test_an_incremental_bulk_event_without_properties_emits_nothing_but_lists_its_id_for_the_reread(self):
        result = records_for_batch([snapshot_event(7, T1, {})], routing("contacts"),
                                   {status_id("s"): events.BulkSnapshot("incremental")})
        assert result.records == [] and result.snapshot_requests == []
        assert result.snapshot_ids == [("0-1", "7")]
        assert result.counts["snapshots_without_properties"] == 1

    def test_an_incremental_bulk_image_is_partial_with_its_cleared_properties(self):
        result = records_for_batch([snapshot_event(7, T1, {"email": "a@b.c", "firstname": "",
                                                             "hs_merged_object_ids": "5;7"})],
                                   routing("contacts"), {status_id("s"): events.BulkSnapshot("incremental")})
        rows = {record["id"]: record for _, record in result.records}
        assert rows["7"]["_hs_full_record"] is False
        assert rows["7"]["email"] == "a@b.c" and rows["7"]["_hs_cleared_properties"] == '["firstname"]'
        assert rows["5"]["_hs_merged_into"] == "7"
        assert result.snapshot_ids == [("0-1", "7")]

    def test_snapshot_ids_are_reported_once_each(self):
        result = run([snapshot_event(7, T1, {}), snapshot_event(7, T2, {}),
                      snapshot_event(8, T1, {}, object_type_id="0-2"), crm_event("UPDATE", 9, T1)])
        assert result.snapshot_ids == [("0-1", "7"), ("0-2", "8")]


class TestBulkStamping:
    # Live: a bulk export lags changes by up to minutes, so the tap requests it well after the pin. Its
    # occurredAt is that request time, which would outrank live changes the image doesn't hold yet.
    FLOOR = events.parse_instant("2026-12-01T09:00:00.000Z")

    def batch(self, properties, mode="full"):
        return records_for_batch([snapshot_event(7, T2, properties)], routing("contacts"),
                                 {status_id("s"): events.BulkSnapshot(mode, self.FLOOR)})

    def test_a_bulk_image_is_stamped_at_its_floor_not_its_request_time(self):
        assert only(self.batch({"firstname": "A"}))["_hs_occurred_at"] == "2026-12-01T09:00:00.000000Z"

    def test_a_bulk_image_modified_after_its_floor_is_stamped_at_its_last_modified_time(self):
        record = only(self.batch({"firstname": "A", "lastmodifieddate": "2026-12-01T09:30:00.000Z"}))
        assert record["_hs_occurred_at"] == "2026-12-01T09:30:00.000000Z"

    def test_an_empty_bulk_image_is_stamped_at_its_floor(self):
        assert only(self.batch({}))["_hs_occurred_at"] == "2026-12-01T09:00:00.000000Z"

    def test_the_bulk_snapshots_seen_are_reported(self):
        assert self.batch({"firstname": "A"}).bulk_status_ids == [status_id("s")]
        assert run([snapshot_event(7, T2, {"firstname": "A"})]).bulk_status_ids == []
