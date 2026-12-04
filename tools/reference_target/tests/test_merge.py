import io
import json
import sqlite3

import pytest

from tools.reference_target.target import SqliteTarget, TargetError

T1 = "2026-01-01T00:00:00Z"
T2 = "2026-01-02T00:00:00Z"
T3 = "2026-01-03T00:00:00Z"

CONTACT_PROPERTIES = {
    "id": {"type": "string"},
    "firstname": {"type": ["null", "string"]},
    "phone": {"type": ["null", "string"]},
    "score": {"type": ["null", "number"]},
    "_hs_merged_into": {"type": ["null", "string"]},
}


def schema(stream="contacts", properties=None, keys=("id",)):
    return {
        "type": "SCHEMA",
        "stream": stream,
        "key_properties": list(keys),
        "schema": {"type": "object", "properties": properties or CONTACT_PROPERTIES},
    }


def record(at, stream="contacts", action="UPDATE", full=False, **fields):
    body = {"_hs_occurred_at": at, "_hs_action": action, "_hs_full_record": full}
    body.update(fields)
    return {"type": "RECORD", "stream": stream, "record": body}


def load(messages, conn=None):
    conn = conn or sqlite3.connect(":memory:")
    out = io.StringIO()
    SqliteTarget(conn, out=out, err=io.StringIO()).run(json.dumps(m) for m in messages)
    return conn, out.getvalue()


def fetch(conn, key="1", stream="contacts", key_column="id"):
    cursor = conn.execute(f'SELECT * FROM "{stream}" WHERE "{key_column}" = ?', [key])
    values = cursor.fetchone()
    assert values is not None, f"no row for {key!r}"
    return dict(zip([d[0] for d in cursor.description], values))


def test_insert_leaves_omitted_columns_null():
    conn, _ = load([schema(), record(T1, action="CREATE", id="1", firstname="Ada")])
    row = fetch(conn)
    assert row["firstname"] == "Ada"
    assert row["phone"] is None
    assert row["_hs_occurred_at"] == T1
    assert row["_hs_action"] == "CREATE"
    assert row["_hs_full_record"] == 0
    assert row["_sdc_deleted_at"] is None


def test_newer_partial_overwrites_present_columns_and_keeps_the_rest():
    conn, _ = load([
        schema(),
        record(T1, id="1", firstname="Ada", phone="555"),
        record(T2, id="1", firstname="Grace"),
    ])
    row = fetch(conn)
    assert row["firstname"] == "Grace"
    assert row["phone"] == "555"
    assert row["_hs_occurred_at"] == T2


def test_cleared_properties_become_null_and_are_recorded():
    conn, _ = load([
        schema(),
        record(T1, id="1", firstname="Ada", phone="555"),
        record(T2, id="1", firstname="Grace", _hs_cleared_properties='["phone"]'),
    ])
    row = fetch(conn)
    assert row["phone"] is None
    assert row["firstname"] == "Grace"
    assert json.loads(row["_hs_cleared_properties"]) == ["phone"]


@pytest.mark.parametrize("cleared", [["phone"], '"phone"', "phone", '[1]'])
def test_cleared_properties_must_be_a_json_encoded_array_of_names(cleared):
    with pytest.raises(TargetError, match="_hs_cleared_properties"):
        load([schema(), record(T1, id="1", _hs_cleared_properties=cleared)])


def test_older_partial_fills_nulls_only():
    conn, _ = load([
        schema(),
        record(T2, id="1", firstname="Grace"),
        record(T1, id="1", firstname="Ada", phone="555", _hs_cleared_properties='["firstname"]'),
    ])
    row = fetch(conn)
    assert row["firstname"] == "Grace"
    assert row["phone"] == "555"
    assert row["_hs_occurred_at"] == T2
    assert row["_hs_cleared_properties"] is None


def test_full_record_replaces_everything_and_nulls_omitted_columns():
    conn, _ = load([
        schema(),
        record(T1, id="1", firstname="Ada", phone="555"),
        record(T2, action="SNAPSHOT", full=True, id="1", firstname="Grace"),
    ])
    row = fetch(conn)
    assert row["firstname"] == "Grace"
    assert row["phone"] is None
    assert row["_hs_full_record"] == 1
    assert row["_hs_action"] == "SNAPSHOT"


def test_older_full_record_fills_nulls_only():
    conn, _ = load([
        schema(),
        record(T2, id="1", firstname="Grace"),
        record(T1, action="SNAPSHOT", full=True, id="1", firstname="Ada", phone="555", score=3),
    ])
    row = fetch(conn)
    assert row["firstname"] == "Grace"
    assert row["phone"] == "555"
    assert row["score"] == 3
    assert row["_hs_full_record"] == 0
    assert row["_hs_action"] == "UPDATE"
    assert row["_hs_occurred_at"] == T2


def test_equal_timestamp_replay_is_a_noop():
    messages = [
        schema(),
        record(T1, id="1", firstname="Ada", phone="555"),
        record(T2, id="1", firstname="Grace", _hs_cleared_properties='["phone"]'),
    ]
    conn, _ = load(messages)
    before = fetch(conn)
    load([messages[0], messages[2]], conn)
    load([messages[0], messages[2]], conn)
    assert fetch(conn) == before


def test_timestamps_compare_as_instants_not_strings():
    conn, _ = load([
        schema(),
        record("2026-01-01T10:00:00+00:00", id="1", firstname="Utc"),
        record("2026-01-01T09:00:00-02:00", id="1", firstname="Later"),
    ])
    assert fetch(conn)["firstname"] == "Later"


def test_delete_then_restore_then_older_delete_ignored():
    conn, _ = load([
        schema(),
        record(T1, action="CREATE", id="1", firstname="Ada"),
        record(T2, action="DELETE", id="1", _sdc_deleted_at=T2),
    ])
    assert fetch(conn)["_sdc_deleted_at"] == T2
    assert fetch(conn)["firstname"] == "Ada"

    load([schema(), record(T3, action="RESTORE", id="1", _sdc_deleted_at=None)], conn)
    assert fetch(conn)["_sdc_deleted_at"] is None

    load([schema(), record(T2, action="DELETE", id="1", _sdc_deleted_at=T2)], conn)
    row = fetch(conn)
    assert row["_sdc_deleted_at"] is None
    assert row["_hs_action"] == "RESTORE"
    assert row["_hs_occurred_at"] == T3


def test_merge_delete_row_records_the_survivor():
    conn, _ = load([
        schema(),
        record(T1, id="1", firstname="Ada", phone="555"),
        record(T2, action="MERGE", id="1", _sdc_deleted_at=T2, _hs_merged_into="2"),
    ])
    row = fetch(conn)
    assert row["_sdc_deleted_at"] == T2
    assert row["_hs_merged_into"] == "2"
    assert row["_hs_action"] == "MERGE"
    assert row["firstname"] == "Ada"


def test_gdpr_delete_nulls_every_non_key_column_whatever_the_timestamp():
    conn, _ = load([
        schema(),
        record(T2, id="1", firstname="Ada", phone="555", score=1),
        record(T1, action="GDPR_DELETE", id="1", _sdc_deleted_at=T1),
    ])
    row = fetch(conn)
    assert row["id"] == "1"
    assert row["firstname"] is None
    assert row["phone"] is None
    assert row["score"] is None
    assert row["_sdc_deleted_at"] == T1
    assert row["_hs_action"] == "GDPR_DELETE"
    assert row["_hs_occurred_at"] == T2
    assert row["_hs_full_record"] is None


def test_older_record_after_gdpr_delete_does_not_restore_personal_data():
    conn, _ = load([
        schema(),
        record(T2, action="GDPR_DELETE", id="1", _sdc_deleted_at=T2),
        record(T1, id="1", firstname="Ada", phone="555", full=True),
    ])
    row = fetch(conn)
    assert row["firstname"] is None
    assert row["phone"] is None
    assert row["_hs_action"] == "GDPR_DELETE"
    assert row["_sdc_deleted_at"] == T2


def tombstone_then(*messages):
    conn, _ = load([
        schema(),
        record(T1, id="1", firstname="Ada", phone="555"),
        record(T2, action="GDPR_DELETE", id="1", _sdc_deleted_at=T2),
        *messages,
    ])
    return conn


def assert_tombstone_intact(conn):
    row = fetch(conn)
    assert row["firstname"] is None
    assert row["phone"] is None
    assert row["_hs_action"] == "GDPR_DELETE"
    assert row["_sdc_deleted_at"] == T2
    assert row["_hs_occurred_at"] == T2
    assert row["_hs_merged_into"] is None


def test_newer_update_after_gdpr_delete_is_ignored():
    conn = tombstone_then(record(T3, id="1", firstname="Ada", phone="555"))
    assert_tombstone_intact(conn)


def test_newer_full_snapshot_after_gdpr_delete_is_ignored():
    conn = tombstone_then(record(T3, action="SNAPSHOT", full=True, id="1", firstname="Ada", phone="555"))
    assert_tombstone_intact(conn)


def test_newer_merge_delete_row_after_gdpr_delete_is_ignored():
    conn = tombstone_then(record(T3, action="MERGE", id="1", _sdc_deleted_at=T3, _hs_merged_into="2"))
    assert_tombstone_intact(conn)


def test_older_fill_after_newer_records_leaves_the_gdpr_tombstone_intact():
    conn = tombstone_then(
        record(T3, id="1", firstname="Ada"),
        record(T1, id="1", phone="555", full=True),
    )
    assert_tombstone_intact(conn)


def test_a_record_after_gdpr_delete_does_not_change_the_table_version():
    first = record(T1, id="1", firstname="Ada")
    first["version"] = 5
    later = record(T3, id="1", firstname="Ada")
    later["version"] = 9
    conn, _ = load([schema(), first, record(T2, action="GDPR_DELETE", id="1", _sdc_deleted_at=T2), later])
    assert fetch(conn)["_sdc_table_version"] == 5


def test_older_records_never_fill_merged_into():
    conn, _ = load([
        schema(),
        record(T2, id="1", firstname="Ada"),
        record(T1, action="MERGE", id="1", _sdc_deleted_at=T1, _hs_merged_into="2"),
    ])
    row = fetch(conn)
    assert row["_hs_merged_into"] is None
    assert row["_sdc_deleted_at"] is None


def test_columns_differing_only_by_case_are_a_target_error_and_roll_back():
    conn = sqlite3.connect(":memory:")
    load([schema(), record(T1, id="1", firstname="Ada")], conn)
    colliding = schema(properties={**CONTACT_PROPERTIES, "FirstName": {"type": ["null", "string"]}})
    with pytest.raises(TargetError, match="differ only by case"):
        load([colliding, record(T2, id="2", firstname="Grace")], conn)
    assert [r[0] for r in conn.execute('SELECT "id" FROM "contacts"')] == ["1"]
    assert not conn.in_transaction


def test_gdpr_delete_without_a_stored_row_inserts_a_tombstone():
    conn, _ = load([
        schema(),
        record(T1, action="GDPR_DELETE", id="9", _sdc_deleted_at=T1),
    ])
    row = fetch(conn, "9")
    assert row["firstname"] is None
    assert row["_sdc_deleted_at"] == T1


ASSOCIATION_PROPERTIES = {
    "from_object_type_id": {"type": "string"},
    "from_object_id": {"type": "string"},
    "to_object_type_id": {"type": "string"},
    "to_object_id": {"type": "string"},
    "association_type_id": {"type": "integer"},
    "association_category": {"type": ["null", "string"]},
}
ASSOCIATION_KEYS = (
    "from_object_type_id",
    "from_object_id",
    "to_object_type_id",
    "to_object_id",
    "association_type_id",
)


def association(at, action, **extra):
    return record(
        at,
        stream="associations",
        action=action,
        from_object_type_id="0-1",
        from_object_id="1",
        to_object_type_id="0-2",
        to_object_id="7",
        association_type_id=1,
        **extra,
    )


def test_association_rows_use_a_composite_key_and_removal_sets_deleted_at():
    messages = [
        schema("associations", ASSOCIATION_PROPERTIES, ASSOCIATION_KEYS),
        association(T1, "ASSOCIATION_ADDED", association_category="HUBSPOT_DEFINED"),
        record(
            T1,
            stream="associations",
            action="ASSOCIATION_ADDED",
            from_object_type_id="0-1",
            from_object_id="1",
            to_object_type_id="0-2",
            to_object_id="7",
            association_type_id=2,
        ),
    ]
    conn, _ = load(messages)
    assert conn.execute("SELECT COUNT(*) FROM associations").fetchone()[0] == 2

    load([messages[0], association(T2, "ASSOCIATION_REMOVED", _sdc_deleted_at=T2)], conn)
    rows = conn.execute(
        "SELECT association_type_id, _sdc_deleted_at, association_category FROM associations"
        " ORDER BY association_type_id"
    ).fetchall()
    assert rows == [(1, T2, "HUBSPOT_DEFINED"), (2, None, None)]


def test_schema_evolution_adds_a_column_and_keeps_existing_rows():
    conn, _ = load([schema(), record(T1, id="1", firstname="Ada")])
    evolved = dict(CONTACT_PROPERTIES, favorite_color={"type": ["null", "string"]})
    load([schema(properties=evolved), record(T2, id="1", favorite_color="green")], conn)
    row = fetch(conn)
    assert row["favorite_color"] == "green"
    assert row["firstname"] == "Ada"


def test_booleans_arrays_and_odd_property_names_are_stored():
    properties = dict(
        CONTACT_PROPERTIES,
        subscribed={"type": ["null", "boolean"]},
        tags={"type": ["null", "array"]},
        **{'weird "name"': {"type": ["null", "string"]}},
    )
    conn, _ = load([
        schema(properties=properties),
        record(T1, id="1", subscribed=True, tags=["a", "b"], **{'weird "name"': "x"}),
    ])
    row = fetch(conn)
    assert row["subscribed"] == 1
    assert json.loads(row["tags"]) == ["a", "b"]
    assert row['weird "name"'] == "x"


def test_state_is_written_after_the_records_before_it_are_committed(tmp_path):
    path = str(tmp_path / "out.sqlite")
    conn = sqlite3.connect(path)
    seen = []

    class Probe(io.StringIO):
        def write(self, text):
            reader = sqlite3.connect(path)
            seen.append(reader.execute("SELECT COUNT(*) FROM contacts").fetchone()[0])
            reader.close()
            return super().write(text)

    out = Probe()
    messages = [
        schema(),
        record(T1, id="1", firstname="Ada"),
        {"type": "STATE", "value": {"bookmarks": {"offset": 5}}},
        record(T1, id="2", firstname="Grace"),
        {"type": "STATE", "value": {"bookmarks": {"offset": 9}}},
    ]
    SqliteTarget(conn, out=out, err=io.StringIO()).run(json.dumps(m) for m in messages)
    assert seen == [1, 2]
    assert [json.loads(line) for line in out.getvalue().splitlines()] == [
        {"bookmarks": {"offset": 5}},
        {"bookmarks": {"offset": 9}},
    ]


def test_unknown_message_types_are_ignored():
    conn, out = load([
        schema(),
        {"type": "ACTIVATE_VERSION", "stream": "contacts", "version": 1},
        {"type": "WHATEVER"},
        record(T1, id="1", firstname="Ada"),
    ])
    assert out == ""
    assert fetch(conn)["firstname"] == "Ada"


def test_record_without_schema_is_an_error():
    with pytest.raises(TargetError, match="before its SCHEMA"):
        load([record(T1, id="1", firstname="Ada")])


def test_known_gap_older_snapshot_resurrects_a_cleared_value():
    """Documented limitation (CONTRACT.md, "Known gap"): a bulk snapshot that
    read a value before a live change cleared it, but is loaded after the
    clear, fills the cleared (NULL) column back in."""
    conn, _ = load([
        schema(),
        record(T1, action="CREATE", id="1", firstname="Ada", phone="555"),
        record(T3, id="1", _hs_cleared_properties='["phone"]'),
    ])
    assert fetch(conn)["phone"] is None

    load([
        schema(),
        record(T2, action="SNAPSHOT", full=True, id="1", firstname="Ada", phone="555"),
    ], conn)
    assert fetch(conn)["phone"] == "555"
