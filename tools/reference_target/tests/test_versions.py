"""Table versions and ACTIVATE_VERSION (docs/CONTRACT.md, "Table versions and ACTIVATE_VERSION")."""
import io
import json
import sqlite3
from datetime import datetime, timezone

import pytest

from tools.reference_target.target import SqliteTarget, TargetError
from tools.reference_target.tests.test_merge import T1, T2, T3, fetch, record, schema

SWEPT_AT = datetime(2026, 2, 1, tzinfo=timezone.utc)


def versioned(version, at, **fields):
    message = record(at, **fields)
    message["version"] = version
    return message


def activate(version, stream="contacts"):
    return {"type": "ACTIVATE_VERSION", "stream": stream, "version": version}


def load(messages, conn=None):
    conn = conn or sqlite3.connect(":memory:")
    SqliteTarget(conn, out=io.StringIO(), err=io.StringIO(), now=lambda: SWEPT_AT).run(
        json.dumps(m) for m in messages)
    return conn


def test_the_row_keeps_the_highest_version_applied():
    conn = load([schema(), versioned(5, T1, id="1", firstname="Ada"), versioned(3, T2, id="1", firstname="Grace")])
    assert fetch(conn)["_sdc_table_version"] == 5
    assert fetch(conn)["firstname"] == "Grace"


def test_a_record_without_a_version_leaves_the_stored_version():
    conn = load([schema(), versioned(5, T1, id="1"), record(T2, id="1", firstname="Ada")])
    assert fetch(conn)["_sdc_table_version"] == 5


def test_an_older_record_still_raises_the_version():
    conn = load([schema(), versioned(5, T2, id="1", firstname="Ada"),
                 versioned(9, T1, action="SNAPSHOT", full=True, id="1", firstname="Old")])
    row = fetch(conn)
    assert row["_sdc_table_version"] == 9
    assert row["firstname"] == "Ada"


def test_activate_soft_deletes_live_rows_of_older_or_no_version():
    conn = load([
        schema(),
        versioned(5, T1, id="1", firstname="old version"),
        record(T1, id="2", firstname="no version"),
        versioned(9, T1, id="3", firstname="current"),
        activate(9),
    ])
    assert fetch(conn, "1")["_sdc_deleted_at"] == "2026-02-01T00:00:00.000000Z"
    assert fetch(conn, "1")["firstname"] == "old version"
    assert fetch(conn, "2")["_sdc_deleted_at"] == "2026-02-01T00:00:00.000000Z"
    assert fetch(conn, "3")["_sdc_deleted_at"] is None


def test_activate_leaves_rows_already_deleted_and_gdpr_tombstones_alone():
    conn = load([
        schema(),
        versioned(5, T1, id="1", action="DELETE", _sdc_deleted_at=T1),
        versioned(5, T1, id="2", firstname="Ada"),
        record(T2, id="2", action="GDPR_DELETE", _sdc_deleted_at=T2),
        activate(9),
    ])
    assert fetch(conn, "1")["_sdc_deleted_at"] == T1
    tombstone = fetch(conn, "2")
    assert tombstone["_sdc_deleted_at"] == T2
    assert tombstone["_hs_action"] == "GDPR_DELETE"
    assert tombstone["firstname"] is None


def test_a_newer_record_brings_a_swept_row_back():
    conn = load([schema(), versioned(5, T1, id="1", firstname="Ada"), activate(9),
                 versioned(9, T3, id="1", action="RESTORE", _sdc_deleted_at=None)])
    row = fetch(conn)
    assert row["_sdc_deleted_at"] is None
    assert row["_sdc_table_version"] == 9


def test_activate_before_schema_is_an_error():
    with pytest.raises(TargetError):
        load([activate(9)])


def test_a_version_that_is_not_an_integer_is_an_error():
    with pytest.raises(TargetError):
        load([schema(), versioned("9", T1, id="1")])
