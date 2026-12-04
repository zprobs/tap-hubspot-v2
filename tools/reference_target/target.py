"""Reference Singer target for tap-hubspot-v2: loads into SQLite and merges
partial records as described in docs/CONTRACT.md ("Merge rule")."""

import argparse
import json
import sqlite3
import sys
from datetime import datetime, timezone

from dateutil import parser as dateutil_parser

OCCURRED_AT = "_hs_occurred_at"
ACTION = "_hs_action"
FULL_RECORD = "_hs_full_record"
CLEARED = "_hs_cleared_properties"
DELETED_AT = "_sdc_deleted_at"
TABLE_VERSION = "_sdc_table_version"

GDPR_DELETE = "GDPR_DELETE"

# Columns an older record may never fill: they describe the latest applied change.
MERGED_INTO = "_hs_merged_into"
METADATA_COLUMNS = (OCCURRED_AT, ACTION, FULL_RECORD, CLEARED, DELETED_AT, TABLE_VERSION, MERGED_INTO)


class TargetError(Exception):
    pass


def quote(identifier):
    return '"' + identifier.replace('"', '""') + '"'


def parse_timestamp(value):
    if not isinstance(value, str):
        raise TargetError(f"{OCCURRED_AT} must be an ISO-8601 string, got {value!r}")
    try:
        parsed = dateutil_parser.isoparse(value)
    except (ValueError, OverflowError):
        raise TargetError(f"{OCCURRED_AT} is not a valid ISO-8601 date-time: {value!r}")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def cleared_properties(record):
    """The property names in a record's JSON-encoded _hs_cleared_properties."""
    value = record.get(CLEARED)
    if value is None:
        return []
    if not isinstance(value, str):
        raise TargetError(f"{CLEARED} must be a JSON-encoded array string, got {value!r}")
    try:
        names = json.loads(value)
    except json.JSONDecodeError:
        names = None
    if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
        raise TargetError(f"{CLEARED} is not a JSON array of property names: {value!r}")
    return names


def encode(value):
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (list, dict)):
        return json.dumps(value)
    return value


def sql_type(property_schema):
    types = property_schema.get("type", [])
    if isinstance(types, str):
        types = [types]
    types = [t for t in types if t != "null"]
    if types and types[0] in ("integer", "boolean"):
        return "INTEGER"
    if types and types[0] == "number":
        return "REAL"
    return "TEXT"


def table_version(stored, version):
    """The highest version applied to the row. A record without one leaves it as stored."""
    current = stored.get(TABLE_VERSION) if stored else None
    if version is None:
        return current
    if isinstance(version, bool) or not isinstance(version, int):
        raise TargetError(f"RECORD version must be an integer, got {version!r}")
    return version if current is None else max(current, version)


def is_tombstone(stored):
    return stored is not None and stored.get(ACTION) == GDPR_DELETE


def merge_row(stored, record, key_properties):
    """Return the row to store for `record`, given the `stored` row (a dict of
    every column, or None). Implements the contract's merge rule."""
    incoming = {name: encode(value) for name, value in record.items()}
    incoming[FULL_RECORD] = int(bool(record.get(FULL_RECORD)))
    record_time = parse_timestamp(record.get(OCCURRED_AT))
    cleared = cleared_properties(record)
    stored_time = parse_timestamp(stored[OCCURRED_AT]) if stored else None
    newer_or_equal = stored is None or record_time >= stored_time
    occurred_at = record[OCCURRED_AT] if newer_or_equal else stored[OCCURRED_AT]
    non_key = lambda name: name not in key_properties

    if record.get(ACTION) == GDPR_DELETE:
        row = dict(stored) if stored else {}
        for name in row:
            if non_key(name):
                row[name] = None
        row.update({name: incoming[name] for name in key_properties})
        row[DELETED_AT] = incoming.get(DELETED_AT) or record[OCCURRED_AT]
        row[ACTION] = GDPR_DELETE
        row[OCCURRED_AT] = occurred_at
        return row

    if is_tombstone(stored):
        return dict(stored)

    if stored is None:
        row = dict(incoming)
    elif newer_or_equal:
        if record.get(FULL_RECORD):
            row = {name: None for name in stored if non_key(name)}
            row.update(incoming)
        else:
            row = dict(stored)
            row.update(incoming)
            for name in cleared:
                if non_key(name):
                    row[name] = None
        row[DELETED_AT] = incoming.get(DELETED_AT)
        row[ACTION] = incoming.get(ACTION)
        row[CLEARED] = incoming.get(CLEARED)
    else:
        row = dict(stored)
        for name, value in incoming.items():
            if name not in METADATA_COLUMNS and row.get(name) is None:
                row[name] = value
    row[OCCURRED_AT] = occurred_at
    return row


class SqliteTarget:
    def __init__(self, conn, out=None, err=None, now=None):
        self.conn = conn
        self.out = out or sys.stdout
        self.err = err or sys.stderr
        self.now = now or (lambda: datetime.now(timezone.utc))
        self.key_properties = {}

    def log(self, message):
        print(message, file=self.err)

    def process_line(self, line):
        line = line.strip()
        if not line:
            return
        try:
            message = json.loads(line)
        except json.JSONDecodeError as e:
            raise TargetError(f"input line is not valid JSON: {e}")
        kind = message.get("type") if isinstance(message, dict) else None
        if kind == "SCHEMA":
            self.handle_schema(message)
        elif kind == "RECORD":
            self.handle_record(message)
        elif kind == "STATE":
            self.handle_state(message)
        elif kind == "ACTIVATE_VERSION":
            self.handle_activate_version(message)
        else:
            self.log(f"ignoring message of type {kind!r}")

    def run(self, lines):
        try:
            for line in lines:
                self.process_line(line)
        except TargetError:
            self.conn.rollback()
            raise
        except sqlite3.OperationalError as e:
            self.conn.rollback()
            raise TargetError(
                f"SQLite rejected the load: {e}. Column names are case-insensitive "
                "in SQLite, so properties that differ only by case collide."
            ) from e
        self.conn.commit()

    def columns(self, stream):
        rows = self.conn.execute(f"PRAGMA table_info({quote(stream)})").fetchall()
        return [row[1] for row in rows]

    def add_column(self, stream, name, declared_type):
        self.conn.execute(
            f"ALTER TABLE {quote(stream)} ADD COLUMN {quote(name)} {declared_type}"
        )

    def handle_schema(self, message):
        stream = message["stream"]
        keys = list(message.get("key_properties") or [])
        if not keys:
            raise TargetError(f"SCHEMA for stream {stream!r} has no key_properties")
        properties = dict(message["schema"].get("properties", {}))
        wanted = {
            name: sql_type(schema) for name, schema in properties.items()
        }
        wanted.setdefault(OCCURRED_AT, "TEXT")
        wanted.setdefault(ACTION, "TEXT")
        wanted.setdefault(FULL_RECORD, "INTEGER")
        wanted.setdefault(CLEARED, "TEXT")
        wanted.setdefault(DELETED_AT, "TEXT")
        wanted.setdefault(TABLE_VERSION, "INTEGER")
        for key in keys:
            if key not in wanted:
                raise TargetError(f"stream {stream!r} key {key!r} is not in its schema")

        existing = self.columns(stream)
        if not existing:
            definitions = ", ".join(f"{quote(n)} {t}" for n, t in wanted.items())
            primary_key = ", ".join(quote(k) for k in keys)
            self.conn.execute(
                f"CREATE TABLE {quote(stream)} ({definitions}, PRIMARY KEY ({primary_key}))"
            )
        else:
            for name, declared_type in wanted.items():
                if name not in existing:
                    self.add_column(stream, name, declared_type)
        self.key_properties[stream] = keys

    def handle_record(self, message):
        stream = message["stream"]
        if stream not in self.key_properties:
            raise TargetError(
                f"RECORD for stream {stream!r} arrived before its SCHEMA message"
            )
        keys = self.key_properties[stream]
        record = message["record"]
        for key in keys:
            if record.get(key) is None:
                raise TargetError(f"record in stream {stream!r} is missing key {key!r}")
        if record.get(OCCURRED_AT) is None:
            raise TargetError(f"record in stream {stream!r} is missing {OCCURRED_AT}")

        existing = self.columns(stream)
        for name in record:
            if name not in existing:
                self.log(f"adding column {name!r} to {stream!r}: not in any SCHEMA")
                self.add_column(stream, name, "TEXT")
        existing = self.columns(stream)

        where = " AND ".join(f"{quote(k)} = ?" for k in keys)
        cursor = self.conn.execute(
            f"SELECT * FROM {quote(stream)} WHERE {where}",
            [encode(record[k]) for k in keys],
        )
        found = cursor.fetchone()
        stored = dict(zip([d[0] for d in cursor.description], found)) if found else None

        if is_tombstone(stored) and record.get(ACTION) != GDPR_DELETE:
            return
        row = merge_row(stored, record, keys)
        row[TABLE_VERSION] = table_version(stored, message.get("version"))
        names = existing
        self.conn.execute(
            f"INSERT OR REPLACE INTO {quote(stream)} ({', '.join(quote(n) for n in names)}) "
            f"VALUES ({', '.join('?' for _ in names)})",
            [row.get(n) for n in names],
        )

    def handle_activate_version(self, message):
        """
        Soft-delete the rows the new version didn't reach: every live row whose
        version is older, or which never had one. A GDPR tombstone is never touched.
        """
        stream = message.get("stream")
        version = message.get("version")
        if isinstance(version, bool) or not isinstance(version, int):
            raise TargetError(f"ACTIVATE_VERSION version must be an integer, got {version!r}")
        if stream not in self.key_properties:
            raise TargetError(f"ACTIVATE_VERSION for stream {stream!r} arrived before its SCHEMA message")
        swept_at = self.now().astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        cursor = self.conn.execute(
            f"UPDATE {quote(stream)} SET {quote(DELETED_AT)} = ? "
            f"WHERE ({quote(TABLE_VERSION)} IS NULL OR {quote(TABLE_VERSION)} < ?) "
            f"AND {quote(DELETED_AT)} IS NULL AND ({quote(ACTION)} IS NULL OR {quote(ACTION)} != ?)",
            [swept_at, version, GDPR_DELETE],
        )
        self.log(f"activated version {version} of {stream!r}: {cursor.rowcount} rows soft-deleted")

    def handle_state(self, message):
        self.conn.commit()
        self.out.write(json.dumps(message.get("value")) + "\n")
        self.out.flush()


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="python -m tools.reference_target",
        description="Load tap-hubspot-v2 Singer output into SQLite, merging partial records.",
    )
    parser.add_argument("--db", required=True, help="path of the SQLite database")
    args = parser.parse_args(argv)
    conn = sqlite3.connect(args.db)
    try:
        SqliteTarget(conn).run(sys.stdin)
    except TargetError as e:
        print(f"reference_target: error: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        conn.close()
