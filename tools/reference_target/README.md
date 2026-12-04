# reference_target

A small Singer target, standard library only, that loads tap-hubspot-v2 output into
SQLite. tap-hubspot-v2 emits partial records, so the target has to merge instead of
replacing rows. This one implements the merge rule in
[docs/CONTRACT.md](../../docs/CONTRACT.md) as plainly as possible. It is the
executable specification of the contract and a demo aid, not a production loader.

## Usage

```
tap-hubspot-v2 --config config.json --catalog catalog.json | python -m tools.reference_target --db hubspot.sqlite
```

Run it from the repository root. Singer messages are read from stdin. After
committing everything received so far, each `STATE` value is written to stdout as one
JSON line. Diagnostics go to stderr. A `RECORD` for a stream with no earlier `SCHEMA`
is an error: the target rolls back anything uncommitted and exits 1.

## Storage

One table per stream, one column per schema property plus the metadata columns,
primary key from `key_properties`. Arrays and objects are stored as JSON text and
booleans as 0/1. A column that appears in a later `SCHEMA` is added with
`ALTER TABLE ... ADD COLUMN`.

`_sdc_table_version` holds the highest `RECORD` `version` applied to the row. A
record without a version leaves it as stored.

## ACTIVATE_VERSION

On `ACTIVATE_VERSION` for version `v`, every row whose `_sdc_table_version` is NULL
or below `v` and whose `_sdc_deleted_at` is NULL gets `_sdc_deleted_at` = now. The
row and its values stay. Rows already deleted keep their deletion time, and a
`GDPR_DELETE` tombstone is never touched. A later, newer record for a swept row
brings it back under the normal merge rule.

## Merge rule

For a record with key `k` and stored row `S`, comparing `_hs_occurred_at` as parsed
datetimes:

* No `S`: insert. Omitted columns are NULL.
* Newer or equal: a full record (`_hs_full_record`) replaces every non-key column
  (omitted means NULL). A partial record overwrites the columns it contains and sets
  each column named in `_hs_cleared_properties` (a JSON-encoded array string) to
  NULL. `_sdc_deleted_at`, `_hs_action`,
  `_hs_full_record` and `_hs_cleared_properties` take the record's values.
* Older: fill stored NULL columns from the record. Nothing is cleared, and
  `_sdc_deleted_at` and the other metadata columns are untouched.
* The stored `_hs_occurred_at` is the maximum of the two.
* `GDPR_DELETE`: whatever the timestamp, every non-key column becomes NULL and
  `_sdc_deleted_at` is set.

## Known gap

An older full snapshot fills a column that a newer change cleared, so a cleared value
can come back. See `test_known_gap_older_snapshot_resurrects_a_cleared_value`. The
contract leaves this open, because closing it needs a timestamp per column.

## Tests

```
python -m pytest tools/reference_target/tests
```
