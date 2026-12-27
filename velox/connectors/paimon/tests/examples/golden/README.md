# Paimon golden tables

Paimon Java 1.4.1 wrote each table here in Nimble, or in ORC for the `_evolved`
cases of schema changes, which the `_evolved_nimble` cases repeat in Nimble. It
planned the splits of each table and read them. Each case directory holds:

- `table.json`: the columns as Hive type strings, the field IDs of the fields
  nested in them as `PaimonFieldId` JSON, the primary and partition keys, and
  the table options. When data files have older schemas, also the columns and
  field IDs of those schemas and the current one.
- `splits.json`: the splits Paimon Java planned, as `PaimonConnectorSplit` JSON
  with paths relative to the case directory. Data files of older schemas name
  their schemas.
- `expected.json`: the rows Paimon Java read from those splits, one JSON array
  per row. Decimals are strings, binary values are base64, and maps are arrays
  of [key, value] pairs in the order Paimon Java returned them, which the test
  checks.
- `audit_log.json`: the rows Paimon Java's `audit_log` system table read from
  those splits, which keeps DELETE and UPDATE_BEFORE rows: the kind of each
  row, as its `rowkind` column returns it, then for a primary-key table its
  `_SEQUENCE_NUMBER`, then the columns.
- `data/` and `index/`: the data files and deletion-vector index files the
  splits reference.

`PaimonGoldenTableTest` reads the splits with Velox and compares the rows with
`expected.json`, and with `audit_log.json` when it also reads the `rowkind`
and `_SEQUENCE_NUMBER` columns. File names and creation times change whenever the tables are
regenerated.

Generate these fixtures with `Zstd` compression. `MetaInternal` requires an
internal decompressor and cannot be read by the OSS test.
