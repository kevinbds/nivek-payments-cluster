# lake

The SQL of the silver and gold tables. `internal/lake/models` runs it inside `lake-writer`, DuckDB in the `query` pod computes it, and the result
is committed to Iceberg only after its tests pass.

```
bronze  every change of the database, as it came: late, repeated, out of order     internal/lake/bronze
silver  the latest version of each row, typed                                      models/silver
gold    answers                                                                    models/gold
```

## A model

One file per table, `models/<namespace>/<name>.sql`: a header and one `SELECT`. The names in the statement make the graph.

| Header | |
|---|---|
| free text | the description |
| `materialized: merge` | keeps the row with the highest `version` for each `key`, and reads only what is new |
| `materialized: table` | writes the whole table each time a source changes |
| `key: id`, `version: _lsn` | for a merge |
| `partition: day(created_at)` | optional. In a merge, the column must never change for a key |
| `source bronze.x: id VARCHAR, ...` | the columns that a bronze table must have. One that no change had yet is null |
| `not_null: a, b` | |
| `unique: a, b` | the combination. A merge tests its key without being told |
| `accepted_values status: a, b` | |
| `relationships payment_id: silver.payments.id` | |
| `test name: select ...` | any query that finds rows that must not exist |
| `column amount: ...` | documentation, which goes to the table |

A line that starts with `--` and four spaces continues the one before.

## How a merge stays right

A change can arrive late, twice, or before an older one. For each batch, the partitions that it touches are written again: their rows and the new
ones go through the same choice of the highest `_lsn`. That choice does not depend on the order or the size of the batches, so a full rebuild gives
the same table. `TestIncrementalEqualsFull` checks it with a random history against an implementation in Go.

What is new is every bronze file with a sequence number above the last one read, which is stored in the snapshot of the silver table, in the
same commit as its rows. Compaction gives old rows a new number. They are read again and change nothing.

`lake-writer` does that once a minute (`LAKE_MAINTENANCE_EVERY`): it merges the small files of a bronze table, 16 or more of the same day, and in
every table drops the snapshots that are older than 10 minutes and not among the newest 100. Files that no snapshot needs go after that.

Deleted rows stay in silver with `_deleted`, or an older change that arrives later would bring them back.

## A bad batch

The query pod writes files that no table has. The tests run on them, and then the commit names them. If a test fails, the files go, the last good
version stays, everything that depends on it waits, and the next change of a table that the model or its tests read tries again. So does
`POST /v1/models/run`, and the writer by itself after 10 minutes. `GET /v1/models` shows which test failed and with how many rows.

The bronze tables of one batch are separate commits. A run reads them between two batches, so it does not see a transfer without its payment. After a
crash in the middle of a batch it can, for the time until the batch is read again; the relationship test then holds the table back.

## Limits

- A partition must fit in the memory of the query pod while it is written again.
- A merge reads one table.
- The primary key of a row must not change in the database: the old key would stay.
- Changing `partition` needs the table to be deleted first. Any other change of a model builds the table again by itself.
