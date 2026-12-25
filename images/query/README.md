# query

SQL over the lake with DuckDB 1.5.4, in one thread. The routes and the shape of a result are in the Lake section of
[docs/contracts.md](../../docs/contracts.md).

| File | |
|---|---|
| `index.ts`, `node.ts` | the entries for the browser and for Linux; they only differ in the transport |
| `api.ts`, `requests.ts` | routes and errors; the bodies of the requests, checked |
| `engine.ts` | the queue, one query at a time, and the loop that repeats a query until nothing is missing; Parquet files from a query; lineage |
| `pages.ts` | blocks of files, read by range |
| `duckdb.ts` | DuckDB, with its file calls answered from `pages.ts` |
| `lake.ts`, `objects.ts` | the catalogue, and reads from any S3 |
| `result.ts` | Arrow to JSON without rounding |
| `build.ts`, `extensions.json` | downloads the extensions at build time and checks their sha256 |

## How files reach DuckDB

DuckDB reads a file in the middle of a synchronous call. The network of a pod is asynchronous, and the page has no guarantee of
`SharedArrayBuffer`, so a read cannot wait. It works like virtual memory instead:

1. A read finds its blocks of 64 KiB in the cache, or records them as missing and fails. The failure unwinds DuckDB and ends the query.
2. The missing blocks are requested with `Range`, together with some that follow and with the ends of the next files. How many doubles on each turn.
3. The query starts again.

So the first query on new data takes a few passes and the same query again takes one. Only the columns and row groups that the query needs are
read, and files up to 256 KiB come whole. A file of the lake never changes, so a block stays valid.

The price is that everything one query reads must fit in the cache at once (`QUERY_CACHE_MIB`, 64 by default), or it would never finish.
Beyond that it gets `too_much_data`.

Four things in DuckDB make this harder, and each has a workaround in `engine.ts` or `duckdb.ts`:

- A read that fails leaves an empty page in the file buffer of DuckDB-Wasm, and the next read trusts it. The file is dropped before the query
  starts again.
- DuckDB-Wasm reads files in pages of 16 KiB, and the Avro reader takes the first page for the whole file. The metadata of a table is registered
  to be read without pages, and dropped again when the next query starts.
- An open that fails doubles a table inside DuckDB-Wasm, and 30 of them take all its memory. A file that is not in the cache opens with one byte
  instead, and the read of it fails.
- The iceberg extension calls `std::terminate` when it cannot open a manifest. The manifests are loaded before it runs, and calling its functions
  directly is refused.

## Limits

- One query at a time. The pod answers `/healthz` and cancels between slices of about 20 ms. A single step of DuckDB can take longer: a cross
  product of 10,000 rows with a large table holds the thread for 6 seconds and more. Nothing inside the pod can stop that, so the liveness probe
  restarts it after a minute.
- A statement that overflows the stack of DuckDB, such as one that parses JSON 100,000 levels deep, leaves it broken. The queries in the pod get
  503 `starting` then, and the pod ends, so that a new one takes over.
- `QUERY_MEMORY_MIB` (192) limits the data inside DuckDB. There is no disk to spill to: beyond it, `out_of_memory`. One row of a
  result that is larger than 32 MiB gets the same.
- `_ts::date` and other casts with time zones need the ICU extension, 6 MB, which is loaded by the first query that asks for it. `today()` and
  `current_date` do not. `'2026-01-31T10:00:00-03:00'::timestamp` ignores the offset without an error; use `::timestamptz`.
- A query can only open objects of the bucket `LAKE_BUCKET`. Extensions come from the image. A request to anywhere else has no way out: the
  `XMLHttpRequest` that DuckDB uses is replaced.
- Functions that take SQL or the name of a table as a text (`query`, `query_table`, `pragma_table_info`) cannot be called, because the pod has to
  see which tables a statement reads; `describe` works. The same goes for the ones that change the engine for everybody, such as `enable_logging`.
- On Linux the body of a request has at most 4 MiB, room for a list of some 20,000 files.
- On Linux the memory limit covers the whole process, not only the wasm memory. Node with DuckDB takes about 360 MiB before the first query, so
  `deploy/kustomization.yaml` gives the pod 768 MiB. The 384 MiB of `deploy/base/query.yaml` are for the wasm memory in a browser.
- An `ENUM` in a result has to be cast to `VARCHAR`, and in an Arrow answer an `INTERVAL` too.

## Run it on Linux

```sh
node images/query/build.ts build/query
cp node_modules/@duckdb/duckdb-wasm/dist/duckdb-eh.wasm build/query/duckdb.wasm
S3_ENDPOINT=http://localhost:9000 PORT=8080 node images/query/node.ts build/query
```

The folder of `npm run build` does not serve here, because it splits files above 20 MiB for static hosts.

Tests: `node --test images/query/test/*.test.ts` (Go builds the store and the tables that they read).
