# postgres

PostgreSQL 19 for the browser: [PGlite](https://pglite.dev) 0.6.4 on port 5432 of the pod network. Any client that speaks the
protocol works; the services use pgx. On Linux the same manifests run the official image, and nothing here is used.

PGlite is one Postgres process in single user mode. That gives this image one session, no background processes and no way to
interrupt a query. The rest of the folder deals with those three facts.

| File | |
|---|---|
| `pooler.ts` | connections, the queue for the session, timeouts, group commit |
| `plans.ts` | keeps statements planned between transactions |
| `sql.ts` | finds the statements that cannot work behind the pooler, and those that change the schema |
| `protocol.ts` | messages of the frontend/backend protocol |
| `engine.ts` | starts Postgres and notices when it dies |
| `pgdata.ts`, `ordered.ts` | the data directory on a volume, with a real fsync |
| `maintenance.ts` | checkpoints and vacuum |
| `build.ts` | runs initdb once and ships the result (2.4 MB compressed) |

## What a client can expect

The pooler works per transaction, like PgBouncer with `pool_mode = transaction`. A client gets the session with its first message and
keeps it until no transaction is open. Then the session is reset and goes to the next client in order of arrival. The reset does what
`DISCARD ALL` does, except that statements the pooler keeps for itself stay planned.

**Transactions run one at a time.** They never wait for a lock, never deadlock and are serializable at any isolation level. This is
stricter than a normal server, so code that works here may still need its locks and retries there. Between two transactions everything
can happen: reading in one and writing in another loses updates, which `test/browser.test.ts` shows.

A plain `BEGIN`, with modes or followed by `SET LOCAL` of a setting of the application, is answered at once and reaches Postgres with the
first statement. So a client that opens a transaction and then thinks blocks nobody yet, and `now()` is the time of that first statement.

Kept for each client: the startup parameters, including `application_name` and `options`. Everything else ends with the transaction.

Refused with `0A000` before anything runs, because it would only look like it works:

- `LISTEN`, `PREPARE`, prepared statements with a name (pgx: `QueryExecModeExec`)
- `COPY ... FROM STDIN`: PGlite cannot wait for the network in the middle of a statement. Use `insert ... select from unnest($1, $2)`
- outside a transaction, as the last statement: `SET`, `CREATE TEMP`, `DECLARE ... WITH HOLD`, `pg_advisory_lock`

Inside a transaction the last group works. A statement built at run time (`EXECUTE` in a function) is not inspected; it fails or loses its
effect at the reset, without harm to other clients.

| Situation | Answer |
|---|---|
| too many connections (`MAX_CLIENTS`, 200) | `53300`, connection closed |
| too many clients in the queue (`MAX_WAITING`, 100) | `53300`, the connection stays |
| idle in a transaction after its first statement (`IDLE_IN_TRANSACTION_MS`, 5000) | rollback, `25P03`, connection closed |
| long transaction (`TRANSACTION_MS`, 30000), checked between statements | rollback, `25P04`, connection closed |
| client gone in a transaction | rollback |
| startup parameter that is not valid anymore, such as a role that was dropped | its error, connection closed |
| message or batch too big (`MAX_MESSAGE_BYTES`, 32 MiB) | `08P01` or `54000`, connection closed |
| PL/pgSQL that calls itself some 100 times, a sum of some 500 terms | `54001` |
| cancel request for a client in the queue | `57014` |
| cancel request for a query that runs | nothing: it cannot be interrupted, and `statement_timeout` does not fire either |
| Postgres died | `57P02` to everybody, the pod ends and starts again |

An answer is held whole in memory until the client has read it, because nothing leaves before a statement ends. Read large results in pages.

The limit for recursion is that low because the stack of a worker is small. Postgres measures only a part of it, so what goes thousands of
levels deep can still kill it instead of failing: an expression, `union all`, JSON, or a function in SQL that calls itself without end.

There is no authentication: the network of the cluster exists only inside one page. The only user and database is `postgres`.

## Kept statements

Clients can only use the unnamed statement here, so Postgres would parse and plan the same few texts for every payment, which takes
longer than running them. The pooler gives the first `Parse` of a text a name of its own and reuses it for all clients with the same startup
parameters, up to 150 texts. Clients see no difference: the answers are the ones they would get without it.

A text above 16 KiB is not kept, because it would hold memory forever, nor one with a literal like `'today'`, which Postgres turns into a
date when it reads the text.

A transaction that changes the schema, or does anything the pooler does not know to be harmless, drops all of them. One case is
visible: when a function called by a `SELECT` changes the columns of a table, the next `select *` from it can fail once with `0A000`
`cached plan must not change result type`, as with prepared statements anywhere. After a function that runs `DEALLOCATE ALL` it can be `26000`.

## Durability

With a volume, an answer to a commit leaves only after an fsync of the log that ended on the device, through `flush()` of an OPFS access
handle. Clients that commit while others wait share one fsync. When it fails, for example because the disk is full, those commits are not
acknowledged: the clients get `57P02`, and the next pod recovers from the log.

The tests stop the disk at many points of a workload, start Postgres from what a kill or a power cut would have left, and look for every
acknowledged transaction.

`ordered.ts` stores the data before the journal that describes it, so a power cut of the machine leaves no page that Postgres would
find damaged. That case is tested with a simulated disk, not with a real one.

A pod that is asked to stop fails `/readyz`, lets the transactions in line finish, closes the connections with `57P01`, writes a
checkpoint and ends with 0. Nothing depends on it: a killed pod only needs a longer next start, to read the log.

The `opfs-ahp` filesystem of PGlite is not used. It rewrites its own state file in place about once per minute, and a kill between the
truncate and the write loses the whole database without an error.

Without a volume everything is in memory and ends with the pod. The log says so at the start.

## Maintenance

A single user Postgres never checkpoints by itself, and its log would grow until the disk is full. The pod asks for a checkpoint after
16 MiB of log (`CHECKPOINT_WAL_BYTES`), and every 30 s (`VACUUM_INTERVAL_MS`) vacuums and analyzes the tables that pass the thresholds
of autovacuum. Both wait in the queue like any client. A table where that fails shows up in the log each time, and the others go on.

## HTTP on 8080

`/healthz`, `/readyz` (503 while starting and stopping) and `/metrics.json`: connections, queue, who has the session, transactions, forced rollbacks,
refusals, time waiting and working, flushes, checkpoints and memory. A long query delays these answers too, because it blocks the only thread.

## Tests

```sh
node --test images/postgres/test/pooler.test.ts images/postgres/test/maintenance.test.ts   # real PGlite, raw protocol
CRASH_POINTS=60 CRASH_SEED=7 node --test images/postgres/test/crash.test.ts                # kills and power cuts
node --test images/postgres/test/browser.test.ts                                           # Chromium, pgx compiled to wasm
```
