# Contracts

Everything two parts of the system must agree on. Change this file and the code together.

## Ground rules

- **Nothing is simulated.** If something cannot run in a browser, say so in the docs; never fake output.
- One source for browser and Linux. Go services use `internal/platform` for the network and know nothing about the browser.
- Delivery is at least once. Every consumer is idempotent.
- Money is `bigint` in minor units (cents) plus a currency code. Never a float.
- No reference to any website that embeds this project. This repository stands alone.
- English in code, comments, commits and logs. Comments say why, not what. No emoji.

## Processes

| Pod | Image | Command | Port | Notes |
|---|---|---|---|---|
| `nats` | `broker.wasm` | | 4222, 8080 | official NATS server, JetStream, volume `/data` |
| `postgres` | JS (PGlite) | | 5432 | one session behind a pooler in transaction mode |
| `control-plane` | `payments-cluster.wasm` | `control-plane` | 8080 | started by the kernel, starts everything else |
| `telemetry` | `telemetry.wasm` | | 4318, 8080 | OTLP in, PromQL and trace queries out |
| `payments-api` | `payments-cluster.wasm` | `payments-api` | 8080 | HTTP entry |
| `outbox-relay` | `payments-cluster.wasm` | `outbox-relay` | 8080 | outbox to queue |
| `antifraud` | Python (Pyodide) | | 8080 | nats-py over the pod network |
| `processor` | `payments-cluster.wasm` | `processor` | 8080 | payment state machine |
| `ledger` | `payments-cluster.wasm` | `ledger` | 8080 | double entry bookkeeping |
| `cdc` | `payments-cluster.wasm` | `cdc` | 8080 | change log to queue |
| `object-store` | `payments-cluster.wasm` | `object-store` | 8080 | S3 subset, volume `/data` |
| `lake-writer` | `lake-writer.wasm` | | 8080 | CDC and files to Iceberg |
| `query` | JS (DuckDB) | | 8080 | SQL over the lake |

Every Go service is `service.Register("<name>", run)` in its own package under `internal/`, blank-imported by
`cmd/payments-cluster/services.go` (one import line per service). Every pod serves `/healthz` and `/readyz` on 8080.

Configuration comes from environment variables: `POD_NAME`, `NATS_URL`, `DATABASE_URL`, `OTLP_ENDPOINT`, `OTEL_SDK_DISABLED`,
`SERVICE_VERSION`, plus what each service documents at the top of its package.

## Browser runtime (`runtime/`)

The **kernel** runs in its own dedicated worker. Each pod is a nested worker. The page holds only a thin client.

### Inside a pod: `globalThis.podnet`

```ts
interface PodNet {
  dial(service: string, port: number): Promise<PodConn>;           // rejects with Error when no pod is ready
  listen(port: number, onconn: (c: PodConn, from: string) => void): undefined | string;  // string = error text
  unlisten(port: number): void;
}
interface PodConn {
  bind(ondata: (b: Uint8Array) => void, oncredit: (n: number) => void, onclose: (reset: boolean) => void): void;
  send(b: Uint8Array): void;      // takes ownership, transfers the buffer
  credit(n: number): void;        // the receiver consumed n bytes
  close(): void;                  // after this no callback fires
}
```

- Data that arrives before `bind` is queued by the shim.
- Each end keeps at most 1 MiB in flight (`window` in `internal/platform/net_js.go`). JS pods follow the same rule.
- `dial("<pod-name>.pod", port)` reaches one pod even when it is not ready. Any other name is a service: round robin over its endpoints.
- After the handshake bytes go straight from pod to pod through a `MessageChannel`. The kernel does not see them.
- When a pod dies, the kernel resets every connection it had: the peer gets `onclose(true)`.

### Images

`npm run build` writes `dist/`: `kernel.js`, `client.js`, `images/<name>.wasm` split in parts of at most 20 MiB with a manifest
(`images/index.json`: size, sha256, parts), and `images/<name>/index.js` for JavaScript images. A JavaScript image lives in
`images/<name>/` and exports `run: JsPodMain` (`runtime/src/types.ts`). It may import from `runtime/src/` (HTTP server and client
over `PodConn` are in `runtime/src/http.ts`).

### Kernel host API (only the `control-plane` pod gets `globalThis.podhost`)

```ts
interface PodHost {
  create(spec: string): Promise<void>;       // JSON PodSpec
  kill(pod: string): void;                   // immediate, like SIGKILL
  endpoints(service: string, pods: string): void;   // JSON string[]: ready pods of the service
  watch(cb: (event: string) => void): void;  // JSON PodEvent
}
type PodSpec = { name: string; image: string; args: string[]; env: Record<string, string>;
                 memoryMiB: number; volume?: { name: string; path: string }; labels: Record<string, string> };
type PodEvent = { pod: string; type: 'started' | 'exited' | 'log' | 'usage'; at: number;
                  code?: number; reason?: 'Completed' | 'Error' | 'OOMKilled' | 'Killed';
                  stream?: 'stdout' | 'stderr'; line?: string; memoryBytes?: number };
```

`memoryMiB` is enforced by the engine: the kernel rewrites the maximum of the wasm memory section before compiling
(one compiled module per image and limit, shared by all pods).

### Page client

```ts
class Cluster extends EventTarget {
  static start(opts: { baseUrl: string; manifests: string }): Promise<Cluster>;
  fetch(service: string, path: string, init?: RequestInit): Promise<Response>;  // real HTTP/1.1 over the pod network
  kill(pod: string): Promise<void>;
  stop(): Promise<void>;
}
```

Volumes are directories in OPFS, one per claim, and survive pod restarts and page reloads.

## Control plane API (`control-plane:8080`)

| Route | |
|---|---|
| `GET /api/deployments`, `GET /api/deployments/{name}` | desired and observed state |
| `PUT /api/manifests` | body is YAML with many documents; applies all or nothing |
| `PUT /api/deployments/{name}/scale` | `{"replicas": 3}` |
| `GET /api/pods`, `DELETE /api/pods/{name}`, `GET /api/pods/{name}/logs` | |
| `GET /api/events?follow=1` | newline-delimited JSON |

Manifests are a subset of Kubernetes: `apps/v1 Deployment`, `v1 Service`, `v1 ConfigMap`, `v1 PersistentVolumeClaim`,
`autoscaling/v2 HorizontalPodAutoscaler` with one external metric (`nats_consumer_pending`). An unsupported field is an error, never ignored.
The same files must apply to a real k3s, so browser-only choices go in annotations `cluster.browser/*`.

## Queue

Envelope: the payload is JSON; the id is in `Nats-Msg-Id`; the trace is in `traceparent`. Streams are declared in `internal/natsx`.

| Subject | Producer | Consumer (durable name) | Payload |
|---|---|---|---|
| `payments.requested` | outbox-relay | antifraud (`antifraud`) | `PaymentRequested` |
| `payments.scored` | antifraud | processor (`processor`) | `PaymentScored` |
| `payments.approved`, `payments.declined` | outbox-relay | ledger (`ledger`), approved only | `PaymentDecided` |
| `ledger.posted`, `ledger.rejected` | outbox-relay | processor (`processor-ledger`) | `LedgerResult` |
| `payments.settled`, `payments.failed` | outbox-relay | nobody yet | `PaymentDecided` |
| `cdc.<schema>.<table>` | cdc | lake-writer (`lake-bronze`) | `Change` |
| `dlq.<consumer>.<subject>` | natsx | replay API | original payload plus `X-Dead-*` headers |

```ts
type PaymentRequested = { payment_id: string; merchant_id: string; customer_id: string; amount: number; currency: string;
                          method: 'card' | 'pix' | 'boleto'; country: string; device_id: string; created_at: string };
type PaymentScored    = { payment_id: string; score: number /* 0..1 */; decision: 'approve' | 'decline'; reasons: string[]; model: string };
type PaymentDecided   = { payment_id: string; merchant_id: string; customer_id: string; amount: number; currency: string; status: string; reason?: string };
type LedgerResult     = { payment_id: string; transfer_id?: string; status: 'posted' | 'rejected'; reason?: string };
type Change = { op: 'c' | 'u' | 'd' | 'r'; before: object | null; after: object | null;       // Debezium names
                source: { schema: string; table: string; txid: string; lsn: number /* change_log.pos */ }; ts_ms: number };
```

Message ids: `<event id from outbox>`; for `payments.scored` it is `scored:<payment_id>`; for CDC it is `cdc:<pos>`.

## Postgres

Schemas are owned by one service, but share one database. Migrations are in `db/migrations/NNNN_name.sql`, applied in order by
the `migrate` service command under an advisory lock.

- `payments`: `payments`, `outbox`, `idempotency_keys` (owner: payments).
- `ledger`: `accounts`, `transfers`, `entries`, `outbox` (owner: ledger).
- `cdc`: `change_log`, `offsets` (owner: cdc). Triggers record changes in the same transaction. Logical decoding is not used
  because reading a slot kills the session in PGlite 0.6.3; the reader advances only past the oldest running transaction.

The browser has a single Postgres session. Transactions must be short, never wait on the network inside one, and never rely on
`LISTEN`, session settings, named prepared statements or temporary tables.

## Lake

- Iceberg v2 tables in `s3://lake/<namespace>/<table>`, namespaces `bronze`, `silver`, `gold`, on the object store.
- The writer stores the last stream sequence of each batch in the snapshot summary (`cluster.nats.sequence`) in the same commit,
  so replays after a crash are skipped.
- Object store API: `PUT` (with `If-None-Match: *` and `If-Match`), `GET` with `Range`, `HEAD`, `DELETE`, `ListObjectsV2`. Path style.

## Telemetry

- OTLP/HTTP protobuf to `telemetry:4318`. Semantic conventions of OpenTelemetry for names.
- Query API: `/api/v1/query`, `/api/v1/query_range`, `/api/v1/series`, `/api/v1/labels` compatible with Prometheus;
  `/api/traces/{trace_id}` and `/api/traces?service=&min_duration_ms=&error=&limit=`; `/api/logs?trace_id=&service=&limit=`.
- `code.function.name`, `code.file.path` and `code.line.number` on the spans written by hand, so a span opens its source.
