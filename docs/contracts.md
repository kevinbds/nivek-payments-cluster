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
| `nats` | `broker.wasm` | | 4222, 8080 | official NATS server, JetStream, volume `/data`. With `NATS_MEMBERS` it is one of several, on port 6222 |
| `postgres` | JS (PGlite) | | 5432, 8080 | one session behind a pooler in transaction mode, volume `/data` |
| `control-plane` | `payments-cluster.wasm` | `control-plane` | 8080 | started by the kernel, starts everything else |
| `telemetry` | `telemetry.wasm` | | 4318, 8080 | OTLP in, PromQL and trace queries out |
| `migrate` | `payments-cluster.wasm` | `migrate` | 8080 | one replica; ready after the last migration, then idle |
| `payments-api` | `payments-cluster.wasm` | `payments-api` | 8080 | HTTP entry |
| `outbox-relay` | `payments-cluster.wasm` | `outbox-relay` | 8080 | outbox to queue |
| `antifraud` | Python (Pyodide) | | 8080 | nats-py over the pod network |
| `processor` | `payments-cluster.wasm` | `processor` | 8080 | payment state machine |
| `ledger` | `payments-cluster.wasm` | `ledger` | 8080 | double entry bookkeeping |
| `loadgen` | `payments-cluster.wasm` | `loadgen` | 8080 | sends payments over HTTP like any client, stopped until asked |
| `cdc` | `payments-cluster.wasm` | `cdc` | 8080 | change log to queue |
| `object-store` | `payments-cluster.wasm` | `object-store` | 8080 | S3 subset, volume `/data` |
| `lake-writer` | `lake-writer.wasm` | | 8080 | CDC to Iceberg, silver and gold |
| `query` | JS (DuckDB) | | 8080 | SQL over the lake |

Every Go service is `service.Register("<name>", run)` in its own package under `internal/`, blank-imported by
`cmd/payments-cluster/services.go` (one import line per service). `broker`, `telemetry` and `lake-writer` are programs of their own under
`cmd/`, because their libraries would make the image of all the others larger. Every pod serves `/healthz` and `/readyz` on 8080. The stock
images of a real Kubernetes do not all have them, so manifests probe `/healthz` for `nats` and the TCP port for `postgres`.

A service that uses the database is not ready, and does not consume, until the schema is at least the one it was built with
(`migrate.Wait`). At least, not equal: an old pod keeps working during a rollout.

**Stopping.** The control plane takes the pod out of the endpoints, then asks it to stop: SIGTERM on Linux, `globalThis.onpodstop`
in the browser, both through `platform.StopContext`. From then on `/readyz` fails, consumers take no new message, handlers finish
under their own deadline and requests in progress get ten seconds. Then telemetry is flushed and the process exits with 0. After the
grace period the pod is killed. Nothing may depend on this: a pod can always die without notice.

Configuration comes from environment variables: `POD_NAME`, `NATS_URL`, `DATABASE_URL`, `OTLP_ENDPOINT`, `OTEL_SDK_DISABLED`,
`SERVICE_VERSION`, `SHUTDOWN_DELAY`, plus what each service documents where it starts. A number or a duration that is not valid ends the
service with an error that names the variable.

## Browser runtime (`runtime/`)

The **kernel** runs in its own dedicated worker. Each pod is a nested worker. The page holds only a thin client. Another device can join and run
pods too: [nodes.md](nodes.md) explains when and why, and this page has what both sides must agree on.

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
  closeWrite(): void;             // half close: no more data from this side, reading continues
  close(): void;                  // after this no callback fires
}
```

- Data that arrives before `bind` is queued by the shim.
- Each end keeps at most 1 MiB in flight (`window` in `internal/platform/net_js.go`). JS pods follow the same rule. A reader gives
  back all the credit in the end, but may do it in larger steps than it received. `send` never takes an empty array.
- `onclose(false)` is the end of the stream: the peer called `closeWrite` or `close` and all its data was delivered.
- `onclose(true)` is a reset: the peer died, closed without reading everything, or was already closed when this side sent more. It
  comes after the data that had arrived, and nothing comes after it. Writes then fail; they never wait for a peer that is gone.
- `dial("<pod-name>.pod", port)` reaches one pod even when it is not ready. Any other name is a service: round robin over its endpoints.
  `dial` always settles, also when the target pod is busy or dies during the handshake.
- After the handshake bytes go straight from pod to pod through a `MessageChannel`. The kernel does not see them.

### Images

`npm run build` writes `dist/`: `kernel.js`, `client.js`, `member.js`, `images/<name>.wasm` split in parts of at most 20 MiB with a manifest
(`images/index.json`: size, sha256, parts), and `images/<name>/index.js` for JavaScript images. A JavaScript image lives in
`images/<name>/` and exports `run: JsPodMain` (`runtime/src/types.ts`). It may import from `runtime/src/` (HTTP server and client
over `PodConn` are in `runtime/src/http.ts`).

### Kernel host API (only the `control-plane` pod gets `globalThis.podhost`)

```ts
interface PodHost {
  create(spec: string): Promise<void>;       // JSON PodSpec
  stop(pod: string, graceMs: number): void;  // like SIGTERM, then kill after the grace period
  kill(pod: string): void;                   // immediate, like SIGKILL
  endpoints(service: string, pods: string): void;   // JSON string[]: ready pods of the service
  watch(cb: (event: string) => void): void;  // JSON PodEvent or NodeEvent; starts with one 'joined' per node and one 'started' per running pod
}
type PodSpec = { name: string; image: string; args: string[]; env: Record<string, string>;
                 memoryMiB: number; volume?: { name: string; path: string }; labels: Record<string, string>;
                 node?: string;          // a device that joined; missing means this browser
                 egress?: string[] };    // "service:port": all that it may dial. Missing: no limit here, nothing on another device
type PodEvent = { pod: string; type: 'started' | 'exited' | 'log' | 'usage'; at: number;
                  code?: number; reason?: 'Completed' | 'Error' | 'OOMKilled' | 'Killed' | 'NodeLost';
                  stream?: 'stdout' | 'stderr'; line?: string; memoryBytes?: number };
type NodeEvent = { node: string; type: 'joined' | 'alive' | 'left'; at: number;
                   labels?: Record<string, string>; memoryMiB?: number; reason?: string };   // the reason why it left
```

`alive` comes at most twice a second while anything arrives from the device, and at least once a second while it is well. `left` comes before the
`NodeLost` of its pods, so that nobody starts them again on a node that is gone.

`memoryMiB` is enforced by the engine. The kernel turns the memory of a Go image into an import, compiles each image once, and
gives every pod a memory with its own maximum. In JavaScript images the limit applies to each wasm memory, not to the JavaScript
heap, which no page can limit. PGlite answers with an SQL error when its memory ends, so `OOMKilled` may never appear there.

### Page client

```ts
class Cluster extends EventTarget {
  static start(opts: { baseUrl: string; manifests: string;        // baseUrl on the origin of the page; empty manifests keep the saved state
                       controlPlane?: Partial<PodSpec>; onpod?: (e: PodEvent) => void;
                       signal?: AbortSignal }): Promise<Cluster>;             // the signal gives up a start that did not resolve yet
  fetch(service: string, path: string, init?: RequestInit): Promise<Response>;  // real HTTP/1.1 over the pod network
  kill(pod: string): Promise<void>;
  join(node: string, channel: MessagePort, labels?: Record<string, string>): Promise<void>;
  remove(node: string): Promise<void>;
  stop(graceMs?: number): Promise<void>;                                      // 5000 when left out
}
class Kubelet extends EventTarget {                                           // on the device that joins
  static start(opts: { baseUrl: string; channel: MessagePort; memoryMiB: number; images: string[];
                       onpod?: (e: PodEvent) => void }): Promise<Kubelet>;
  readonly pods: string[];
  stop(): void;                                                               // says goodbye
  unplug(): void;                                                             // does not
}
```

- `pod` is a `CustomEvent` whose `detail` is a `PodEvent`, the same that `onpod` receives. `error` is an `ErrorEvent`: the kernel
  worker broke, and nothing else announces it.
- `fetch` goes to port 8080 of the service. Another port is part of the name: `fetch('telemetry:4318', ...)`. It uses `method`, `headers`, `body` and `signal` of its `init` and ignores the rest. It never follows a redirect. A `ReadableStream`
  and a `Blob` are sent as they are read. Read or cancel the body of every answer: a large one holds back the pod that sends it until then.
- `stop` ends the control plane, then the pods without a volume, then the others. Each of the three groups has `graceMs` to end by itself.
- `node` is a `CustomEvent` whose `detail` is a `NodeEvent`. `join` resolves when the device introduced itself and rejects when it does not in
  15 seconds. The names `local` and `page` are taken. `end` of a `Kubelet` is a `CustomEvent` with the reason, and comes once.
- The types are in `client.d.ts`, next to `client.js`. `multiverse.js`, in the same folder, needs no cluster: see [multiverse.md](multiverse.md).

### A broker shared by several pages

```ts
class Member {
  static start(opts: { baseUrl: string; name: string; members: string[]; volume: string;   // members: the same list on every page
                       memoryMiB?: number; env?: Record<string, string>;
                       onpod?: (e: PodEvent) => void; signal?: AbortSignal }): Promise<Member>;
  link(to: string, send: (bytes: Uint8Array) => void): { receive(bytes: Uint8Array): void; close(): void };
  request(subject: string, body?: Uint8Array | string, opts?: { headers?: Record<string, string>; timeoutMs?: number }): Promise<Reply>;
  requestMany(...): Promise<Reply[]>;       // the same arguments, for an answer in many messages
  fetch(path: string): Promise<Response>;   // the monitoring endpoints of the server
  ended: Promise<void>;
  kill(): void;
  stop(graceMs?: number): Promise<void>;
}
```

It is in `member.js`, with no kernel and no control plane. [members.md](members.md) says what the channel must do and what each answer means.
A member and a whole cluster may run in the same browser, because their volumes have different names.

### Between two devices

One channel carries everything, as frames of at most 64 KiB: a byte with the kind, a big-endian `uint32` with the connection, and the rest.

| Kind | Body |
|---|---|
| 0 control | JSON. `hello`, `welcome`, `goodbye`, `alive`, and what the kernel and a pod say to each other (`boot`, `created`, `dial`, ...) with the `pod` it is about |
| 1 data | at most 32 KiB of a connection |
| 2 credit | `uint32`, the bytes that the receiver consumed |
| 3 accepted, 4 fin, 5 close | none |
| 6 refused | the reason, as text |

`hello` has the version of this protocol, the build, and the memory on offer. Another protocol is refused. Images are compared one by one, by their
hashes, when a pod is sent. A connection keeps its window of 1 MiB across the channel, and a side that sends more than it has credit for broke the
rules. So did one with more than 128 connections, or with a frame that makes no sense. That ends the node.

Volumes live in OPFS, one directory per claim, and survive pod restarts and page reloads. A volume has one writer: a second pod waits
for it and then fails with a clear message. The same is true for the whole cluster, which runs in one tab at a time.

Volumes also outlive releases. Payloads only gain optional fields, migrations only move forward, and a new release reads the volumes
of the old one. `nats`, `postgres` and `object-store` refer to each other's data, so a reset clears all of them together.

## Payments API (`payments-api:8080`)

| Route | |
|---|---|
| `POST /v1/payments` | needs `Idempotency-Key`; answers 202 as soon as the payment and its event are committed, also with the queue down |
| `GET /v1/payments`, `GET /v1/payments/{id}` | the second includes the history, with the trace of each step |
| `POST /v1/payments:import`, `GET /v1/imports/{id}`, `GET /v1/imports/{id}/errors` | a file of any size, read as a stream; the same key resumes it |
| `GET /v1/accounts`, `GET /v1/invariants` | balances, and whether the money adds up |
| `GET /v1/dead-letters`, `POST /v1/dead-letters/{seq}/replay` | 404 when it is gone, 422 when it cannot be replayed |

**There is no authentication.** Whoever reaches the port can read every payment and balance and replay dead letters, `merchant_id` is what the
request says, and all callers share one space of idempotency keys. In a browser only the page can connect. Anywhere else, put a gateway in front
that authenticates and lets only the payment and import routes through.

An import is `text/csv` with a header line, or one JSON object per line (`application/x-ndjson`, `application/jsonl` or
`application/x-jsonlines`), with the fields of `POST /v1/payments`.

An idempotency key lives as long as its payment. A row of an import without its own `idempotency_key` takes `<import>:<line>`, so do not use that
form for other payments. One request reads an import at a time: another one with the same key gets 409, and an upload that sends nothing for a
minute ends with 408 and can be continued.

An error is a problem (RFC 9457) with the media type `application/problem+json`. Programs decide by `type`, which ends in the kind; `detail` is for
people. `errors` is there when fields are wrong:

```json
{
  "type": "urn:payments-cluster:problem:invalid-payment", "title": "Bad Request", "status": 400, "detail": "Some fields are not valid.",
  "instance": "/v1/payments", "errors": [{ "field": "amount", "detail": "must be a whole number of minor units between 1 and 1000000000000" }]
}
```

`loadgen:8080` has `GET` and `PUT /v1/load`, and the same errors. The switches that turn a protection off (`LEDGER_STRATEGY`, `LAB_DISABLE_IDEMPOTENCY`,
`LAB_DISABLE_DEDUP`, `LAB_DISABLE_OUTBOX`, `LAB_SHUFFLE_LOCKS`) are explained in [concurrency.md](concurrency.md).

## Control plane API (`control-plane:8080`)

| Route | |
|---|---|
| `GET /api/cluster` | memory of all nodes (budget, reserved, used), and how many pods and nodes are ready |
| `GET /api/nodes` | each with `status` (`Ready`, `NotReady`) and `since`, `labels`, `taints`, `joinedAt`, `heardAt` and `memory` |
| `GET /api/deployments`, `GET /api/deployments/{name}` | desired and observed state |
| `PUT /api/manifests` | body is YAML with many documents; applies all or nothing. `?prune=true` removes what is not in it |
| `PUT /api/deployments/{name}/scale` | `{"replicas": 3}` |
| `POST /api/deployments/{name}/start` | wakes a deployment that sleeps when idle; repeat while it is in use |
| `GET /api/services` | |
| `GET /api/pods`, `DELETE /api/pods/{name}` | `memory.usedBytes` is missing when unknown, `node` while the pod waits for one |
| `GET /api/pods/{name}/logs?follow=&tailLines=&timestamps=` | |
| `GET /api/events?follow=1` | newline-delimited JSON |

This API has no authentication either, and it starts and ends pods. On Linux it listens on `127.0.0.1` and refuses requests to any other host
name. `LISTEN_HOST` opens it to a network: then only a firewall protects it.

Lists are `{"items": []}`. Errors are `{"error", "problems": [{"document", "object", "line", "path", "message"}]}`.

Manifests are a subset of Kubernetes: `apps/v1 Deployment`, `v1 Service`, `v1 ConfigMap`, `v1 PersistentVolumeClaim`,
`autoscaling/v2 HorizontalPodAutoscaler` with one external metric (`nats_consumer_pending`). An unsupported field is an error, never ignored.
A pod has one container and at most one volume, a Service has `targetPort` equal to `port`, and there are no CPU limits, because a page cannot
enforce them. The same files must apply to a real k3s, so browser-only choices go in annotations: `cluster.browser/image`,
`cluster.browser/scale-to-zero`, `cluster.browser/idle-seconds` and, on the pod template, `cluster.browser/egress`: the only targets that the pod
may open connections to, as `service:port` with spaces between them. What only Linux needs is in `deploy/kustomization.yaml`; the page sends
`deploy/base/*.yaml` alone. The image name is the same on both sides; on Linux it is a container with the same code. Images in Python and
JavaScript keep their logic apart from the transport, because there they use ordinary sockets.

- A rollout past its progress deadline goes back to the last revision that worked. Kubernetes only reports it. A rollback
  that misses its deadline too is only reported: the cause is then outside the revision.
- The limits of all pods of a node must fit its memory: `CLUSTER_MEMORY_MIB` (2560) here, and what a device offered there. A pod that fits nowhere
  waits.
- A pod chooses its node with `nodeSelector` and with `affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution` (`In`, `NotIn`,
  `Exists`, `DoesNotExist`). `tolerations` have the effects `NoSchedule` and `NoExecute`, and `tolerationSeconds`. `nodeName` is not supported: it
  would go around the taints.
- A Deployment with a volume has one replica, the strategy `Recreate` and no autoscaler. Anything else is refused.
- `nats_consumer_pending` is what is waiting plus what was delivered and not acked (`num_pending + num_ack_pending`). Without the
  second part the autoscaler would scale down in the middle of a failure, when messages are between attempts.

## Queue

Envelope: the payload is JSON; the id is in `Nats-Msg-Id`; the trace is in `traceparent`. Header names are case-sensitive.
Streams are declared in `internal/natsx`:

| Stream | Subjects | Kept until | When full |
|---|---|---|---|
| `PAYMENTS` | `payments.requested`, `payments.approved` | acked | refuses, the outbox waits |
| `SCORES` | `payments.scored` | acked | refuses, antifraud waits |
| `LEDGER` | `ledger.>` | acked | refuses, the outbox waits |
| `OUTCOMES` | `payments.declined`, `payments.settled`, `payments.failed` | the space ends | drops the oldest |
| `CDC` | `cdc.>` | the lake writer purges what it committed, except the last message | refuses, the change log waits |
| `DLQ` | `dlq.>` | replayed or deleted | refuses, the message stays where it was |

`outbox.wake` is in no stream: it tells the relay that there is something to send, and losing it only costs the time until the next poll.

The first three are work queues: one durable consumer per subject. A new reader of the same subject needs a stream of its own.

| Subject | Producer | Consumer (durable name) | Payload |
|---|---|---|---|
| `payments.requested` | outbox-relay | antifraud (`antifraud`) | `PaymentRequested` |
| `payments.scored` | antifraud | processor (`processor`) | `PaymentScored` |
| `payments.approved`, `payments.declined` | outbox-relay | ledger (`ledger`), approved only | `PaymentDecided` |
| `ledger.posted`, `ledger.rejected` | outbox-relay | processor (`processor-ledger`) | `LedgerResult` |
| `payments.settled`, `payments.failed` | outbox-relay | nobody yet | `PaymentDecided` |
| `cdc.<schema>.<table>` | cdc | lake-writer (`lake-bronze`) | `Change` |
| `dlq.<consumer>.<subject>` | every consumer | replay API | original payload plus `X-Dead-*` headers |

```ts
type PaymentRequested = { payment_id: string; merchant_id: string; customer_id: string; amount: number; currency: string;
                          method: 'card' | 'pix' | 'boleto'; country: string; device_id: string; created_at: string };
type PaymentScored    = { payment_id: string; score: number /* 0..1 */; decision: 'approve' | 'decline'; reasons: string[]; model: string };
type PaymentDecided   = { payment_id: string; merchant_id: string; customer_id: string; amount: number; currency: string; status: string; reason?: string };
type LedgerResult     = { payment_id: string; transfer_id?: string; status: 'posted' | 'rejected'; reason?: string };
type Change = { op: 'c' | 'u' | 'd' | 'r'; before: object | null; after: object | null;       // Debezium names
                source: { schema: string; table: string; txid: string; lsn: number /* change_log.pos */;
                         fractional?: string[] /* float and numeric columns: JSON writes 1.0 as 1 */ }; ts_ms: number };
```

A message has at most 1 MiB. An update that does not fit goes without `before`. A change that still does not fit becomes a dead letter of
`cdc` with neither `before` nor `after`, and the changes behind it go on. It has no `X-Dead-Subject`: there is nothing to replay.

Message ids: `<event id from outbox>`; for `payments.scored` it is `scored:<payment_id>`; for CDC it is `cdc:<pos>`. The broker drops a
repeated id for two minutes and may forget it when it restarts. That saves work, it does not guarantee anything: consumers are idempotent
by what is in the payload.

The broker has no `authorization`: who reaches its port can publish an approved payment, and the ledger moves the money. Real data needs
a user per service, with the password from a Secret; `NATS_URL` accepts both. On Kubernetes, `deploy/network-policy.yaml` lets only the
pods of the namespace reach the broker, the database and the object store.

### Consumers

`natsx.Consume` does all of this. A consumer in another language does the same:

- Durable, explicit ack, no delivery limit in the broker, `AckWait` 10 s. Ask for one message at a time per handler, because `AckWait`
  runs from the delivery. The handler gets nine tenths of it.
- After an error, NAK with a delay of 100 ms that doubles up to 10 s. After 20 deliveries (about two minutes), or at once for an error that
  no retry can fix, the message is dead. A message that arrives for the 21st time was never finished: the pods that tried it died, or its dead
  letter could not be written. Bury it without running it. The log of the consumer has its last error, if there was one.
- When everything fails, take messages more slowly. The backlog is safer in the stream than spending its attempts.
- A retry changes the order.

To bury: publish the payload to `dlq.<consumer>.<subject>` with the id `<consumer>:<stream>:<stream sequence>`, wait for the confirmation, then
TERM the original. Copy the headers except `Nats-*` and `X-Dead-*`, and add `X-Dead-Id` (the original id), `X-Dead-Subject`, `X-Dead-Consumer`,
`X-Dead-Reason` (one line, at most 1 KiB) and `X-Dead-Attempts`. If the publish fails, NAK with 30 s. `natsx.Bury` does the publishing part for
readers without acks.

`natsx.Replay` publishes a dead letter on its subject with the id `replay:<dlq sequence>`, keeps `X-Dead-Id`, and deletes it from `DLQ`. A handler
that needs the id reads `X-Dead-Id` first.

## Postgres

Schemas are owned by one service, but share one database. Migrations are in `db/migrations/NNNN_name.sql`, applied in order by
the `migrate` service command under an advisory lock, one transaction per file.

- `public.schema_migrations` (owner: migrate).
- `payments`: `payments`, `transitions` (each change of status, with its trace), `outbox`, `idempotency_keys`, `imports`, `import_errors`
  (owner: payments).
- `ledger`: `accounts`, `transfers`, `entries`, `outbox` (owner: ledger).
- `cdc`: `change_log`, `offsets`, `tables` (owner: cdc). Triggers record changes in the same transaction. Logical decoding is not used
  because reading a slot kills the session in PGlite 0.6.4; the reader advances only past the oldest running transaction, so changes may
  arrive out of the order of `pos`. When the queue is new, or the database went back to a backup, `cdc` copies the tables again with
  positions above all others.

`pgxx.InTx` leaves the current trace in `cluster.traceparent`, local to the transaction. The triggers store it with each change and `cdc`
publishes with it, which carries the trace from the request to the lake. A commit of the lake has links to the traces in its batch.

The browser has a single Postgres session. Transactions must be short, never wait on the network inside one, and never rely on
`LISTEN`, session settings, named prepared statements or temporary tables.

## Lake

- Iceberg v2 tables in `s3://lake/<namespace>/<table>`, namespaces `bronze`, `silver`, `gold`, on the object store.
- Changes arrive at least once and out of order. `source.lsn` (`change_log.pos`) identifies a change and orders the versions of a row: `bronze`
  may hold a change twice, `silver` keeps one, and the current version of a row is the one with the highest `source.lsn`, never the last to arrive.
- One writer reads `CDC` in order and without acks. Each commit stores in the snapshot summary the last message of the batch: its sequence
  (`cluster.nats.sequence`) and its id (`cluster.nats.message`). When every table with rows in the batch is committed, the writer purges the stream
  up to that message and keeps the message itself. If another message has that sequence by now, it purges nothing. Nobody else purges `CDC`.
- A writer that starts reads from the first message in the stream: the purge is the ack, so nothing older can be missing. In each table it skips
  up to the position, but only if the stream still has a message with that sequence and that id, or was purged past it. Otherwise the position
  counts as 0. The sequence alone proves nothing: a stream that was created again, or lost its end in a crash, gives the same numbers to other
  messages.
- Two writers may overlap for a moment. A commit requires the position that its writer started from; the one that loses drops its batch and reads
  the positions again.
- A message that is not a `Change` goes to `DLQ` and the batch goes on. Any other error stops the batch, which is read again.
- The current metadata of a table is named by a pointer object, `metadata/version-hint.text`, created with `If-None-Match: *` and replaced only
  with `If-Match`. Whoever loses the race reads the table again. Readers use the same pointer.
- `lake-writer` merges small files and drops old snapshots once a minute. `as_of` and `snapshots` reach back 10 minutes (`LAKE_SNAPSHOT_AGE`) or
  100 versions (`LAKE_SNAPSHOTS`), whichever is more, and a file stays for 3 minutes after its last snapshot is gone.
- `lake-writer` builds `silver` and `gold`: it decides what to run, sends the SQL of the models in `lake/models/` to `query`, tests the result and
  commits it. `query` only computes: it never moves a pointer.
- Object store API, path style: `PUT` (with `If-None-Match: *` and `If-Match`), `GET` with `Range`, `HEAD`, `DELETE`, `ListObjectsV2`, multipart
  upload. Anything else gets `501 NotImplemented`, also a write with metadata, tags, encryption or a `Content-Encoding`, which would be lost.
  Keys arrive untouched, also with `//` or `..`, and must be UTF-8.
- `Authorization` in the object store: with `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` set, every request needs an AWS signature version 4 made
  with them, or it gets 403. Without them the header is ignored and every client may do everything. The browser runs without: only pods of the
  same tab can connect. On Linux set them, and also in `lake-writer` and `query`. With only one of the two the store does not start.

### Query API

`query:8080`. One query runs at a time and the others wait in order. `traceparent` goes on to the object store.

`POST /v1/query` runs one `SELECT` (also `WITH`, `FROM`, `VALUES`, `DESCRIBE`, `SUMMARIZE`) in the dialect of DuckDB. Tables are `<namespace>.<name>`.

```jsonc
{
  "sql": "select status, count(*) n from bronze.payments_payments group by 1",
  "id": "tab-1",                    // optional, 1 to 100 of [A-Za-z0-9_.-]; the name to cancel it by
  "max_rows": 1000,                 // optional, up to 100000
  "timeout_ms": 30000,              // optional, up to 120000, includes the wait
  "as_of": "2026-01-31T10:00:00Z",  // optional: every table as it was at this time
  "snapshots": { "gold.daily": "4209544515885745466" }  // optional: some tables at a snapshot; wins over as_of
}
```

```jsonc
{
  "id": "tab-1",
  "columns": [{ "name": "status", "type": "VARCHAR" }, { "name": "n", "type": "BIGINT" }],
  "rows": [["captured", 500], ["declined", 500]],   // arrays, in the order of columns
  "row_count": 2,
  "truncated": false,                                // true when max_rows, or 32 MiB, cut the result
  "tables": { "bronze.payments_payments": { "snapshot_id": "4209544515885745466", "at": "2026-01-31T10:00:00.000Z" } },
  "stats": { "elapsed_ms": 64, "queued_ms": 0, "passes": 1, "requests": 0, "bytes_read": 0 }
}
```

- Values in `rows` are never rounded. Integers are numbers up to 2^53 - 1 and text beyond that (a `sum` has the type `DECIMAL(38,0)`, with the same
  rule). A decimal with a fraction is text. `DATE` is `2026-01-31`, `TIMESTAMP` is `2026-01-31T10:00:00.123456`, with a `Z` when it has a time zone
  (always UTC), `TIME` is `10:00:00`, `INTERVAL` is ISO 8601, `BLOB` is base64. Lists are arrays, structs and maps are objects. `NaN` and
  infinities are text.
- With `Accept: application/vnd.apache.arrow.stream` the body is the Arrow IPC stream, and the header `X-Query` has the rest as JSON.
  An `INTERVAL` has to be cast to `VARCHAR` there.
- `DELETE /v1/query/{id}` cancels, 204, or 404 when it is not there. A client that disconnects cancels too.
- `GET /v1/tables` gives `{"tables": [...]}`, each with `name`, `columns` (`name`, `type`, `doc`), `partitioning` (`["day(_ts)"]`), `rows`, `files`,
  `bytes`, `snapshot_id`, `updated_at`. `GET /v1/tables/{namespace}.{name}` gives one, plus `snapshots` from the newest: `id`, `at`, `operation`,
  `rows`, `files`, `bytes`. Ids of snapshots are text.
- An error is `{"error": {"code": "sql", "message": "...", "position": 7}}`. `position` is an offset in the text and only comes with a syntax error.

| Status | `code` |
| --- | --- |
| 400 | `sql` (the statement is wrong or is not a `SELECT`), `bad_request` (the rest of the request is wrong) |
| 404 | `not_found`: table, snapshot or running query. `table` has the name when the table itself does not exist |
| 409 | `cancelled` |
| 413 | `too_much_data`: more of the lake than fits in the cache (64 MiB) in one query; `out_of_memory` |
| 429 | `busy`: 8 queries are waiting |
| 502 | `object_store` |
| 503 | `starting`: scale to zero or a new pod; try again after `Retry-After` |
| 504 | `timeout` |

- `sources` in a request changes how the statement sees a table, by name: `{"snapshot": "42"}`, or `{"files": [{"path": "s3://...", "bytes": 9}]}`
  for some Parquet files instead of the table, and `"columns": {"score": "DOUBLE"}` for columns that must be there with this type. One that the
  table lacks is null. With `columns`, a table that does not exist is empty.
- `POST /v1/build` is for `lake-writer`. It writes the result of `sql` as Parquet to `folder` (`s3://lake/<namespace>/<table>/data`), with the
  columns and Iceberg ids of `field_ids` and one file per value of the expression `partition_by`. It answers `files` with `path`, `bytes`, `rows`
  and `partition`. No table has them until somebody commits them.
- `POST /v1/lineage` takes `sql` and the `columns` of every source. `columns` in the answer says for each column of the result what its value
  depends on, with the filters and keys that choose the row, and `rows` what decides which rows there are.

### Lake writer API

`lake-writer:8080`. It builds `silver` and `gold` while a `query` pod runs, up to 10 s after a change (`LAKE_MODELS_EVERY`), and catches up when
`query` wakes.

**Not built yet, or no such table?** `query` answers 404 in both cases, with the name in `error.table`. `GET /v1/models` lists every silver and gold
table that will exist, built or not, so a page decides like this:

- The name is in the list: it is not built yet, and `last` says why. Null or `waiting`: try again, because the first build comes up to 10 s after
  `query` is up. `failed`: no version has passed yet, and `last.error` says what is wrong. `blocked`: `last.error` names the table that it waits for,
  and the state of that one decides.
- The name starts with `bronze.`: such a table appears with the first change of its source, `bronze.<schema>_<table>`. Before that, nothing tells it from
  a wrong name.
- Any other name: there is no such table.

A table counts from its first version, so 200 with no rows means that there is no data: the first build also runs when there are no payments.

- `GET /v1/status`: `committed_rows` since the pod started and `position`, the last sequence of `CDC` in the lake.
- `GET /v1/models`: `{"models": [...]}` in the order in which they are built, each with `name`, `description`, `materialized` (`merge` or `table`),
  `sources`, `sql`, `tests`, `lineage` (as above, null until `query` ran once) and `last`, the last run that had something to do.
- A run has `outcome`, `full`, `at`, `took_ms`, `rows_read`, `rows_written`, `snapshot_id`, `tests` (rows that break each one) and `error`. The outcomes:
  `built`, `current` (nothing changed), `failed` (the last good version stays), `blocked` (a table it needs has a problem), `waiting` (`query` sleeps).
- `POST /v1/models/run` builds now and answers `{"runs": {"<name>": {...}}}`. `?full=true` starts from scratch, `?only=a,b` limits it. 503
  `query_asleep` when there is no `query` pod.

## Telemetry

- OTLP/HTTP protobuf to `telemetry:4318`. Semantic conventions of OpenTelemetry for names.
  A request has at most 4 MiB after decompression and 24 MiB once decoded, about 8,000 spans with nine attributes. More is 413, which senders
  do not repeat: use smaller batches.
  A metric point with more than 4 KiB of attributes is refused: `labels_too_long` in the partial success.
- Compatible with Prometheus: `/api/v1/query`, `query_range`, `query_exemplars`, `series`, `labels`, `label/{name}/values`, `metadata`, `alerts`, `rules`.
  Two requests that read series run at a time, `/api/graph` included, and each has 10 s with the wait: after that 503. An expression has at most 8 KiB.
- `/api/traces?service=&min_duration_ms=&error=&limit=` and `/api/traces/{trace_id}`, whose `linked_from` lists the traces that point to it: this is
  how a payment leads to the lake commit that stored it.
- `/api/logs?trace_id=&service=&severity=&limit=`, `/api/graph?window=` (calls between services, queues included) and
  `/api/stream?service=&trace_id=` (spans and logs as they arrive).
- The stream has one JSON object per line. Its `type` is `span` or `log`, with the data in the field of that name. `end` is the last line, with a
  `reason`: this reader was more than 1 MiB behind. At most 16 can read at the same time, and the next one gets 503. After either, connect again.
- Every consumer counts `messaging.client.consumed.messages` with `outcome` (`ack`, `retry`, `dead`) and records `messaging.process.duration` in seconds,
  in any language: the alert rules and the panels read these names. `lake-writer` reads `CDC` in batches: it counts only `dead`, and
  `lake.bronze.rows` has the rest.
- Each service that decides something about a payment writes one line in its trace, with `payment_id`: `payment received` (`payments-api`),
  `payment scored` (`antifraud`), `money moved` or `transfer refused` (`ledger`), `payment settled`, `payment declined` or `payment failed`
  (`processor`). A payment that is not traced has none: an import traces the first of each batch.
- Telemetry reads the queue from `NATS_MONITOR_URL`: `nats_consumer_pending`, `nats_stream_messages`, `nats_stream_bytes`, `nats_stream_limit_bytes`
  and `nats_stream_last_sequence`. The lag of the lake is `nats_stream_messages{stream="CDC"}`, because the writer purges what it committed.
- A full store drops the oldest ordinary data first. Errors, slow traces and linked traces stay longer.
- `code.function.name`, `code.file.path` and `code.line.number` on the spans written by hand, so a span opens its source.
