# payments-cluster

[Português](README.pt-BR.md)

A payments platform that runs in a browser tab. The services are real programs: Go compiled to WebAssembly, the official NATS server,
PostgreSQL, a fraud model in Python, a data lake in Apache Iceberg and DuckDB to query it. Each one runs in its own process, and they
talk to each other over a network.

A payment enters through an HTTP API, gets a risk score, moves money between accounts and ends up in a Parquet file. One trace follows it
the whole way.

```mermaid
flowchart LR
  client([HTTP client]) -->|POST /v1/payments| api[payments-api]
  api -->|SQL| pg[(PostgreSQL)]
  pg --> relay[outbox-relay]
  relay --> nats{{NATS JetStream}}
  nats <--> antifraud[antifraud]
  nats <--> processor[processor]
  nats <--> ledger[ledger]
  processor -->|SQL| pg
  ledger -->|SQL| pg
  pg --> cdc[cdc]
  cdc --> nats
  nats --> writer[lake-writer]
  writer -->|Parquet, Iceberg| store[(object-store)]
  query[query, DuckDB] --> store
```

## What is in it

| Part | What does it | Where |
|---|---|---|
| Services | Go 1.27, pgx, nats.go | [`internal/`](internal) |
| Queue | the official `nats-server` 2.15 with JetStream, on a disk that survives a crash (a power cut may lose the last quarter of a second) | [`cmd/broker`](cmd/broker) |
| Queue on several devices | the same server with one copy of every message per page, over any channel the page brings | [`cmd/broker/cluster.go`](cmd/broker/cluster.go), [`docs/members.md`](docs/members.md) |
| Database | PostgreSQL 19 as built by PGlite, behind a pooler that speaks the Postgres protocol | [`images/postgres`](images/postgres) |
| Fraud model | CPython 3.14 (Pyodide) and nats-py | [`services/antifraud`](services/antifraud) |
| Change data capture | triggers that write the change log in the same transaction | [`internal/cdc`](internal/cdc) |
| Lake | Iceberg v2 tables, Parquet files, bronze, silver and gold, compaction and expiry of old snapshots | [`internal/lake`](internal/lake), [`lake/models`](lake/models) |
| SQL over the lake | DuckDB 1.5 with its Iceberg extension | [`images/query`](images/query) |
| Traces, metrics and logs | the OpenTelemetry SDK, the Prometheus query engine | [`internal/otelx`](internal/otelx), [`internal/telemetry`](internal/telemetry) |
| Orchestration | a control plane that reads Kubernetes manifests | [`internal/controlplane`](internal/controlplane), [`deploy/base`](deploy/base) |
| Browser runtime | processes, network and disks for the pods | [`runtime/`](runtime/src) |

## What a browser changes

Nothing in the cluster is simulated, and some pieces had to be written because the usual ones do not fit in a page.

- **Kubernetes.** The manifests are `Deployment`, `Service`, `ConfigMap`, `PersistentVolumeClaim` and `HorizontalPodAutoscaler`. The program
  that carries them out is a control plane written for this project. It does rollouts, probes, scaling and scale to zero. A field that it does
  not support is an error, never ignored.
- **Processes.** A pod is a Web Worker with its own memory. The memory limit of a WebAssembly pod is enforced: one that goes over it is
  `OOMKilled`. There is no CPU limit, because a page cannot enforce one.
- **Network.** Bytes go from pod to pod through message channels, with flow control and resets. On top of it run the ordinary HTTP, NATS and
  Postgres protocols. Killing a pod cuts its connections.
- **Nodes.** The cluster starts with one node, the tab. Another browser can join as a second one and run some of the services, and when it dies
  they start again in the first. See [docs/nodes.md](docs/nodes.md).
- **Disk.** Volumes are folders in the private storage of the browser, and they survive restarts and reloads.
- **Object store and Iceberg writer.** Both are written here in Go. The tests read the tables back with PyIceberg.
- **Postgres** has a single session in the browser, so transactions wait for each other. Logical decoding does not work there, which is why
  the change log uses triggers.

## Break it on purpose

[docs/concurrency.md](docs/concurrency.md) removes one protection at a time and says what breaks, how to see it and what fixes it: lost updates,
deadlocks, double charges, repeated deliveries and an event that never leaves. Five ways to change a balance can be compared under the same load.

[docs/multiverse.md](docs/multiverse.md) plays the same day thousands of times, each with other bad luck that comes from a seed: pods that crash,
answers that get lost. It finds the day when a customer paid twice, makes it small and plays it again, step by step. Here Postgres and the queue
are doubles, and a real Postgres checks the answers of the first.

[docs/nodes.md](docs/nodes.md) puts a service in another device, such as a phone, and turns it off in the middle of the payments.

## One queue, several devices

[docs/members.md](docs/members.md) puts the same queue on three pages, each with a copy of everything. Close the one that leads, and the other two
choose a new leader in about three seconds with nothing lost. Close a second one, and the last refuses to confirm.

## Run it

You need Go 1.27 and Node 22.18 or newer.

```sh
npm ci
npm run build      # writes dist/
```

Save this as `dist/index.html`, serve `dist/` with any static file server and open the page. It sends one payment and shows the answer.

```html
<!doctype html>
<meta charset="utf-8" />
<pre id="out">Starting...</pre>
<script type="module">
  import { Cluster } from './client.js';

  const manifests = await (await fetch('manifests.yaml')).text();
  const cluster = await Cluster.start({ baseUrl: new URL('.', location.href).href, manifests });

  let res;
  do {
    await new Promise((next) => setTimeout(next, 500));
    res = await cluster.fetch('payments-api', '/readyz').catch(() => null);
    await res?.body?.cancel();
  } while (!res?.ok);

  res = await cluster.fetch('payments-api', '/v1/payments', {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'idempotency-key': crypto.randomUUID() },
    body: JSON.stringify({
      merchant_id: 'shop-001', customer_id: 'ana', amount: 2590, currency: 'BRL',
      method: 'pix', country: 'BR', device_id: 'phone-ana',
    }),
  });
  document.querySelector('#out').textContent = `${res.status} ${await res.text()}`;
</script>
```

`cluster.fetch(service, path, init)` reaches any service. Read or cancel the body of every answer, as in the example: a large one holds back
the service that sends it until then. The routes, the subjects of the queue, the schemas and the lake are described in
[docs/contracts.md](docs/contracts.md), and `dist/client.d.ts` has the types for TypeScript.

## Tests

```sh
go test -race ./...        # services, control plane, lake and telemetry, on Linux
npm run test:runtime       # the browser runtime, in Node
npm run test:wasm          # the network layer, the host and the multiverse, compiled to WebAssembly
npm run test:members       # three brokers in WebAssembly, each in a process of its own, whose leaders are killed
npm run test:images        # after npm run build: Postgres, DuckDB and the fraud model, in Node and in Chromium
npm run test:browser       # after npm run build: pods, crashes, volumes, a payment and a second device that dies, in Chromium

cd services/antifraud      # the fraud service, with Python 3.14
pip install --require-hashes -r requirements.txt
python -m unittest
```

The Go tests of the payment path start a real NATS and a real Postgres, kill services in the middle of the work and check that the money still
adds up. They need the Postgres binaries on the machine and are skipped without them.

## Not done yet

The manifests are written to apply to a real Kubernetes as well, with `kubectl apply -k deploy`, in a namespace of its own. The
container images for it are not published yet.

The HTTP APIs have no authentication. In a browser only the page reaches them. On a network they belong behind a gateway: see
[docs/contracts.md](docs/contracts.md#payments-api-payments-api8080).

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) has the rules and the checks, and [SECURITY.md](SECURITY.md) says how to report a vulnerability in private.

## License

[Apache-2.0](LICENSE). A build writes `LICENSES.txt` with every program inside the images, its version and its license.
