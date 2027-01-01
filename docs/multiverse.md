# Multiverse

The [concurrency lab](concurrency.md) needs luck: a race shows when a pod dies at the right moment, and the next run is another run. Here the
same services run in a world without luck. The clock, the random numbers, the order of the pods and every failure come from one seed. So a day
at the coffee shop can be played ten thousand times, each with other bad luck, and the day when Ana paid twice can be played again.

## How it works

`internal/multiverse` runs `payments-api`, `outbox-relay`, `processor` and two replicas of `ledger` in one process, in a
[`testing/synctest`](https://pkg.go.dev/testing/synctest) bubble. Each trip to the database, to the queue or to the customer stops at a gate,
and a scheduler opens one gate at a time. This is a universe:

| Part | What it is |
|---|---|
| `seed` | decides every random number, and which pod goes first when several can |
| `orders` | one to three purchases of Ana, who starts with R$ 100.00. All of them want the same balance |
| `faults` | one to six, each at one step: `swap` lets another pod go first, `crash` kills the pod, `lose` does the work and drops the answer, `pause` freezes the pod for some seconds |

After each step it looks at the money. An order that was paid twice, a balance that is not the sum of its entries, or a payment that stopped
with nothing left to move it ends the universe with a violation. Then `Shrink` takes orders and faults away while the same thing still goes
wrong. Of a history with three purchases and five faults, one purchase and one fault usually remain.

## What is real, and what is a double

Real, the same source that the images are built from: the services, the strategies of `ledger`, the outbox, the consumers, `pgx` and the
migrations.

| Double | What it does | What keeps it honest |
|---|---|---|
| Postgres | speaks the protocol, and knows each statement of the services by its text | a real Postgres answers the same bytes and every answer is compared: `TestMirror` on Linux, `check` in the browser. A statement that it does not know stops the universe with an error |
| JetStream | work queues, redelivery, the duplicate window of two minutes | it takes the subjects and the limits from the code that declares the real streams. No real broker checks it |
| The fraud model | approves everything | |
| The customer | sends the order again with the same key until an answer arrives | |

**No failures in ten thousand universes means just that.** It is a search, not a proof: it covers these services, these orders and these
faults, one trip at a time. `serializable` is not part of it, and neither are change data capture and the lake. By default everybody shares one
session of Postgres, as in the browser. The tests in Go also play with many sessions, as on Linux.

## Use it in a page

`npm run build` writes `dist/multiverse.js`. It needs no cluster and no special headers, and it downloads one program:

```js
import { Multiverse } from './multiverse.js';

const multiverse = await Multiverse.open({ baseUrl: new URL('.', location.href).href, workers: 3 });
const withoutDedup = { strategy: 'atomic', dedup: false, idempotency: true, outbox: true };

const { failures } = await multiverse.play(withoutDedup, { count: 1000, onprogress: (chunk) => console.log(chunk.from) });
const { after } = await multiverse.shrink(withoutDedup, failures[0].seed);
console.log(after.violations, after.trace); // each step, with its SQL and the line of code

console.log(await multiverse.check(withoutDedup, after.universe)); // again, on the Postgres of the cluster
console.log(await multiverse.play({ ...withoutDedup, dedup: true }, { count: 1000 })); // the same bad luck, and no failures
multiverse.close();
```

A universe is plain JSON, so it fits in a link. It gives the same history in every browser, with the same version of this project.

## When the fingerprints change

Each history has a fingerprint: who did what, when, and what it changed. `testdata/fingerprints.json` has the ones of 40 seeds with every
configuration, and CI compares them on Linux, in Node and in Chromium. They change when the order of the trips changes, and a new version of
Go or of `pgx` can do that too. Then `TestSameSeedSameHistory` fails and prints the new ones. Write them in the file if the other tests pass:
old links stop giving their case, and nothing else is lost.

Two rules keep chance out. Waiting between attempts goes through `platform.Jitter`, which a universe replaces. Any other random number has to
come from `crypto/rand` or from `uuid`, which take the seed from the test.

## Run it yourself

```
go test -race -v ./internal/multiverse                                         # everything below
go test -v -run TestEachProtection ./internal/multiverse                       # the small case of each switch, step by step
go test -run TestEverythingOn -universes 10000 ./internal/multiverse           # a longer search
go test -v -run TestMirror ./internal/multiverse                               # the double against Postgres
npm run test:wasm                                                              # the same fingerprints in WebAssembly
```
