# Concurrency lab

Several pods change the same account at the same time, the queue delivers messages twice, and pods die in the middle of the work. This
page takes one protection away at a time. For each one: what breaks, how to see it, and what fixes it.

Everything here is real. The switches change which code runs, and the damage comes from Postgres, NATS and the scheduler. The tests in
`internal/payments/lab_test.go`, `e2e_test.go` and `chaos_test.go` check each statement over the whole path.

## Before you start

Set variables on a deployment. On Linux: `kubectl set env deployment/ledger LEDGER_STRATEGY=naive`. In the browser: edit the manifest and
send it to `PUT /api/manifests` of the control plane.

Send traffic that fights for the same rows. Few customers and few merchants make more collisions, and every payment touches the fees
account:

```
PUT loadgen:8080/v1/load
{"rate": 50, "customers": 5, "merchants": 2, "duplicates": 0.2}
```

Then ask whether the money is right:

```
GET payments-api:8080/v1/invariants
```

| Field | What it means when it is not zero |
|---|---|
| `ledger[].wrong_balances`, `difference` | accounts whose balance is not the sum of their entries, and by how much |
| `ledger[].lost_debits`, `lost_credits` | updates that somebody else erased, counted one by one |
| `double_postings` | transfers beyond the first of a payment |
| `repeated_keys` | payments beyond the first of an idempotency key |
| `stuck_payments` | payments that stopped halfway more than 30 seconds ago, with no event left to move them |

The count of lost updates is exact. Each update writes the version it read plus one, so an account with 300 entries and version 65 had 235
updates erased.

`stuck_payments` counts a payment once everything that was in the queues with it is gone, which takes a few checks under load. While a consumer
is away nothing leaves its queue, so what was lost since then shows after it returns. While `nats` is down, the payments that wait there count
too.

Metrics (OpenTelemetry names): `ledger.updates.lost`, `invariants.violated`, `ledger.retries` by `ledger.strategy` and `reason`,
`ledger.post.duration`, `outbox.pending`, `outbox.lag`, `payments.settlement.duration`. The alert `MoneyDoesNotAddUp` fires
when `invariants.violated` stays above zero for 30 seconds.

## Five ways to change a balance

A payment moves money between three accounts: the customer's wallet, the merchant and the fees. `LEDGER_STRATEGY` on `ledger` chooses how the
balances change. Each strategy is one short file in `internal/ledger/`.

| Strategy | How it protects the balance | What it costs |
|---|---|---|
| `naive` | it does not | money |
| `atomic` (default) | `balance = balance + x`: the database reads and writes in one step, under a row lock | the rule has to fit in SQL |
| `optimistic` | writes only if the version is the one it read, otherwise starts again | wasted work when collisions are common |
| `pessimistic` | `SELECT ... FOR UPDATE` before reading | others wait until the commit; the order of the locks matters |
| `serializable` | Postgres aborts transactions that could not have run one after the other | every transaction must be ready to run again |

Three ledger pods with four handlers each, 300 payments from one wallet to one shop, on Linux with the race detector on:

| Strategy | Lost debits | Lost credits | Attempts that started again |
|---|---|---|---|
| `naive` | 235 | 452 | 0 |
| `atomic` | 0 | 0 | 0 |
| `pessimistic` | 0 | 0 | 0 |
| `serializable` | 0 | 0 | 937 |
| `optimistic` | 0 | 0 | 1397 |

One run on a shared 4-core machine. The numbers change every time; the zeros do not. One wallet for everybody is the worst case for
`optimistic` and `serializable`.

### naive

**What breaks.** Two pods read 1000. One writes 900, the other writes 950. The first debit is gone: the customer received something and did
not pay. The entries of both transfers are there, so the ledger itself knows that the balance is wrong. Putting the read inside the
transaction changes nothing, because `READ COMMITTED` takes no lock to read.

**How to see it.** `lost_debits`, `lost_credits` and `difference` grow while the load runs. Every payment still ends as `settled` and no log has
an error, which is why this bug reaches production.

**What fixes it.** Any other strategy stops it. The damage stays until somebody computes the balances again from the entries. Scale `ledger` to
zero and run:

```sql
update ledger.accounts a set balance = e.total, version = e.n
from (select account_id, sum(amount) as total, count(*) as n from ledger.entries group by account_id) e
where e.account_id = a.id
```

If the constraint `wallet_not_negative` refuses it, a customer spent money that was not there.

### Deadlock: LAB_SHUFFLE_LOCKS

**What breaks.** Every transfer locks its accounts in alphabetical order. `LAB_SHUFFLE_LOCKS=true` on `ledger` makes the order random. One transfer
holds the merchant and waits for the fees, another holds the fees and waits for the merchant, and neither can go on.

**How to see it.** Postgres looks for deadlocks after `deadlock_timeout` (1 second), aborts one side, and `ledger.retries` counts it with the reason
`deadlock`. No money is lost, but the accounts stay locked for that second and everybody waits: with the setup of the table above, only 29 of
the 300 payments settled in 40 seconds. That was `atomic`: an `UPDATE` locks too, so no strategy is safe from this.

**What fixes it.** Lock in one global order (`plan` in `internal/ledger/ledger.go`). Keep the retry anyway: another transaction, written next year,
may use another order.

## Three protections against doing it twice, or not at all

### Idempotency: LAB_DISABLE_IDEMPOTENCY

**What breaks.** The customer presses the button twice, or a request times out and the merchant sends it again. With
`LAB_DISABLE_IDEMPOTENCY=true` on `payments-api`, each request creates a payment and the customer pays twice.

**How to see it.** `created_twice` in `GET loadgen:8080/v1/load` and `repeated_keys` in the invariants. The balances are right: the ledger did
correctly what it was told twice.

**What fixes it.** `Idempotency-Key`. The key is inserted in the same transaction as the payment, and its primary key makes concurrent requests
wait for each other. The same key and body get the first answer again, and the same key with another body gets 422. A key lives as long as its
payment, so this is also true a year later.

### Deduplication: LAB_DISABLE_DEDUP

**What breaks.** Delivery is at least once. A ledger pod can commit and die before the ack, and the broker can die before it writes down an ack.
With `LAB_DISABLE_DEDUP=true` on `ledger`, a repeated `payments.approved` moves the money again.

**How to see it.** `double_postings`. It needs a repeated delivery at the right moment, so be patient or kill the right pod. At 80 payments per second,
killing `nats` 30 times posted 9 payments twice, and killing one of three `ledger` pods 30 times posted 1. The more backlog there is, the more
messages are in progress when a pod dies.

**What fixes it.** `ledger.transfers.dedup_key` is unique, and it is inserted in the same transaction as the entries. A repeated message
changes nothing and gets its ack. The key is the payment, not the message id, so it also covers a replay from the dead letters. `processor` needs
no table for this: the state machine sees that the payment already went past that point.

### Outbox: LAB_DISABLE_OUTBOX

**What breaks.** Without the outbox a service commits and then publishes. These are two steps, and nothing repairs the gap: when the pod dies in
between, or the broker is away, the change exists and nobody hears about it. The switch works on `payments-api`, `processor` and `ledger`.

**How to see it.** Kill `nats` under load. The API answers 500 for a payment that it already stored. The client repeats the request, as it should,
and gets 202 for a payment that never moves: the key says that it is done. In `ledger` the same gap leaves money moved and a payment that stays
`approved`: the message comes back, the transfer is already there, and the event is not sent again. After 30 seconds they show in `stuck_payments`.

**What fixes it.** The event is a row in the same transaction as the change, and `outbox-relay` publishes it later. With the outbox on, the API keeps
accepting payments while the broker is down.

## How the relay stays correct

The usual relay selects rows with `FOR UPDATE SKIP LOCKED`, publishes, and marks them, all in one transaction. That transaction stays open
while it waits for the broker. In the browser it would stop everybody, because there is one Postgres session. On Linux it would hold a
connection and keep vacuum from cleaning. So `internal/outbox/relay.go` works in three steps, and none holds a transaction across the network:

1. **Claim.** One statement picks rows with `SKIP LOCKED` and writes a lease: `locked_by` and `locked_until`.
2. **Publish**, with a deadline shorter than the lease.
3. **Mark.** One statement writes `published_at`.

| What happens | What covers it |
|---|---|
| The relay dies after the claim | The lease ends and another replica takes the rows |
| The relay dies after publishing | The event leaves again with the same id. The broker drops it for two minutes; after that, or if the broker restarted, the consumers do |
| Two replicas want events of the same payment | An event can be claimed only when no older event of its payment is waiting, so the second leaves after the first was confirmed |
| The broker is down, or a stream is full | Rows wait in the table, with a growing pause between attempts |
| The stream does not exist any more | The service ends with an error, and its next life declares the streams |
| The power fails right after the broker confirmed | On Linux nothing is lost, because the broker writes a message to the disk before it confirms. In the browser it writes four times a second, and the events of the last 250 ms may be lost. Closing or killing the tab loses nothing |

The order holds per payment, up to the queue. A retry in a consumer can still change it, so the processor accepts any order: a message that
arrives too early fails and comes back later, and one that arrives late is ignored. The same goes for a second copy of an event, which may have
been on its way when the connection of a relay broke.

## What appears only on Linux

In the browser all pods share one Postgres session, behind a pooler that gives it to one transaction at a time. Two transactions never
overlap. The races between transactions are real there, because `naive` and `optimistic` read before their transaction starts. The races inside
Postgres are not possible:

| Case | Browser | Linux or k3s |
|---|---|---|
| Lost updates with `naive` | yes | yes |
| Stale version with `optimistic` | yes | yes |
| Repeated requests, repeated deliveries, lost events | yes | yes |
| Deadlock (`40P01`) with `LAB_SHUFFLE_LOCKS` | no | yes |
| Serialization failure (`40001`) with `serializable` | no | yes |
| Waiting for a row lock with `atomic` or `pessimistic` | no, the wait is for the session | yes |

`TestOneSession` runs every strategy through a pooler with one session and checks that these cases stay at zero and that nothing blocks.

## Run it yourself

```
go test -race -v ./internal/ledger                                             # the strategies, without the rest of the system
go test -race -v -run 'Strategies|Shuffled|Repeated|Dual' ./internal/payments  # each switch over the whole path
go test -race -v -run TestOneSession ./internal/payments                       # one Postgres session, as in the browser
go test -race -v -run TestKillPodsUnderLoad ./internal/payments                # SIGKILL under load, the broker included
```

The tests need the Postgres binaries on the machine.

To see the same damage without waiting for luck, and step by step, use the [multiverse](multiverse.md).
