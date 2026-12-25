# antifraud

Scores every payment that is requested: reads `payments.requested`, publishes `payments.scored`. The same Python runs in a browser pod
(Pyodide, see `images/antifraud`) and on Linux. It needs Python 3.14 and [nats-py](https://github.com/nats-io/nats.py), nothing else.

| File | |
|---|---|
| `antifraud/service.py` | connects everything; the environment variables and the HTTP routes are listed at its top |
| `antifraud/queue.py` | consumers, retries and dead letters, with the rules of `docs/contracts.md` |
| `antifraud/velocity.py` | what a customer and a device did shortly before |
| `antifraud/model.py` | the score. This is the file to replace while the service runs |
| `antifraud/registry.py` | tests a new model, activates it, and goes back when it fails |
| `antifraud/telemetry.py`, `otlp.py` | traces, metrics and logs over OTLP/HTTP with protobuf |
| `antifraud/http.py` | a small HTTP server and client on asyncio |
| `training/` | the synthetic payments and the training of the weights |

## The model

A logistic regression over seven signals, and two rules for what needs no arithmetic: five customers on one device within an hour, and the
same payment for the sixth time in ten minutes. Every score comes with its reasons, strongest first.

**The training data is synthetic.** `training/synthetic.py` invents customers and three kinds of fraud, and lets honest people look suspicious now and then. The numbers below say that the
training works. They say nothing about real fraud.

| | Payments | AUC | Fraud caught | Honest payments declined |
|---|---|---|---|---|
| another stream from the same generator | 40000 | 0.987 | 82 % | 0.9 % |
| `testset.json`, a quarter of it fraud | 400 | 0.972 | 81 % | 1.0 % |

`python training/train.py` prints them again and `--write` updates `model.py` and `testset.json`. The result is the same every time.

## Replacing the model

```
PUT  /v1/model             the source of a new model
GET  /v1/model             the source and the id of the active one
POST /v1/model/rollback    back to the one before
```

New source first runs against `testset.json`. It is refused with 422 and the reason when it does not compile, breaks the contract of
`score(payment, velocity)`, gives the same payment two scores, takes too long, catches less than half of the fraud, or declines more than a
tenth of the honest payments. A model that passes and then fails with a real payment is replaced by the one before it, and that payment is
scored again. All replicas use the same model, and a restart keeps it.

This runs the code of whoever reaches the port, so it is off unless `MODEL_UPLOAD` is `true`. The browser image turns it on: there the visitor
runs their own code in their own page. While it is off, the pod uses the model of the image and does not read the bucket, even when it holds another
model. The time limits stop a loop. They do not stop a single slow instruction such as `9**9**9`, and they are not a sandbox.

## Where the state lives

The last payments of each customer and device, and the active model, are in JetStream key-value buckets (`antifraud_velocity`, 7 days or 16 MB;
`antifraud_model`). The pod keeps only a small cache. So a restart does not give fraud a fresh start, replicas see each other's payments, and
no new dependency can fail: without the broker there is nothing to score. Writes name the revision they read, so two replicas cannot erase
each other's payments.

A payment is remembered before it is scored. When the message comes again after a crash, the payment does not count itself or anything newer,
so the second score is the same as the first, and `payments.scored` has the same id. The lists are short, 32 payments for a customer and 64 for a
device. Once newer payments have pushed older ones out, the second score may differ, and a payment that comes later than all of those, such as an
old dead letter, is scored as if there were no history.

## Why not the OpenTelemetry SDK

It exports from threads, and Pyodide has none. It would also add 1.5 s to the start of the pod and 13 MiB of heap. `telemetry.py` is the part this
service needs, with the names of `internal/otelx`. When the receiver is away, it keeps the newest 2048 spans and log records and drops the rest.

## Limits

Measured in Chromium, on a shared machine with 4 cores: a pod is ready after 5 to 8 seconds, of which 3.5 are Pyodide. It handled 30 to 114
payments per second. It needs a limit of 64 MiB: with 32 it dies under load.

## Tests

```sh
pip install --require-hashes -r requirements.txt
python -m unittest                                          # with a real nats-server and the real telemetry service, needs Go
node --test "../../images/antifraud/test/*.test.ts"         # how it is packed, and the same service in Chromium
```
