"""The service as a process, with a real nats-server and the real telemetry service."""

import json
import subprocess
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from typing import Any

import nats
from nats.aio.client import Client
from nats.errors import Error as NatsError
from nats.js import JetStreamContext
from nats.js.api import RawStreamMsg
from nats.js.errors import NotFoundError

from antifraud.queue import KvBucket
from antifraud.registry import builtin
from tests.support import SERVICE, Backend, Pod, fetch, payment, peer, until

DIES_AT_ACK = """
import os, runpy
from nats.aio.msg import Msg

async def ack(self):
    # The confirmation of payments.scored is here, the ack of payments.requested is not sent.
    print("killed before the ack", flush=True)
    os._exit(137)

Msg.ack = ack
runpy.run_module("antifraud", run_name="__main__")
"""

LOOKS_OFTEN = """
import runpy
from antifraud import service

service.REFRESH = 0.01
runpy.run_module("antifraud", run_name="__main__")
"""


class ServiceTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name
        self.backend = Backend(self.folder)
        self.addCleanup(lambda: self.backend.stop())
        self.nc: Client = await nats.connect(self.backend.addresses["nats"], max_reconnect_attempts=-1, reconnect_time_wait=0.05)
        self.addAsyncCleanup(self.nc.close)
        self.js: JetStreamContext = self.nc.jetstream()

    async def start(self, *args: Any, **env: str) -> Pod:
        pod = Pod(self.backend, *args, **env)
        self.addCleanup(pod.kill)
        await until("readiness", pod.ready)
        return pod

    async def request(self, p: dict[str, Any], **headers: str) -> dict[str, Any]:
        await self.js.publish("payments.requested", json.dumps(p).encode(), headers={"Nats-Msg-Id": p["payment_id"], **headers})
        return p

    async def scored(self, p: dict[str, Any], seconds: float = 20) -> dict[str, Any]:
        """Waits for the score of a payment. Nothing consumes SCORES here, so it stays."""

        async def find() -> dict[str, Any] | None:
            return next((s for s in await self.scores() if s["payment_id"] == p["payment_id"]), None)

        return await until("a score", find, seconds) or {}

    async def scores(self) -> list[dict[str, Any]]:
        state = (await self.js.stream_info("SCORES")).state
        return [json.loads((await self.js.get_msg("SCORES", n)).data or b"") for n in range(state.first_seq, state.last_seq + 1) if state.messages]

    async def pending(self) -> int:
        """Messages of payments.requested that are not done."""
        return (await self.js.stream_info("PAYMENTS")).state.messages

    async def ask[T](self, target: str, good: Any) -> Any:
        """Asks telemetry until the answer is good."""

        def check() -> Any:
            answer = json.loads(fetch(self.backend.addresses["api"] + target)[1])
            return answer if good(answer) else None

        return await until(target, check)

    async def test_go_and_python_understand_each_other(self) -> None:
        await self.start()
        done = subprocess.run([peer(), "flow", "200"], env={"NATS_URL": self.backend.addresses["nats"], "OTEL_SDK_DISABLED": "true"}, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)

    async def test_a_pod_killed_between_publish_and_ack(self) -> None:
        dying = Pod(self.backend, "antifraud-1", DIES_AT_ACK)
        self.addCleanup(dying.kill)
        p = await self.request(payment(method="card", amount=90_000))
        self.assertEqual(await until("the kill", dying.process.poll), 137, dying.said())
        first = await self.scored(p)
        self.assertEqual(await self.pending(), 1, "the payment must still be in the queue")

        # The broker sends it again after AckWait, 10 s.
        await self.start("antifraud-2")

        async def done() -> bool:
            return await self.pending() == 0

        await until("the second delivery", done, 25)
        self.assertEqual(await self.scores(), [first])
        # The second pod really did the work again, and the broker recognised the id.
        spans = await self.spans(lambda s: s["name"] == "publish payments.scored" and s["attributes"].get("messaging.nats.duplicate") is True)
        self.assertEqual(len(spans), 1)
        # It found the payment in the history and did not count it as an earlier one.
        value = json.loads((await (await self.js.key_value("antifraud_velocity")).get("device.=" + await self.hashed("phone.1"))).value or b"")
        self.assertEqual([e[1] for e in value], [p["payment_id"]])

    async def hashed(self, text: str) -> str:
        from antifraud.velocity import key_part

        return key_part(text).removeprefix("=")

    async def spans(self, wanted: Any) -> list[dict[str, Any]]:
        def all_of(answer: Any) -> list[dict[str, Any]]:
            found = []
            for t in answer["traces"]:
                found += json.loads(fetch(f"{self.backend.addresses['api']}/api/traces/{t['trace_id']}")[1])["spans"]
            return [s for s in found if wanted(s)]

        return all_of(await self.ask("/api/traces?service=antifraud&limit=1000", all_of))

    async def test_a_restart_keeps_the_history_and_the_model(self) -> None:
        source = (SERVICE / "antifraud/model.py").read_text().replace('NAME = "logistic-1"', 'NAME = "mine"')
        pod = await self.start(MODEL_UPLOAD="true")
        status, body = pod.call("/v1/model", "PUT", source.encode())
        self.assertEqual(status, 200, body)
        for _ in range(6):
            last = await self.scored(await self.request(payment()))
        self.assertEqual(last["decision"], "decline")
        self.assertIn("repeated_payment", last["reasons"])
        self.assertEqual(pod.stop(), 0, pod.said())

        await self.start("antifraud-2", MODEL_UPLOAD="true")
        again = await self.scored(await self.request(payment()))
        self.assertEqual((again["decision"], again["model"]), ("decline", last["model"]))
        self.assertTrue(again["model"].startswith("mine@"))
        # Another customer proves that it is the history that declines.
        other = await self.scored(await self.request(payment(customer_id="cust.2", device_id="phone.2")))
        self.assertEqual(other["decision"], "approve")

    async def test_without_uploads_nothing_runs_what_the_bucket_holds(self) -> None:
        ran = Path(self.folder) / "ran"
        bucket = await KvBucket.open(self.js, "antifraud_model", megabytes=2, max_age=0)
        value = json.dumps({"active": f"open({str(ran)!r}, 'w').close()\n" + builtin().source, "earlier": []}).encode()
        # There before the pod starts, and written again while it runs.
        revision = await bucket.put("model", value, 0)
        pod = await self.start("antifraud-1", LOOKS_OFTEN)
        await bucket.put("model", value, revision)
        self.assertEqual((await self.scored(await self.request(payment())))["model"], builtin().id)
        self.assertTrue(json.loads(pod.call("/v1/model")[1])["builtin"])
        self.assertFalse(ran.exists())

    async def test_the_model_over_http(self) -> None:
        closed = await self.start("closed")
        for path, method in (("/v1/model", "PUT"), ("/v1/model/rollback", "POST")):
            self.assertEqual(closed.call(path, method, b"")[0], 403)
        self.assertEqual(closed.stop(), 0)

        pod = await self.start(MODEL_UPLOAD="true")
        other = await self.start("antifraud-2", MODEL_UPLOAD="true")
        builtin = json.loads(pod.call("/v1/model")[1])
        self.assertTrue(builtin["builtin"] and builtin["upload"] and "def score(" in builtin["source"])
        self.assertEqual(pod.call("/v1/model/rollback", "POST", b"")[0], 409)

        status, body = pod.call("/v1/model", "PUT", b"def score(p, v): return 0, []")
        refused = json.loads(body)
        self.assertEqual((status, refused["model"], refused["test"]["fraud_caught"]), (422, builtin["model"], 0))
        self.assertIn("catches 0%", refused["error"])
        self.assertEqual(pod.call("/v1/model", "PUT", b"\xff")[0], 422)
        self.assertEqual(pod.call("/v1/model", "DELETE")[0], 405)

        # It passes the test set, and then a merchant arrives that was not in it.
        fragile = builtin["source"].replace('NAME = "logistic-1"', 'NAME = "fragile"').replace(
            "    found = signals(payment, velocity)", "    if payment.merchant_id == 'new':\n        raise KeyError('new')\n    found = signals(payment, velocity)")  # fmt: skip
        status, body = pod.call("/v1/model", "PUT", fragile.encode())
        self.assertEqual(status, 200, body)
        active = json.loads(body)["model"]
        await until("the other replica", lambda: json.loads(other.call("/v1/model")[1])["model"] == active)
        self.assertEqual((await self.scored(await self.request(payment())))["model"], active)
        self.assertEqual((await self.scored(await self.request(payment(merchant_id="new"))))["model"], builtin["model"])
        await until("the way back everywhere", lambda: all(json.loads(p.call("/v1/model")[1])["builtin"] for p in (pod, other)))
        rollbacks = [json.loads(p.call("/metrics.json")[1])["model"]["rollbacks"] for p in (pod, other)]
        self.assertEqual(sum(rollbacks), 1)
        self.assertIn("model rolled back", pod.said() + other.said())

    async def test_the_broker_restarts(self) -> None:
        pod = await self.start()
        await self.scored(await self.request(payment()))
        port = self.backend.port
        self.backend.stop()
        self.backend = Backend(self.folder, port)
        p = payment()

        async def published() -> bool:
            # The client of the test may not know yet that its connection is gone.
            try:
                return bool(await self.request(p))
            except NatsError:
                return False

        await until("the new broker", published)
        await self.scored(p)
        self.assertIsNone(pod.process.poll(), pod.said())

    async def test_stopping(self) -> None:
        pod = await self.start()
        payments = [await self.request(payment(customer_id=f"cust.{i}", device_id=f"phone.{i}")) for i in range(50)]
        await self.scored(payments[0])
        self.assertEqual(pod.stop(), 0, pod.said())
        # What it started is finished: every score has its ack, so the two streams add up.
        self.assertEqual(len(await self.scores()) + await self.pending(), len(payments))
        info = await self.js.consumer_info("PAYMENTS", "antifraud")
        self.assertEqual(info.num_ack_pending, 0)

    async def test_stopping_while_it_waits_for_the_broker(self) -> None:
        pod = Pod(self.backend, NATS_URL="nats://127.0.0.1:1")
        self.addCleanup(pod.kill)

        def answers() -> bool:
            try:
                return pod.call("/readyz") == (503, "waiting for the queue\n")
            except OSError:
                return False

        await until("the reason", answers)
        await until("the cause", lambda: "Connect call failed" in pod.said())
        self.assertEqual(pod.stop(), 0, pod.said())
        self.assertEqual(pod.said().count("queue error"), 1)

    async def test_dead_letter_and_telemetry(self) -> None:
        await self.start()
        trace, parent = "0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331"
        p = await self.request(payment(method="card"), traceparent=f"00-{trace}-{parent}-01")
        await self.request(payment(amount=-1))
        await self.scored(p)
        silent = "1" + trace[1:]
        await self.scored(await self.request(payment(), traceparent=f"00-{silent}-{parent}-00"))

        async def buried() -> RawStreamMsg | None:
            try:
                return await self.js.get_last_msg("DLQ", "dlq.antifraud.payments.requested")
            except NotFoundError:
                return None

        dead = await until("the dead letter", buried)
        assert dead and dead.headers
        self.assertIn("amount", dead.headers["X-Dead-Reason"])

        got = await self.ask(f"/api/traces/{trace}", lambda a: len(a.get("spans", [])) == 3)
        spans = {s["name"]: s for s in got["spans"]}
        self.assertEqual(set(spans), {"process payments.requested", "score payment", "publish payments.scored"})
        process = spans["process payments.requested"]
        self.assertEqual(process["parent_span_id"], parent)
        self.assertEqual({spans[n]["parent_span_id"] for n in ("score payment", "publish payments.scored")}, {process["span_id"]})
        for s in spans.values():
            self.assertTrue(s["attributes"]["code.file.path"].startswith("services/antifraud/antifraud/"), s)

        def query(expr: str) -> str:
            return "/api/v1/query?query=" + urllib.parse.quote(expr)

        # The alerts and panels of telemetry use these names.
        labels = '{messaging_consumer_group_name="antifraud",messaging_destination_name="payments.requested"}'
        counted = await self.ask(query(f"messaging_client_consumed_messages_total{labels}"), lambda a: len(a["data"]["result"]) == 2)
        self.assertEqual({r["metric"]["outcome"]: r["value"][1] for r in counted["data"]["result"]}, {"ack": "2", "dead": "1"})
        slow = await self.ask(query(f"histogram_quantile(0.99, sum by (le) (messaging_process_duration_seconds_bucket{labels}))"), lambda a: a["data"]["result"])
        self.assertLess(float(slow["data"]["result"][0]["value"][1]), 10)
        logs = await self.ask("/api/logs?severity=error&service=antifraud", lambda a: a["logs"])
        self.assertEqual(logs["logs"][0]["body"], "message is dead")
        # A traced payment has one line, and one that is not traced has none.
        logs = await self.ask(f"/api/logs?trace_id={trace}", lambda a: a["logs"])
        self.assertEqual([(line["body"], line["attributes"]["payment_id"]) for line in logs["logs"]], [("payment scored", p["payment_id"])])
        self.assertEqual((await self.ask(f"/api/logs?trace_id={silent}", lambda a: "logs" in a))["logs"], [])


if __name__ == "__main__":
    unittest.main()
