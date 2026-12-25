"""The rules of docs/contracts.md for consumers, against a real nats-server."""

import asyncio
import logging
import tempfile
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import nats
from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.errors import AuthorizationError, ConnectionClosedError
from nats.js import JetStreamContext
from nats.js.api import ConsumerConfig
from nats.js.errors import BadRequestError, NotFoundError, ServerError, ServiceUnavailableError

from antifraud import queue
from antifraud.queue import MAX_DELIVER, SUSPECT, Consumer, KvBucket, Permanent, Room, Worker, attach, backoff, eventually, message_id, short
from antifraud.telemetry import Telemetry
from antifraud.velocity import Conflict
from tests.support import Backend, until

SPEC = Consumer("PAYMENTS", "antifraud", "payments.requested", 4)
DEAD = "dlq.antifraud.payments.requested"


class RulesTest(unittest.IsolatedAsyncioTestCase):
    def test_delays(self) -> None:
        self.assertEqual([backoff(n) for n in (1, 2, 3, 7, 8, 1000)], [0.1, 0.2, 0.4, 6.4, 10, 10])

    def test_headers(self) -> None:
        self.assertEqual(message_id({"Nats-Msg-Id": "a", "X-Dead-Id": "b"}), "b")
        self.assertEqual(message_id({}), "")
        self.assertEqual(short("two\r\nlines: " + "é" * 1000), "two lines: " + "é" * 506)

    async def test_waits_only_for_what_can_change(self) -> None:
        full = ServerError(code=500, err_code=10047, description="insufficient storage resources available")
        attempt = AsyncMock(side_effect=[full, ServiceUnavailableError(), TimeoutError(), "done"])
        self.assertEqual(await eventually("x", attempt), "done")
        for final in (ServerError(code=500, err_code=10049), BadRequestError(code=400, err_code=10058), ConnectionClosedError()):
            with self.subTest(repr(final)), self.assertRaises(type(final)):
                await eventually("x", AsyncMock(side_effect=[final, "done"]))

    async def test_who_runs_alone_waits_for_all_and_is_not_overtaken(self) -> None:
        room, inside, most, order = Room(3), 0, 0, []
        gate = asyncio.Event()

        async def work(name: str, alone: bool) -> None:
            nonlocal inside, most
            async with room.take(alone):
                inside += 1
                most = max(most, inside)
                order.append((name, inside))
                await gate.wait()
                await asyncio.sleep(0)
                inside -= 1

        tasks = [asyncio.create_task(work(name, name == "ALONE")) for name in ("a", "b", "ALONE", "c", "d")]
        await until("the first two", lambda: len(order) == 2)
        await asyncio.sleep(0.01)
        self.assertEqual(len(order), 2, "c must not pass in front of the one that waits for an empty room")
        gate.set()
        await asyncio.gather(*tasks)
        self.assertEqual(order[2], ("ALONE", 1))
        self.assertEqual(most, 2)

    async def test_a_failure_gives_the_place_back(self) -> None:
        room = Room(2)
        for alone in (True, False, True):
            with self.assertRaises(ValueError):
                async with room.take(alone):
                    raise ValueError
        # Also when somebody gives up while waiting.
        async with room.take(alone=False):
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.01), room.take(alone=True):
                    self.fail("the room was not empty")
        async with asyncio.timeout(1), room.take(alone=True):
            pass


class WorkerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name
        self.backend = Backend(self.folder)
        self.addCleanup(lambda: self.backend.stop())
        self.nc: Client = await nats.connect(self.backend.addresses["nats"], max_reconnect_attempts=-1, reconnect_time_wait=0.05)
        self.addAsyncCleanup(self.nc.close)
        self.js: JetStreamContext = self.nc.jetstream()
        self.stop = asyncio.Event()

    def start(self, handle: queue.Handler) -> asyncio.Task[None]:
        worker = Worker(self.nc, Telemetry("antifraud", "test", "test", None), SPEC, handle, self.stop)
        task = asyncio.create_task(worker.run())

        async def finish() -> None:
            self.stop.set()
            await asyncio.wait([task])

        self.addAsyncCleanup(finish)
        return task

    async def send(self, data: bytes = b"{}", **headers: str) -> None:
        await self.js.publish("payments.requested", data, headers={"Nats-Msg-Id": str(uuid4()), **headers})

    async def dead(self) -> Msg | None:
        try:
            found = await self.js.get_last_msg("DLQ", DEAD)
        except NotFoundError:
            return None
        return Msg(self.nc, found.subject or "", "", found.data or b"", found.headers)

    async def left(self) -> int:
        return (await self.js.stream_info("PAYMENTS")).state.messages

    async def test_twenty_attempts_and_then_a_dead_letter(self) -> None:
        await attach(self.js, SPEC)
        attempts: list[int] = []
        running = 0

        async def handle(m: Msg) -> None:
            nonlocal running
            if m.data != b"bad":
                running += 1
                await asyncio.sleep(0.001)
                running -= 1
                return
            attempts.append(m.metadata.num_delivered)
            if attempts[-1] >= SUSPECT:
                self.assertEqual(running, 0, "a suspect runs alone")
            raise ValueError("line one\nline two")

        with patch.object(queue, "backoff", lambda n: 0.001):
            self.start(handle)
            await self.send(b"bad", traceparent="00-x", other="kept", **{"Nats-Msg-Id": "the-id"})
            for _ in range(200):
                await self.send()
            dead = await until("the dead letter", self.dead)
            await until("an empty queue", self.empty)
        self.assertEqual(attempts, list(range(1, MAX_DELIVER + 1)))
        assert dead and dead.headers
        headers = {k: v for k, v in dead.headers.items() if not k.startswith("Nats-") or k == "Nats-Msg-Id"}
        self.assertEqual(headers, {
            "Nats-Msg-Id": "antifraud:PAYMENTS:1", "traceparent": "00-x", "other": "kept", "X-Dead-Id": "the-id", "X-Dead-Subject": "payments.requested",
            "X-Dead-Consumer": "antifraud", "X-Dead-Reason": "line one line two", "X-Dead-Attempts": "20",
        })  # fmt: skip
        self.assertEqual(dead.data, b"bad")

    async def empty(self) -> bool:
        return await self.left() == 0

    async def test_a_message_that_kills_every_pod_is_buried_without_running(self) -> None:
        with patch.object(queue, "ACK_WAIT", 0.02):
            await attach(self.js, SPEC)
        await self.send(b"poison")
        sub = await self.js.pull_subscribe_bind(SPEC.name, stream=SPEC.stream)
        # Each delivery ends without an answer, as when the pod dies.
        for n in range(1, MAX_DELIVER + 1):
            [m] = await sub.fetch(1, timeout=5)
            self.assertEqual(m.metadata.num_delivered, n)
        ran: list[bytes] = []

        async def handle(m: Msg) -> None:
            ran.append(m.data)

        self.start(handle)
        dead = await until("the dead letter", self.dead)
        assert dead and dead.headers
        self.assertEqual((dead.data, dead.headers["X-Dead-Reason"]), (b"poison", "delivered 20 times without an answer"))
        await until("an empty queue", self.empty)
        self.assertEqual(ran, [])

    async def test_without_a_place_for_dead_letters_nothing_is_lost(self) -> None:
        await attach(self.js, SPEC)
        await self.js.delete_stream("DLQ")
        seen = asyncio.Event()

        async def handle(m: Msg) -> None:
            seen.set()
            raise Permanent("no")

        self.start(handle)
        await self.send(b"precious")
        await asyncio.wait_for(seen.wait(), 5)

        async def put_back() -> bool:
            # Only an answer with a delay leaves a message neither waiting nor finished.
            info = await self.js.consumer_info(SPEC.stream, SPEC.name)
            return (info.num_redelivered, info.num_ack_pending, info.num_pending) == (0, 1, 0)

        await until("the answer", put_back)
        self.assertEqual(await self.left(), 1)

    async def test_ends_when_its_consumer_is_gone(self) -> None:
        await attach(self.js, SPEC)
        handled = asyncio.Event()

        async def handle(m: Msg) -> None:
            handled.set()

        task = self.start(handle)
        await self.send()
        await asyncio.wait_for(handled.wait(), 5)
        await self.js.delete_consumer(SPEC.stream, SPEC.name)
        # The next life of the pod declares it again. Waiting forever would look healthy.
        with self.assertRaises(ExceptionGroup) as caught:
            await asyncio.wait_for(task, 30)
        self.assertRegex(str(caught.exception.exceptions[0]), "consumer antifraud is gone")

    async def test_ends_when_its_connection_is_closed_for_good(self) -> None:
        await attach(self.js, SPEC)
        handled = asyncio.Event()

        async def handle(m: Msg) -> None:
            handled.set()

        task = self.start(handle)
        await self.send()
        await asyncio.wait_for(handled.wait(), 5)
        # The answer of a broker that refuses the login. A real one also ends the connection, which may be seen first.
        await self.nc._process_err("'authorization violation'")
        with self.assertRaises(ExceptionGroup) as caught:
            await asyncio.wait_for(task, 10)
        ended = caught.exception.exceptions[0]
        self.assertRegex(str(ended), "the connection to the queue is closed")
        self.assertIsInstance(ended.__cause__, AuthorizationError)

    async def test_asks_for_nothing_while_the_broker_is_away(self) -> None:
        await attach(self.js, SPEC)
        running = 0

        async def handle(m: Msg) -> None:
            nonlocal running
            running += 1
            await self.stop.wait()

        fetch = JetStreamContext.PullSubscription.fetch

        async def impatient(sub: JetStreamContext.PullSubscription, n: int, timeout: float) -> list[Msg]:
            return await fetch(sub, n, timeout=timeout / 25)

        with patch.object(JetStreamContext.PullSubscription, "fetch", impatient):
            self.start(handle)
            port = self.backend.port
            self.backend.stop()
            # The messages arrive in the same streams, where the client of the worker does not see the broker.
            self.backend = Backend(self.folder)
            other = await nats.connect(self.backend.addresses["nats"])
            for _ in range(50):
                await other.jetstream().publish("payments.requested", b"{}")
            await other.close()
            # Time for a few requests of each handler, if they made any.
            await asyncio.sleep(0.5)
            self.backend.stop()
            self.backend = Backend(self.folder, port)
            await until("work for everybody", lambda: running == SPEC.concurrency)
            info = await self.js.consumer_info(SPEC.stream, SPEC.name)
            self.assertEqual(info.num_ack_pending, SPEC.concurrency)

    async def test_an_old_pod_leaves_the_settings_of_a_newer_one(self) -> None:
        for version, expected in (("1", 10.0), ("99", 77.0)):
            newer = ConsumerConfig(durable_name=SPEC.name, filter_subjects=[SPEC.subject], ack_policy=nats.js.api.AckPolicy.EXPLICIT, ack_wait=77, max_deliver=-1, max_ack_pending=5, metadata={queue.VERSION_KEY: version})
            await self.js.add_consumer(SPEC.stream, newer)
            await attach(self.js, SPEC)
            self.assertEqual((await self.js.consumer_info(SPEC.stream, SPEC.name)).config.ack_wait, expected)

    async def test_bucket(self) -> None:
        bucket = await KvBucket.open(self.js, "test", megabytes=1, max_age=60)
        self.assertIsNone(await bucket.get("a.b"))
        first = await bucket.put("a.b", b"1", 0)
        for stale in (0, first + 5):
            with self.assertRaises(Conflict):
                await bucket.put("a.b", b"x", stale)
        second = await bucket.put("a.b", b"2", first)
        self.assertEqual(await bucket.get("a.b"), (b"2", second))
        # An operator removes a key, and the next write starts it again.
        await (await self.js.key_value("test")).delete("a.b")
        self.assertIsNone(await bucket.get("a.b"))
        third = await bucket.put("a.b", b"3", 0)
        self.assertEqual(await bucket.get("a.b"), (b"3", third))
        # A full bucket forgets the oldest keys and still takes new ones.
        for i in range(30):
            await bucket.put(f"big.{i}", b"x" * 100_000, 0)
        self.assertIsNone(await bucket.get("big.0"))
        self.assertIsNotNone(await bucket.get("big.29"))
        # Opening it again with other settings changes them and keeps the data.
        again = await KvBucket.open(self.js, "test", megabytes=2, max_age=60)
        self.assertIsNotNone(await again.get("big.29"))


if __name__ == "__main__":
    unittest.main()
