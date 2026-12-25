"""Consumers, retries and dead letters, with the rules of docs/contracts.md.

This is internal/natsx in Python: the same headers, delays and ids, so a dead
letter from here can be replayed by the Go services. nats-py does the rest.
"""

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import nats
from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.errors import ConnectionClosedError
from nats.errors import Error as NatsError
from nats.js import JetStreamContext
from nats.js.api import AckPolicy, ConsumerConfig, DiscardPolicy, StorageType, StreamConfig
from nats.js.errors import APIError, BadRequestError, KeyWrongLastSequenceError, NotFoundError, ServiceUnavailableError
from nats.js.kv import KeyValue

from .telemetry import Telemetry
from .velocity import Conflict

log = logging.getLogger(__name__)

ACK_WAIT = 10.0
MAX_DELIVER = 20
SUSPECT = 4
"""After this many deliveries without an answer a message may be what kills the pod, so it runs alone."""

CONFIG_VERSION = 1
"""configVersion of internal/natsx. A pod never replaces the configuration of a newer one."""
VERSION_KEY = "payments-cluster.version"

type Headers = dict[str, str]
type Handler = Callable[[Msg], Awaitable[None]]


class Permanent(Exception):
    """No retry can fix this. The message goes straight to the dead letters."""


@dataclass(frozen=True, slots=True)
class Consumer:
    stream: str
    name: str
    subject: str
    concurrency: int = 1


async def connect(url: str, name: str) -> Client:
    said: set[str] = set()

    async def disconnected() -> None:
        said.clear()
        log.warning("queue disconnected")

    async def reconnected() -> None:
        log.info("queue reconnected")

    async def failed(err: Exception) -> None:
        # The client tries again every 250 ms, and each cause needs only one line. The limit is for texts that never repeat.
        if repr(err) not in said and len(said) < 20:
            said.add(repr(err))
            log.warning("queue error", extra={"err": repr(err)})

    return await eventually(
        "queue",
        lambda: nats.connect(
            url, name=name, max_reconnect_attempts=-1, reconnect_time_wait=0.25, connect_timeout=5, ping_interval=10,
            disconnected_cb=disconnected, reconnected_cb=reconnected, error_cb=failed,
        ),
    )  # fmt: skip


async def eventually[T](what: str, attempt: Callable[[], Awaitable[T]]) -> T:
    """Tries until it works. The parts of the system start in any order."""
    wait, since, said = 0.1, time.monotonic(), False
    while True:
        try:
            async with asyncio.timeout(10):
                return await attempt()
        except ConnectionClosedError:
            # Final: this client never connects again.
            raise
        except (NatsError, OSError, TimeoutError) as err:
            # 10047 is the lack of space, which may be momentary: while several pods create
            # the same stream, the broker reserves its space once for each.
            if isinstance(err, APIError) and not isinstance(err, (NotFoundError, ServiceUnavailableError)) and err.err_code != 10047:
                raise
            if not said and time.monotonic() - since > 5:
                said = True
                log.warning("still waiting", extra={"for": what, "err": repr(err)})
        await asyncio.sleep(wait)
        wait = min(wait * 2, 1)


def backoff(n: int) -> float:
    """100 ms, 200 ms, 400 ms and so on, up to 10 s."""
    return min(0.1 * 2 ** min(n - 1, 7), 10)


async def publish(js: JetStreamContext, telemetry: Telemetry, subject: str, id: str, data: bytes) -> None:
    """Returns after the broker confirmed the message."""
    with telemetry.span(f"publish {subject}", "producer", {"messaging.system": "nats", "messaging.destination.name": subject, "messaging.message.id": id}) as span:
        ack = await js.publish(subject, data, timeout=5, headers={"Nats-Msg-Id": id, "traceparent": span.traceparent})
        span.set("messaging.nats.sequence", ack.seq)
        span.set("messaging.nats.duplicate", bool(ack.duplicate))


async def attach(js: JetStreamContext, spec: Consumer) -> None:
    try:
        found = await js.consumer_info(spec.stream, spec.name)
        if int((found.config.metadata or {}).get(VERSION_KEY, "0")) > CONFIG_VERSION:
            return
    except NotFoundError:
        # Also what a missing stream looks like. Then the next call fails.
        pass
    # The broker never gives up by itself (max_deliver -1): the dead letter must be written first.
    config = ConsumerConfig(
        durable_name=spec.name, filter_subjects=[spec.subject], ack_policy=AckPolicy.EXPLICIT, ack_wait=ACK_WAIT, max_deliver=-1,
        max_ack_pending=1024, metadata={VERSION_KEY: str(CONFIG_VERSION)},
    )  # fmt: skip
    await js.add_consumer(spec.stream, config)


class Worker:
    """Handles the messages of a consumer that `attach` declared."""

    def __init__(self, nc: Client, telemetry: Telemetry, spec: Consumer, handle: Handler, stop: asyncio.Event):
        self._nc, self._js, self._telemetry, self._spec, self._handle, self._stop = nc, nc.jetstream(), telemetry, spec, handle, stop
        self._room = Room(spec.concurrency)

    async def run(self) -> None:
        """Returns after `stop` is set and the messages in progress are done. Raises when the consumer or the connection is gone for good."""
        async with asyncio.TaskGroup() as group:
            for _ in range(self._spec.concurrency):
                group.create_task(self._pull())

    async def _pull(self) -> None:
        """Asks for one message at a time: AckWait runs from the delivery, so none may wait in a buffer here."""
        sub = await self._js.pull_subscribe_bind(self._spec.name, stream=self._spec.stream)
        failures = silent = 0
        while not self._stop.is_set():
            if self._nc.is_closed:
                # The client gives up for good after some errors of the broker, such as a refused login, and no
                # callback gets the reason. Only a new process connects again.
                raise RuntimeError("the connection to the queue is closed") from self._nc.last_error
            if not self._nc.is_connected:
                # A request made now would wait in the client, and all of them would reach the broker together.
                await self._sleep(0.25)
                continue
            # When everything fails, a dependency is down. Slowing down keeps the
            # backlog in the stream instead of spending its attempts.
            if failures >= 3 and await self._sleep(backoff(failures)):
                break
            fetch = asyncio.ensure_future(sub.fetch(1, timeout=5))
            stopping = asyncio.ensure_future(self._stop.wait())
            try:
                await asyncio.wait([fetch, stopping], return_when=asyncio.FIRST_COMPLETED)
            finally:
                stopping.cancel()
                # Nothing happens when it is done. Otherwise the broker takes back what it may have sent after AckWait.
                fetch.cancel()
            if not fetch.done():
                await asyncio.wait([fetch])
                break
            try:
                [message] = fetch.result()
                silent = 0
            except TimeoutError:
                continue
            except (NatsError, OSError) as err:
                log.warning("cannot read the queue", extra={"consumer": self._spec.name, "err": repr(err)})
                # Nobody answers for this consumer. A broker that starts looks the same for a moment.
                if isinstance(err, (ServiceUnavailableError, NotFoundError)):
                    silent += 1
                    if silent == 5:
                        raise RuntimeError(f"consumer {self._spec.name} is gone") from err
                await self._sleep(1)
                continue
            failures = 0 if await self._process(message) else failures + 1

    async def _sleep(self, seconds: float) -> bool:
        """True when it is time to stop."""
        try:
            await asyncio.wait_for(self._stop.wait(), seconds)
            return True
        except TimeoutError:
            return False

    async def _process(self, m: Msg) -> bool:
        """False when the message has to come back."""
        spec, headers = self._spec, m.headers or {}
        attempt, sequence = m.metadata.num_delivered, m.metadata.sequence.stream
        start, outcome = time.perf_counter(), "ack"
        attributes: dict[str, Any] = {
            "messaging.system": "nats", "messaging.destination.name": m.subject, "messaging.consumer.group.name": spec.name,
            "messaging.nats.attempt": attempt, "messaging.nats.sequence": sequence,
        }  # fmt: skip
        with self._telemetry.span(f"process {m.subject}", "consumer", attributes, parent=headers.get("traceparent")) as span:
            try:
                if attempt > MAX_DELIVER:
                    # The pods that tried it died, or could not write its dead letter.
                    raise Permanent(f"delivered {attempt - 1} times without an answer")
                async with asyncio.timeout(ACK_WAIT * 0.9), self._room.take(alone=attempt >= SUSPECT):
                    await self._handle(m)
            except Exception as err:
                span.fail(err)
                if isinstance(err, Permanent) or attempt >= MAX_DELIVER:
                    outcome = await self._bury(m, err)
                else:
                    outcome, wait = "retry", backoff(attempt)
                    log.warning("message failed, will retry", extra={"subject": m.subject, "consumer": spec.name, "attempt": attempt, "wait": wait, "err": describe(err)})
                    await self._answer(m, m.nak(delay=wait))
            else:
                await self._answer(m, m.ack())
            labels = {"messaging.consumer.group.name": spec.name, "messaging.destination.name": m.subject, "outcome": outcome}
            self._telemetry.count("messaging.client.consumed.messages", 1, labels, "Messages handled, by outcome")
            self._telemetry.record("messaging.process.duration", time.perf_counter() - start, labels)
        return outcome != "retry"

    async def _answer(self, m: Msg, sending: Awaitable[None]) -> None:
        """Without an answer the broker sends the message again after AckWait, so a lost one is no error of the message."""
        try:
            await sending
        except (NatsError, OSError) as err:
            log.warning("answer not sent, the message will come back", extra={"subject": m.subject, "err": describe(err)})

    async def _bury(self, m: Msg, cause: Exception) -> str:
        """Writes the dead letter, and only after the broker confirmed it gives up the original."""
        headers, meta, name = m.headers or {}, m.metadata, self._spec.name
        dead = {k: v for k, v in headers.items() if not k.startswith(("Nats-", "X-Dead-"))}
        dead |= {
            # The sequence is unique, while the same message may die again after a replay.
            "Nats-Msg-Id": f"{name}:{meta.stream}:{meta.sequence.stream}",
            "X-Dead-Id": message_id(headers),
            "X-Dead-Subject": m.subject,
            "X-Dead-Consumer": name,
            "X-Dead-Reason": short(describe(cause)),
            "X-Dead-Attempts": str(meta.num_delivered),
        }
        try:
            await self._js.publish(f"dlq.{name}.{m.subject}", m.data, timeout=5, headers=dead)
        except (NatsError, OSError, TimeoutError) as err:
            log.error("dead letter not written, retrying the message", extra={"subject": m.subject, "consumer": name, "err": repr(err), "cause": describe(cause)})
            await self._answer(m, m.nak(delay=30))
            return "retry"
        log.error("message is dead", extra={"subject": m.subject, "consumer": name, "attempts": meta.num_delivered, "err": describe(cause)})
        # nats-py has no way to give the reason, which the broker shows in its advisory.
        await self._answer(m, self._nc.publish(m.reply, b"+TERM " + dead["X-Dead-Reason"].encode()))
        return "dead"


class Room:
    """Places for messages in progress. One that runs alone takes them all."""

    def __init__(self, size: int):
        self._size = self._free = size
        self._turn = asyncio.Lock()
        self._changed = asyncio.Condition()

    @asynccontextmanager
    async def take(self, alone: bool) -> AsyncIterator[None]:
        need = self._size if alone else 1
        # First come, first served: otherwise the small ones never leave room for one that needs everything.
        async with self._turn, self._changed:
            await self._changed.wait_for(lambda: self._free >= need)
            self._free -= need
        try:
            yield
        finally:
            async with self._changed:
                self._free += need
                self._changed.notify_all()


def message_id(headers: Headers) -> str:
    """Survives replays, which need an id of their own to get past the deduplication of the broker."""
    return headers.get("X-Dead-Id") or headers.get("Nats-Msg-Id") or ""


def describe(err: BaseException) -> str:
    return str(err) or type(err).__name__


def short(text: str) -> str:
    """Fits a reason in a header, which holds one line."""
    return " ".join(text.split()).encode()[:1024].decode(errors="ignore")


class KvBucket:
    """velocity.Bucket over a JetStream key-value bucket."""

    def __init__(self, kv: KeyValue):
        self._kv = kv

    @classmethod
    async def open(cls, js: JetStreamContext, name: str, megabytes: int, max_age: float) -> KvBucket:
        """A full bucket forgets the keys that nobody wrote for the longest time. The ones nats-py creates refuse writes."""
        config = StreamConfig(
            name=f"KV_{name}", subjects=[f"$KV.{name}.>"], max_msgs_per_subject=1, max_bytes=megabytes << 20, max_age=max_age,
            storage=StorageType.FILE, discard=DiscardPolicy.OLD, allow_rollup_hdrs=True, deny_delete=True, allow_direct=True,
        )  # fmt: skip

        async def declare() -> KeyValue:
            try:
                await js.add_stream(config)
            except BadRequestError:
                # An older release made it with other settings.
                await js.update_stream(config)
            return await js.key_value(name)

        return cls(await eventually("bucket " + name, declare))

    async def get(self, key: str) -> tuple[bytes, int] | None:
        try:
            entry = await self._kv.get(key)
        except NotFoundError:
            return None
        return entry.value or b"", entry.revision or 0

    async def put(self, key: str, value: bytes, revision: int) -> int:
        try:
            # A deleted key does not exist, but its mark has a revision, which only `create` finds.
            return await (self._kv.update(key, value, revision) if revision else self._kv.create(key, value))
        except KeyWrongLastSequenceError:
            raise Conflict(key) from None
