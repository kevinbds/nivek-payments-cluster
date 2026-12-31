"""The antifraud service: scores every payment that is requested.

    payments.requested -> velocity -> model -> payments.scored

Environment:

    NATS_URL           default nats://nats:4222
    OTLP_ENDPOINT      default http://telemetry:4318
    OTEL_SDK_DISABLED  true keeps traces, metrics and logs local
    CONCURRENCY        payments in progress at a time, default 4
    MODEL_UPLOAD       true lets PUT /v1/model replace the model, default false
    LISTEN_HOST        default every interface
    PORT               default 8080
    POD_NAME, SERVICE_VERSION

HTTP: /healthz, /readyz, /metrics.json, GET and PUT /v1/model, POST /v1/model/rollback.
"""

import asyncio
import json
import logging
import os
import socket
from collections import Counter
from functools import partial
from typing import Any

from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.errors import Error as NatsError
from nats.js import JetStreamContext

from .http import Request, Response, serve
from .payment import InvalidPayment, Payment
from .queue import Consumer, KvBucket, Permanent, Worker, attach, connect, eventually, publish
from .registry import ModelError, NothingToRollBack, Registry, Score, test_set
from .telemetry import JsonLines, Telemetry
from .velocity import Velocity, VelocityStore

log = logging.getLogger(__name__)

SERVICE = "antifraud"
DAY = 86_400
REFRESH = 2.0
"""How often a replica looks for a model that another one activated."""


def env(name: str, default: str) -> str:
    return os.environ.get(name) or default


class Service:
    def __init__(self, stop: asyncio.Event) -> None:
        self._stop = stop
        self._pod = env("POD_NAME", "") or socket.gethostname() or "local"
        disabled = env("OTEL_SDK_DISABLED", "false").lower() == "true"
        self.telemetry = Telemetry(SERVICE, self._pod, env("SERVICE_VERSION", "dev"), None if disabled else env("OTLP_ENDPOINT", "http://telemetry:4318").rstrip("/"))
        self._uploads = env("MODEL_UPLOAD", "false").lower() == "true"
        self._registry: Registry | None = None
        self._velocity: VelocityStore | None = None
        self._nc: Client | None = None
        self._waiting = "starting"
        """What keeps the service from being ready, or nothing."""
        self._decisions: Counter[str] = Counter()

    async def run(self) -> None:
        """Works until `stop` is set, then finishes what it started. Raises when it cannot go on."""
        root = logging.getLogger()
        root.setLevel(logging.INFO)
        root.handlers = [JsonLines(self.telemetry, SERVICE, self._pod)]
        http = await serve(self.answer, os.environ.get("LISTEN_HOST"), int(env("PORT", "8080")))
        background = [asyncio.create_task(self.telemetry.run())]
        starting, stopping = asyncio.create_task(self._start()), asyncio.create_task(self._stop.wait())
        try:
            await asyncio.wait([starting, stopping], return_when=asyncio.FIRST_COMPLETED)
            if starting.done():
                worker, registry = starting.result()
                if self._uploads:
                    background.append(asyncio.create_task(self._refresh(registry)))
                self._waiting = ""
                log.info("ready", extra={"model": registry.active.id})
                await worker.run()
        finally:
            for task in (starting, stopping, *background):
                task.cancel()
            if self._nc:
                await self._hang_up(self._nc)
            await self.telemetry.flush()
            http.close()

    async def _start(self) -> tuple[Worker, Registry]:
        self._waiting = "waiting for the queue"
        self._nc = nc = await connect(env("NATS_URL", "nats://nats:4222"), f"{SERVICE}/{self._pod}")
        js = nc.jetstream()
        for stream in ("PAYMENTS", "SCORES", "DLQ"):
            # The Go services declare them. Two places with the same settings would drift apart.
            self._waiting = f"waiting for stream {stream}"
            await eventually(f"stream {stream}", partial(js.stream_info, stream))
        self._waiting = "waiting for the state"
        self._velocity = VelocityStore(await KvBucket.open(js, "antifraud_velocity", megabytes=16, max_age=7 * DAY))
        self._registry = registry = Registry(await KvBucket.open(js, "antifraud_model", megabytes=2, max_age=0))
        if self._uploads:
            # Otherwise the source in the bucket is never read: anyone who reaches the broker can write there.
            await eventually("model", registry.refresh)
        spec = Consumer("PAYMENTS", SERVICE, "payments.requested", int(env("CONCURRENCY", "4")))
        await eventually(f"consumer {SERVICE}", partial(attach, js, spec))
        return Worker(nc, self.telemetry, spec, partial(self._handle, js), self._stop), registry

    async def _hang_up(self, nc: Client) -> None:
        try:
            # The last answers are still in a buffer.
            await nc.flush(timeout=2)
            await nc.close()
        except (NatsError, OSError) as err:
            log.warning("the last answers may be lost, their messages will come back", extra={"err": repr(err)})

    async def _handle(self, js: JetStreamContext, m: Msg) -> None:
        data = await self.score(m.data)
        await publish(js, self.telemetry, "payments.scored", f"scored:{data['payment_id']}", json.dumps(data).encode())
        self._decisions[data["decision"]] += 1
        self.telemetry.count("antifraud.decisions", 1, {"decision": data["decision"], "model": data["model"]}, "Payments by decision of the model")

    async def score(self, message: bytes) -> dict[str, Any]:
        assert self._velocity and self._registry
        try:
            payment = Payment.parse(message)
        except InvalidPayment as err:
            raise Permanent(str(err)) from None
        with self.telemetry.span("score payment", attributes={"payment.id": payment.payment_id}) as span:
            velocity = await self._velocity.observe(payment)
            score = await self.predict(self._registry, payment, velocity)
            span.set("antifraud.score", score.value)
            span.set("antifraud.decision", score.decision)
            span.set("antifraud.reasons", score.reasons)
            span.set("antifraud.model", score.model)
            if span.sampled:  # the same rule as payments.Log
                log.info("payment scored", extra={"payment_id": payment.payment_id, "score": score.value, "decision": score.decision, "reasons": score.reasons, "model": score.model})
        return {"payment_id": payment.payment_id, "score": score.value, "decision": score.decision, "reasons": score.reasons, "model": score.model}

    async def predict(self, registry: Registry, payment: Payment, velocity: Velocity) -> Score:
        return await registry.score(payment, velocity)

    async def _refresh(self, registry: Registry) -> None:
        while True:
            await asyncio.sleep(REFRESH)
            try:
                await registry.refresh()
            except Exception as err:
                log.warning("cannot read the active model", extra={"err": repr(err)})

    # HTTP

    @property
    def _not_ready(self) -> str:
        return "stopping" if self._stop.is_set() else self._waiting

    async def answer(self, r: Request) -> Response:
        match r.path, r.method:
            case "/healthz", "GET" | "HEAD":
                return Response.text("ok")
            case "/readyz", "GET" | "HEAD":
                return Response.text(self._not_ready, 503) if self._not_ready else Response.text("ok")
            case "/metrics.json", "GET":
                return Response.json(self._metrics())
            case "/v1/model", "GET" if self._registry:
                active = self._registry.active
                return Response.json({"model": active.id, "threshold": active.threshold, "builtin": self._registry.is_builtin, "upload": self._uploads, "source": active.source})
            case ("/v1/model", "PUT") | ("/v1/model/rollback", "POST") if not self._uploads:
                return Response.text("this deployment does not accept models: MODEL_UPLOAD is not true", 403)
            case "/v1/model", "PUT" if self._registry:
                return await self._activate(self._registry, r.body)
            case "/v1/model/rollback", "POST" if self._registry:
                try:
                    await self._registry.rollback("asked over HTTP")
                except NothingToRollBack:
                    return Response.json({"error": "the model of the image is already in use"}, 409)
                return Response.json({"model": self._registry.active.id})
            case ("/healthz" | "/readyz" | "/metrics.json" | "/v1/model" | "/v1/model/rollback"), _:
                return Response.text("method not allowed", 405) if self._registry else Response.text(self._not_ready, 503)
        return Response.text("not found", 404)

    async def _activate(self, registry: Registry, body: bytes) -> Response:
        try:
            report = await registry.activate(body.decode())
        except UnicodeDecodeError:
            return Response.json({"error": "the source is not UTF-8"}, 422)
        except ModelError as err:
            return Response.json({"error": str(err), "test": err.report, "model": registry.active.id}, 422)
        return Response.json({"model": registry.active.id, "test": report})

    def _metrics(self) -> dict[str, Any]:
        return {
            "ready": not self._not_ready,
            "decisions": dict(self._decisions),
            "model": self._registry and {"active": self._registry.active.id, "builtin": self._registry.is_builtin, "rollbacks": self._registry.rollbacks, "test_payments": len(test_set())},
            "velocity": self._velocity and {"conflicts": self._velocity.conflicts, "cached_keys": self._velocity.cached_keys},
        }
