"""Traces, metrics and logs to the telemetry service, over OTLP/HTTP with protobuf.

The OpenTelemetry SDK needs threads to export anything, and Pyodide has none.
It would also add 1.5 s to the start of the pod. This is the small part of it
that one service uses, with the same names as internal/otelx.

It never gets in the way: what does not fit in a bounded queue is dropped, and
when the telemetry service is gone one line in the log says so.
"""

import asyncio
import json
import logging
import platform
import secrets
import sys
import time
from bisect import bisect_left
from collections import deque
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from typing import Any

from . import otlp
from .http import post

SCOPE = "github.com/kevinbds/nivek-payments-cluster/services/antifraud"
QUEUE = 2048
BATCH_EVERY = 0.5
METRICS_EVERY = 2.0
SECONDS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
"""Histogram bounds, the same as in internal/natsx."""

RETRY = {429, 502, 503, 504}
"""The only answers after which OTLP allows to send the same data again."""

log = logging.getLogger(__name__)
_current: ContextVar[Span | None] = ContextVar("span", default=None)


@dataclass(slots=True)
class Span:
    name: str
    kind: str
    trace_id: bytes
    span_id: bytes
    parent_id: bytes
    sampled: bool
    start: int
    attributes: dict[str, Any]
    end: int = 0
    error: str = ""
    events: list[tuple[int, str, dict[str, Any]]] = field(default_factory=list)

    @property
    def traceparent(self) -> str:
        return f"00-{self.trace_id.hex()}-{self.span_id.hex()}-{int(self.sampled):02x}"

    def set(self, name: str, value: Any) -> None:
        self.attributes[name] = value

    def fail(self, err: BaseException) -> None:
        self.error = str(err) or type(err).__name__
        self.events.append((time.time_ns(), "exception", {"exception.type": type(err).__qualname__, "exception.message": str(err)}))


class Telemetry:
    def __init__(self, service: str, instance: str, version: str, endpoint: str | None):
        """Without an endpoint everything stays local."""
        self._endpoint = endpoint
        self._resource = {
            "service.name": service,
            "service.instance.id": instance,
            "service.version": version,
            "process.runtime.name": sys.implementation.name,
            "process.runtime.version": platform.python_version(),
            "process.runtime.description": sys.platform,
            "telemetry.sdk.language": "python",
            "telemetry.sdk.name": "antifraud",
        }
        self._spans: deque[Span] = deque(maxlen=QUEUE)
        self._logs: deque[otlp.LogRecord] = deque(maxlen=QUEUE)
        self._started = time.time_ns()
        self._sums: dict[str, tuple[str, dict[tuple[tuple[str, str], ...], int]]] = {}
        self._histograms: dict[str, dict[tuple[tuple[str, str], ...], otlp.Histogram]] = {}
        self._gauges: dict[str, tuple[str, str, Callable[[], float]]] = {}
        self._reachable = True

    # Traces

    @contextmanager
    def span(self, name: str, kind: str = "internal", attributes: Mapping[str, Any] | None = None, parent: str | None = None) -> Iterator[Span]:
        """Opens a span around a block. `parent` is a traceparent header; without it the span around this one is the parent."""
        above = parse_traceparent(parent) if parent else None
        if above is None and (around := _current.get()):
            above = around.trace_id, around.span_id, around.sampled
        trace_id, parent_id, sampled = above or (secrets.token_bytes(16), b"", True)
        span = Span(name, kind, trace_id, secrets.token_bytes(8), parent_id, sampled, time.time_ns(), {**(attributes or {}), **_place(sys._getframe(2))})
        token = _current.set(span)
        try:
            yield span
        except Exception as err:
            if not span.error:
                span.fail(err)
            raise
        finally:
            _current.reset(token)
            span.end = time.time_ns()
            if sampled and self._endpoint:
                self._spans.append(span)

    # Metrics

    def count(self, name: str, n: int, labels: Mapping[str, str], about: str = "") -> None:
        points = self._sums.setdefault(name, (about, {}))[1]
        key = tuple(sorted(labels.items()))
        points[key] = points.get(key, 0) + n

    def record(self, name: str, seconds: float, labels: Mapping[str, str]) -> None:
        points = self._histograms.setdefault(name, {})
        key = tuple(sorted(labels.items()))
        h = points.get(key) or points.setdefault(key, otlp.Histogram([0] * (len(SECONDS) + 1)))
        bucket = bisect_left(SECONDS, seconds)
        h.counts[bucket] += 1
        h.sum += seconds
        if (span := _current.get()) and span.sampled:
            # Lets a dashboard jump from a slow bucket to a trace.
            h.exemplars[bucket] = otlp.Exemplar(time.time_ns(), seconds, span.trace_id, span.span_id)

    def gauge(self, name: str, unit: str, read: Callable[[], float], about: str = "") -> None:
        self._gauges[name] = unit, about, read

    # Logs

    def log(self, record: logging.LogRecord) -> None:
        if not self._endpoint or record.name == __name__:
            return
        span = _current.get()
        trace_id, span_id = (span.trace_id, span.span_id) if span else (b"", b"")
        self._logs.append(otlp.LogRecord(int(record.created * 1e9), record.levelno, record.levelname, record.getMessage(), extras(record), trace_id, span_id))

    # Export

    async def run(self) -> None:
        """Sends in the background until it is cancelled."""
        if not self._endpoint:
            return
        due = 0.0
        while True:
            await asyncio.sleep(BATCH_EVERY)
            await self._send_queue("traces", self._spans, otlp.traces)
            await self._send_queue("logs", self._logs, otlp.logs)
            if time.monotonic() >= due:
                due = time.monotonic() + METRICS_EVERY
                await self._send_metrics()

    async def flush(self) -> None:
        """The last words. Call it after everything else ended."""
        if self._endpoint:
            await asyncio.gather(self._send_queue("traces", self._spans, otlp.traces), self._send_queue("logs", self._logs, otlp.logs), self._send_metrics())

    async def _send_queue[T](self, signal: str, queue: deque[T], encode: Callable[[Mapping[str, Any], str, list[T]], bytes]) -> None:
        while queue:
            batch = [queue.popleft() for _ in range(min(len(queue), 512))]
            if not await self._send(signal, encode(self._resource, SCOPE, batch)):
                # Back to the front, as many as fit with what arrived meanwhile.
                room = QUEUE - len(queue)
                queue.extendleft(reversed(batch[max(0, len(batch) - room) :]))
                return

    async def _send_metrics(self) -> None:
        gauges = {name: (unit, about, read()) for name, (unit, about, read) in self._gauges.items()}
        await self._send("metrics", otlp.metrics(self._resource, SCOPE, self._started, time.time_ns(), self._sums, self._histograms, SECONDS, gauges))

    async def _send(self, signal: str, body: bytes) -> bool:
        """False when the same data should be sent again later."""
        try:
            async with asyncio.timeout(5):
                status = await post(f"{self._endpoint}/v1/{signal}", body, "application/x-protobuf")
        except (OSError, EOFError, TimeoutError, ValueError) as err:
            status, reason = 503, repr(err)
        else:
            reason = f"status {status}"
        if (status < 300) != self._reachable:
            self._reachable = status < 300
            if self._reachable:
                log.info("telemetry is back")
            else:
                log.warning("telemetry is lost for now", extra={"err": reason})
        return status not in RETRY


def parse_traceparent(text: str) -> tuple[bytes, bytes, bool] | None:
    """https://www.w3.org/TR/trace-context/. Newer versions may add fields at the end."""
    parts = text.split("-")
    try:
        version, trace_id, span_id, flags = (bytes.fromhex(p) for p in parts[:4])
    except ValueError:
        return None
    if [len(version), len(trace_id), len(span_id), len(flags)] != [1, 16, 8, 1] or version == b"\xff" or not any(trace_id) or not any(span_id):
        return None
    if version == b"\0" and len(parts) != 4:
        return None
    return trace_id, span_id, bool(flags[0] & 1)


_PACKAGE = Path(__file__).parent


@cache
def _describe_code(code: Any, line: int) -> dict[str, Any]:
    file = Path(code.co_filename)
    path = f"services/antifraud/antifraud/{file.name}" if file.parent == _PACKAGE else str(file)
    return {"code.function.name": f"antifraud.{file.stem}.{code.co_qualname}", "code.file.path": path, "code.line.number": line}


def _place(frame: Any) -> dict[str, Any]:
    """The line of this repository that opened a span, so the trace view can show its source."""
    while frame.f_code.co_filename.endswith("contextlib.py"):
        frame = frame.f_back
    return _describe_code(frame.f_code, frame.f_lineno)


_STANDARD = set(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName"}


def extras(record: logging.LogRecord) -> dict[str, Any]:
    found = {k: v for k, v in vars(record).items() if k not in _STANDARD}
    if record.exc_info and record.exc_info[1]:
        found["err"] = logging.Formatter().formatException(record.exc_info)
    return found


class JsonLines(logging.Handler):
    """The console format of the Go services, and a copy of each record to telemetry."""

    def __init__(self, telemetry: Telemetry, service: str, pod: str):
        super().__init__()
        self._telemetry, self._identity = telemetry, {"service": service, "pod": pod}

    def emit(self, record: logging.LogRecord) -> None:
        at = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z"
        level = "WARN" if record.levelno == logging.WARNING else record.levelname
        print(json.dumps({"time": at, "level": level, "msg": record.getMessage(), **self._identity, **extras(record)}, default=str), flush=True)
        self._telemetry.log(record)
