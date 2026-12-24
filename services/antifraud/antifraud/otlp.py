"""Writes the messages of OTLP in protobuf, which is little more than tags and lengths.

Field numbers: https://github.com/open-telemetry/opentelemetry-proto (v1). The
tests decode the result with the classes generated from those files.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from struct import pack
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .telemetry import Span

type Labels = tuple[tuple[str, str], ...]


@dataclass(slots=True)
class Exemplar:
    at: int
    value: float
    trace_id: bytes
    span_id: bytes


@dataclass(slots=True)
class Histogram:
    counts: list[int]
    sum: float = 0
    exemplars: dict[int, Exemplar] = field(default_factory=dict)


@dataclass(slots=True)
class LogRecord:
    at: int
    level: int
    level_name: str
    text: str
    attributes: dict[str, Any]
    trace_id: bytes
    span_id: bytes


KINDS = {"internal": 1, "server": 2, "client": 3, "producer": 4, "consumer": 5}
CUMULATIVE = 2


def varint(n: int) -> bytes:
    out = bytearray()
    n &= 0xFFFF_FFFF_FFFF_FFFF
    while n > 0x7F:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def number(tag: int, n: int) -> bytes:
    return varint(tag << 3) + varint(n)


def fixed(tag: int, n: int) -> bytes:
    return varint(tag << 3 | 1) + pack("<Q", n)


def double(tag: int, x: float) -> bytes:
    return varint(tag << 3 | 1) + pack("<d", x)


def data(tag: int, value: bytes | str) -> bytes:
    value = value.encode(errors="replace") if isinstance(value, str) else value
    return varint(tag << 3 | 2) + varint(len(value)) + value


def many(tag: int, values: Iterable[bytes]) -> bytes:
    return b"".join(data(tag, v) for v in values)


def any_value(value: Any) -> bytes:
    if isinstance(value, bool):
        return number(2, value)
    if isinstance(value, int) and -(2**63) <= value < 2**63:
        return number(3, value)
    if isinstance(value, float):
        return double(4, value)
    if isinstance(value, (list, tuple)):
        return data(5, many(1, map(any_value, value)))
    return data(1, str(value))


def attributes(tag: int, values: Mapping[str, Any]) -> bytes:
    return many(tag, (data(1, k) + data(2, any_value(v)) for k, v in values.items()))


def request(resource: Mapping[str, Any], scope: str, items: Iterable[bytes]) -> bytes:
    """All three signals have the same envelope: resource, scope, items."""
    return data(1, data(1, attributes(1, resource)) + data(2, data(1, data(1, scope)) + many(2, items)))


def traces(resource: Mapping[str, Any], scope: str, spans: list[Span]) -> bytes:
    return request(resource, scope, map(_span, spans))


def _span(s: Span) -> bytes:
    out = data(1, s.trace_id) + data(2, s.span_id)
    if s.parent_id:
        out += data(4, s.parent_id)
    out += data(5, s.name) + number(6, KINDS[s.kind]) + fixed(7, s.start) + fixed(8, s.end) + attributes(9, s.attributes)
    out += many(11, (fixed(1, at) + data(2, name) + attributes(3, values) for at, name, values in s.events))
    if s.error:
        out += data(15, data(2, s.error) + number(3, 2))
    return out


def logs(resource: Mapping[str, Any], scope: str, records: list[LogRecord]) -> bytes:
    return request(resource, scope, map(_record, records))


def _record(r: LogRecord) -> bytes:
    # The levels of Python are 10, 20, 30...; those of OTLP are 5 for debug, then 9, 13, 17, 21.
    severity = min(max(r.level // 10, 1), 5) * 4 + 1
    out = fixed(1, r.at) + number(2, severity) + data(3, r.level_name) + data(5, any_value(r.text)) + attributes(6, r.attributes)
    if r.trace_id:
        out += data(9, r.trace_id) + data(10, r.span_id)
    return out + fixed(11, r.at)


def metrics(
    resource: Mapping[str, Any],
    scope: str,
    start: int,
    now: int,
    sums: Mapping[str, tuple[str, Mapping[Labels, int]]],
    histograms: Mapping[str, Mapping[Labels, Histogram]],
    bounds: Sequence[float],
    gauges: Mapping[str, tuple[str, str, float]],
) -> bytes:
    out = []
    for name, (about, counts) in sums.items():
        points = (attributes(7, dict(labels)) + fixed(2, start) + fixed(3, now) + fixed(6, value) for labels, value in counts.items())
        out.append(data(1, name) + data(2, about) + data(7, many(1, points) + number(2, CUMULATIVE) + number(3, 1)))
    for name, series in histograms.items():
        points = (attributes(9, dict(labels)) + fixed(2, start) + fixed(3, now) + _histogram(h, bounds) for labels, h in series.items())
        out.append(data(1, name) + data(3, "s") + data(9, many(1, points) + number(2, CUMULATIVE)))
    for name, (unit, about, value) in gauges.items():
        out.append(data(1, name) + data(2, about) + data(3, unit) + data(5, data(1, fixed(3, now) + double(4, value))))
    return request(resource, scope, out)


def _histogram(h: Histogram, bounds: Sequence[float]) -> bytes:
    out = fixed(4, sum(h.counts)) + double(5, h.sum)
    out += data(6, pack(f"<{len(h.counts)}Q", *h.counts)) + data(7, pack(f"<{len(bounds)}d", *bounds))
    return out + many(8, (fixed(2, e.at) + double(3, e.value) + data(4, e.span_id) + data(5, e.trace_id) for e in h.exemplars.values()))
