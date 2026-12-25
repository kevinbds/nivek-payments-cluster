"""HTTP/1.1 on asyncio streams: enough for probes, a small API and OTLP."""

import asyncio
import json
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

MAX_BODY = 1 << 20
IDLE = 60
"""Seconds a connection may wait for its next request, for the rest of one, or for the other side to read an answer."""


@dataclass(frozen=True, slots=True)
class Request:
    method: str
    path: str
    body: bytes


@dataclass(frozen=True, slots=True)
class Response:
    status: int
    body: bytes = b""
    type: str = "text/plain; charset=utf-8"
    headers: dict[str, str] = field(default_factory=dict)

    @classmethod
    def json(cls, value: Any, status: int = 200) -> Response:
        return cls(status, json.dumps(value).encode() + b"\n", "application/json")

    @classmethod
    def text(cls, value: str, status: int = 200) -> Response:
        return cls(status, value.encode() + b"\n")


type App = Callable[[Request], Awaitable[Response]]


class BadMessage(ValueError):
    """The other side does not speak HTTP/1.1 correctly."""

    def __init__(self, text: str, status: int = 400):
        super().__init__(text)
        self.status = status


async def serve(app: App, host: str | None, port: int) -> asyncio.Server:
    async def connected(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # drain() then waits for all of an answer. What is left when a client ends its side would stay until it reads.
        writer.transport.set_write_buffer_limits(0)
        try:
            while await _exchange(app, reader, writer):
                pass
        except TimeoutError:
            # The other side is silent. close() alone would wait until it has read the rest of the answer.
            writer.transport.abort()
        except (OSError, EOFError, asyncio.LimitOverrunError):
            pass  # The other side is gone.
        finally:
            writer.close()

    return await asyncio.start_server(connected, host, port)


async def _exchange(app: App, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> bool:
    """One request and its response. False when the connection should end."""
    keep, method = True, ""
    try:
        async with asyncio.timeout(IDLE):
            start, headers = await _head(reader)
            method, target, version = _request_line(start)
            keep = version == "HTTP/1.1" and headers.get("connection", "").lower() != "close"
            if headers.get("expect", "").lower() == "100-continue":
                writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
            body = await _body(reader, headers)
    except BadMessage as err:
        keep, response = False, Response.text(str(err), err.status)
    else:
        try:
            response = await app(Request(method, target.partition("?")[0], body))
        except Exception:
            log.exception("request failed", extra={"method": method, "target": target})
            response = Response.text("internal error", 500)
    head = [f"HTTP/1.1 {response.status} {HTTPStatus(response.status).phrase}", f"content-type: {response.type}", f"content-length: {len(response.body)}"]
    head += [f"{k}: {v}" for k, v in response.headers.items()]
    if not keep:
        head.append("connection: close")
    writer.write("\r\n".join([*head, "", ""]).encode() + (b"" if method == "HEAD" else response.body))
    async with asyncio.timeout(IDLE):
        await writer.drain()
    return keep


async def post(url: str, body: bytes, content_type: str) -> int:
    """Sends the body over a new connection and returns the status."""
    parts = urlsplit(url)
    secure = parts.scheme == "https"
    reader, writer = await asyncio.open_connection(parts.hostname, parts.port or (443 if secure else 80), ssl=secure or None)
    try:
        head = f"POST {parts.path} HTTP/1.1\r\nhost: {parts.netloc}\r\ncontent-type: {content_type}\r\ncontent-length: {len(body)}\r\nconnection: close\r\n\r\n"
        writer.write(head.encode() + body)
        await writer.drain()
        start, _ = await _head(reader)
        status = re.fullmatch(r"HTTP/1\.[01] ([1-5][0-9][0-9])( .*)?", start)
        if not status:
            raise BadMessage("bad status line")
        # Reading to the end tells the server that nothing was lost.
        await reader.read()
        return int(status[1])
    finally:
        # After a failure close() would keep the body until the other side has read it.
        writer.transport.abort()


async def _head(reader: asyncio.StreamReader) -> tuple[str, dict[str, str]]:
    try:
        raw = await reader.readuntil(b"\r\n\r\n")
    except asyncio.LimitOverrunError:
        raise BadMessage("the headers are too long", 431) from None
    start, *lines = raw.decode("latin-1").split("\r\n")[:-2]
    headers: dict[str, str] = {}
    for line in lines:
        name, colon, value = line.partition(":")
        if not colon or not name or name != name.strip():
            raise BadMessage("bad header")
        name = name.lower()
        if name in headers and name in ("content-length", "transfer-encoding"):
            raise BadMessage(f"more than one {name}")
        headers[name] = value.strip()
    return start, headers


def _request_line(line: str) -> tuple[str, str, str]:
    parts = line.split(" ")
    if len(parts) != 3 or not parts[1].startswith("/") or parts[2] not in ("HTTP/1.1", "HTTP/1.0"):
        raise BadMessage("bad request line")
    return parts[0], parts[1], parts[2]


_HEX = re.compile(rb"[0-9A-Fa-f]+")


async def _body(reader: asyncio.StreamReader, headers: dict[str, str]) -> bytes:
    length, encoding = headers.get("content-length"), headers.get("transfer-encoding")
    if encoding is None:
        if length is None:
            return b""
        # int() refuses more than some thousand digits with an error of its own.
        if not length.isascii() or not length.isdigit() or len(length) > 20:
            raise BadMessage("bad content-length")
        return await reader.readexactly(_allowed(int(length)))
    if length is not None or encoding.lower() != "chunked":
        raise BadMessage("bad transfer-encoding")
    body = bytearray()
    while True:
        digits = (await reader.readuntil(b"\r\n"))[:-2].partition(b";")[0].rstrip(b" \t")
        # int() alone would also take 0x3, 1_0 and +5.
        if not _HEX.fullmatch(digits):
            raise BadMessage("bad chunk")
        size = int(digits, 16)
        if size == 0:
            while await reader.readuntil(b"\r\n") != b"\r\n":
                pass
            return bytes(body)
        _allowed(len(body) + size)
        chunk = await reader.readexactly(size + 2)
        if not chunk.endswith(b"\r\n"):
            raise BadMessage("bad chunk")
        body += chunk[:-2]


def _allowed(size: int) -> int:
    if not 0 <= size <= MAX_BODY:
        raise BadMessage(f"the body has more than {MAX_BODY >> 10} KiB", 413)
    return size
