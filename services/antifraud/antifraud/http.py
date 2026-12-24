"""HTTP/1.1 on asyncio streams: enough for probes, a small API and OTLP."""

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

MAX_BODY = 1 << 20
IDLE = 60
"""Seconds a connection may wait for its next request, or for the rest of one."""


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
        try:
            while await _exchange(app, reader, writer):
                pass
        except (OSError, EOFError, TimeoutError, asyncio.LimitOverrunError):
            pass  # The other side is gone or silent.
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
            response = await app(Request(method, urlsplit(target).path, body))
        except Exception:
            log.exception("request failed", extra={"method": method, "target": target})
            response = Response.text("internal error", 500)
    head = [f"HTTP/1.1 {response.status} {HTTPStatus(response.status).phrase}", f"content-type: {response.type}", f"content-length: {len(response.body)}"]
    head += [f"{k}: {v}" for k, v in response.headers.items()]
    if not keep:
        head.append("connection: close")
    writer.write("\r\n".join([*head, "", ""]).encode() + (b"" if method == "HEAD" else response.body))
    await writer.drain()
    return keep


async def post(url: str, body: bytes, content_type: str) -> int:
    """Sends the body over a new connection and returns the status."""
    parts = urlsplit(url)
    reader, writer = await asyncio.open_connection(parts.hostname, parts.port or 80)
    try:
        head = f"POST {parts.path} HTTP/1.1\r\nhost: {parts.netloc}\r\ncontent-type: {content_type}\r\ncontent-length: {len(body)}\r\nconnection: close\r\n\r\n"
        writer.write(head.encode() + body)
        await writer.drain()
        start, _ = await _head(reader)
        # Reading to the end tells the server that nothing was lost.
        await reader.read()
        return int(start.split(" ", 2)[1])
    finally:
        writer.close()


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
        headers[name.lower()] = value.strip()
    return start, headers


def _request_line(line: str) -> tuple[str, str, str]:
    parts = line.split(" ")
    if len(parts) != 3 or not parts[1].startswith("/") or parts[2] not in ("HTTP/1.1", "HTTP/1.0"):
        raise BadMessage("bad request line")
    return parts[0], parts[1], parts[2]


async def _body(reader: asyncio.StreamReader, headers: dict[str, str]) -> bytes:
    length, encoding = headers.get("content-length"), headers.get("transfer-encoding")
    if encoding is None:
        if length is None:
            return b""
        if not length.isascii() or not length.isdigit():
            raise BadMessage("bad content-length")
        return await reader.readexactly(_allowed(int(length)))
    if length is not None or encoding.lower() != "chunked":
        raise BadMessage("bad transfer-encoding")
    body = b""
    while True:
        line = (await reader.readuntil(b"\r\n")).split(b";")[0].strip()
        try:
            size = int(line, 16)
        except ValueError:
            raise BadMessage("bad chunk") from None
        if size == 0:
            while await reader.readuntil(b"\r\n") != b"\r\n":
                pass
            return body
        _allowed(len(body) + size)
        body += (await reader.readexactly(size + 2))[:-2]


def _allowed(size: int) -> int:
    if not 0 <= size <= MAX_BODY:
        raise BadMessage(f"the body has more than {MAX_BODY >> 10} KiB", 413)
    return size
