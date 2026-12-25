"""asyncio streams over the pod network.

Pyodide runs asyncio on the event loop of the browser, which has no sockets.
This gives that loop `create_connection` and `create_server`, so everything
built on asyncio streams works without changes: nats-py, and the HTTP client
and server of the service. `net` is a PodNet of runtime/src/types.ts.
"""

import asyncio
from collections import deque
from collections.abc import Callable
from typing import Any, cast

from js import Uint8Array
from pyodide.ffi import JsException, JsProxy, create_proxy

WINDOW = 1 << 20
"""Bytes one side may have in flight, as in runtime/src/stream.ts."""


class PodTransport(asyncio.Transport):
    def __init__(self, loop: asyncio.AbstractEventLoop, conn: Any, protocol: asyncio.Protocol, peer: str):
        super().__init__({"peername": (peer, 0)})
        self._loop = loop
        self._conn = conn
        self._protocol = protocol
        self._room = WINDOW
        self._out: deque[memoryview] = deque()
        self._in: deque[bytes] = deque()
        self._ended: bool | None = None
        """None while the peer may still send, then whether it was a reset."""
        self._reading = True
        self._told = False
        """The protocol knows that the peer ended."""
        self._paused = False
        self._writing = True
        self._closing = False
        self._lost = False
        self._high = 64 << 10
        self._low = 16 << 10
        protocol.connection_made(self)
        self._callbacks = [create_proxy(f) for f in (self._ondata, self._oncredit, self._onclose)]
        conn.bind(*self._callbacks)

    # What the network calls

    def _ondata(self, chunk: JsProxy) -> None:
        self._in.append(chunk.to_bytes())
        self._deliver()

    def _oncredit(self, n: int) -> None:
        self._room += n
        self._flush()

    def _onclose(self, reset: bool) -> None:
        self._ended = reset
        if reset and self._closing:
            # Nobody will take what is still in the buffer, and _deliver ignores a connection that is closing.
            self._finish(ConnectionResetError("connection reset by peer"))
        self._deliver()

    def _deliver(self) -> None:
        # After a reset nobody else holds the data back, and a writer may be waiting for the news.
        while self._in and (self._reading or self._ended) and not self._closing:
            data = self._in.popleft()
            if self._ended is None:
                # Only what was read is given back, so a slow reader slows the sender down.
                self._conn.credit(len(data))
            self._protocol.data_received(data)
        if self._in or self._ended is None or self._closing:
            return
        if self._ended:
            self._finish(ConnectionResetError("connection reset by peer"))
        elif not self._told:
            self._told = True
            if not self._protocol.eof_received():
                self.close()

    # asyncio.Transport

    def get_protocol(self) -> asyncio.BaseProtocol:
        return self._protocol

    def set_protocol(self, protocol: asyncio.BaseProtocol) -> None:
        self._protocol = cast(asyncio.Protocol, protocol)

    def is_reading(self) -> bool:
        return self._reading and not self._closing

    def pause_reading(self) -> None:
        self._reading = False

    def resume_reading(self) -> None:
        if not self._reading:
            self._reading = True
            self._loop.call_soon(self._deliver)

    def set_write_buffer_limits(self, high: int | None = None, low: int | None = None) -> None:
        self._high = (64 << 10 if low is None else 4 * low) if high is None else high
        self._low = self._high // 4 if low is None else low

    def get_write_buffer_limits(self) -> tuple[int, int]:
        return self._low, self._high

    def get_write_buffer_size(self) -> int:
        return sum(map(len, self._out))

    def write(self, data: bytes | bytearray | memoryview) -> None:
        if not self._writing:
            raise RuntimeError("write after the end of the stream")
        if self._closing or not data:
            return
        self._out.append(memoryview(bytes(data)))
        self._flush()
        if not self._paused and self.get_write_buffer_size() > self._high:
            self._paused = True
            self._protocol.pause_writing()

    def can_write_eof(self) -> bool:
        return True

    def write_eof(self) -> None:
        if self._writing:
            self._writing = False
            self._flush()

    def is_closing(self) -> bool:
        return self._closing

    def close(self) -> None:
        if not self._closing:
            self._closing = True
            self._writing = False
            self._in.clear()
            self._flush()

    def abort(self) -> None:
        self._finish(None)

    def _flush(self) -> None:
        while self._out and self._room > 0 and not self._lost:
            head = self._out.popleft()
            part, rest = head[: self._room], head[self._room :]
            if rest:
                self._out.appendleft(rest)
            self._room -= len(part)
            # A new array each time, because `send` gives its buffer away.
            array = Uint8Array.new(len(part))
            array.assign(part)
            self._conn.send(array)
        if self._paused and self.get_write_buffer_size() <= self._low:
            self._paused = False
            self._protocol.resume_writing()
        if self._out or self._lost:
            return
        if self._closing:
            self._finish(None)
        elif not self._writing:
            self._conn.closeWrite()

    def _finish(self, error: Exception | None) -> None:
        if self._lost:
            return
        self._lost = self._closing = True
        self._out.clear()
        self._conn.close()
        self._loop.call_soon(self._end, error)

    def _end(self, error: Exception | None) -> None:
        # Not earlier: this may run inside one of these callbacks.
        for callback in self._callbacks:
            callback.destroy()
        self._protocol.connection_lost(error)


class PodServer(asyncio.AbstractServer):
    def __init__(self, net: Any, port: int, callback: JsProxy):
        self._net = net
        self._port = port
        self._callback: JsProxy | None = callback
        self._closed = asyncio.Event()

    def close(self) -> None:
        if self._callback:
            self._net.unlisten(self._port)
            self._callback.destroy()
            self._callback = None
            self._closed.set()

    def is_serving(self) -> bool:
        return self._callback is not None

    async def start_serving(self) -> None:
        pass

    async def serve_forever(self) -> None:
        await self._closed.wait()

    async def wait_closed(self) -> None:
        await self._closed.wait()

    def get_loop(self) -> asyncio.AbstractEventLoop:
        return asyncio.get_running_loop()


def install(net: Any) -> None:
    """Connects the running event loop to the pod network."""
    loop: Any = asyncio.get_running_loop()

    async def create_connection(factory: Callable[[], asyncio.Protocol], host: str, port: int, **options: Any):
        if options.get("ssl"):
            # An OSError, like every other reason not to get a connection.
            raise ConnectionError("the pod network has no TLS")
        dialing = net.dial(host, port)
        try:
            conn = await dialing
        except JsException as err:
            raise ConnectionRefusedError(f"{host}:{port}: {err}") from None
        except asyncio.CancelledError:
            # The connection may still arrive, and nobody would close it.
            asyncio.ensure_future(_discard(dialing))
            raise
        protocol = factory()
        return PodTransport(loop, conn, protocol, host), protocol

    async def create_server(factory: Callable[[], asyncio.Protocol], host: Any = None, port: int = 0, **options: Any):
        def accept(conn: Any, peer: str) -> None:
            PodTransport(loop, conn, factory(), peer)

        callback = create_proxy(accept)
        problem = net.listen(port, callback)
        if problem:
            callback.destroy()
            raise OSError(problem)
        return PodServer(net, port, callback)

    loop.create_connection = create_connection
    loop.create_server = create_server


async def _discard(dialing: Any) -> None:
    try:
        (await dialing).close()
    except JsException:
        pass
