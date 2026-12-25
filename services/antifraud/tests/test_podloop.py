"""podloop.py of the browser image on CPython, with the smallest possible stand-in for the pod network."""

import asyncio
import importlib.util
import sys
import unittest
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import Mock, patch

from antifraud import http
from antifraud.http import Request, Response, post, serve
from tests.support import SERVICE


def load() -> Any:
    """Imports it with modules that exist only in Pyodide."""
    ffi = SimpleNamespace(JsException=type("JsException", (Exception,), {}), JsProxy=object, create_proxy=lambda f: Mock(side_effect=f))
    js = SimpleNamespace(Uint8Array=SimpleNamespace(new=lambda size: Mock(size=size)))
    spec = importlib.util.spec_from_file_location("podloop", SERVICE.parent.parent / "images/antifraud/podloop.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"js": js, "pyodide": ModuleType("pyodide"), "pyodide.ffi": ffi}):
        spec.loader.exec_module(module)
    return module


podloop = load()


class TransportTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.conn = Mock()
        loop = asyncio.get_running_loop()
        self.reader = asyncio.StreamReader()
        protocol = asyncio.StreamReaderProtocol(self.reader)
        self.transport = podloop.PodTransport(loop, self.conn, protocol, "peer")
        self.writer = asyncio.StreamWriter(self.transport, protocol, self.reader, loop)
        [(self.proxies, _)] = [self.conn.bind.call_args]
        _, _, self.reset = self.proxies

    def assert_ended(self) -> None:
        self.conn.close.assert_called_once()
        for proxy in self.proxies:
            proxy.destroy.assert_called_once()
        self.assertEqual(self.transport.get_write_buffer_size(), 0)

    async def test_a_reset_ends_a_connection_that_is_closing(self) -> None:
        # More than the peer takes, so close() has to wait.
        self.writer.write(b"x" * (podloop.WINDOW + 100))
        self.writer.close()
        self.conn.close.assert_not_called()
        self.reset(True)
        with self.assertRaises(ConnectionResetError):
            await asyncio.wait_for(self.writer.wait_closed(), 5)
        self.assert_ended()

    async def test_abort_does_not_wait_for_the_peer(self) -> None:
        self.writer.write(b"x" * (podloop.WINDOW + 100))
        self.writer.close()
        self.transport.abort()
        await asyncio.wait_for(self.writer.wait_closed(), 5)
        self.assert_ended()

    async def test_an_answer_that_nobody_reads_does_not_keep_the_connection(self) -> None:
        async def app(r: Request) -> Response:
            # The network takes the body, and not the few bytes of the head.
            return Response(200, b"x" * podloop.WINDOW)

        net, conn, ended = Mock(), Mock(), asyncio.Event()
        net.listen.return_value = None
        conn.close.side_effect = ended.set
        loop = asyncio.get_running_loop()
        with patch.object(loop, "create_connection"), patch.object(loop, "create_server"), patch.object(http, "IDLE", 0.1):
            podloop.install(net)
            await serve(app, None, 8080)
            _, accept = net.listen.call_args.args
            accept(conn, "peer")
            receive, _, end = conn.bind.call_args.args
            receive(Mock(to_bytes=lambda: b"GET / HTTP/1.1\r\n\r\n"))
            end(False)
            await asyncio.wait_for(ended.wait(), 5)

    async def test_there_is_no_tls(self) -> None:
        net = Mock()
        loop = asyncio.get_running_loop()
        with patch.object(loop, "create_connection"), patch.object(loop, "create_server"):
            podloop.install(net)
            # An OSError is what telemetry expects from a receiver that cannot be reached.
            with self.assertRaisesRegex(OSError, "no TLS"):
                await post("https://collector/v1/traces", b"x", "application/x-protobuf")
        net.dial.assert_not_called()


if __name__ == "__main__":
    unittest.main()
