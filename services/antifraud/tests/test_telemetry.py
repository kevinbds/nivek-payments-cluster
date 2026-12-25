"""What telemetry does when nobody listens. That the data is right is in test_service.py, with the real receiver."""

import asyncio
import logging
import re
import unittest

from antifraud import http
from antifraud.http import Request, Response, serve
from antifraud.telemetry import QUEUE, Telemetry, parse_traceparent
from tests.support import free_port, until

PARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


class TelemetryTest(unittest.IsolatedAsyncioTestCase):
    async def receive(self, port: int, status: int = 200) -> tuple[asyncio.Server, list[Request]]:
        got: list[Request] = []

        async def app(r: Request) -> Response:
            got.append(r)
            return Response(status)

        server = await serve(app, "127.0.0.1", port)
        self.addCleanup(server.close)
        return server, got

    def test_traceparent(self) -> None:
        good = parse_traceparent(PARENT)
        assert good
        self.assertEqual((good[0].hex(), good[1].hex(), good[2]), ("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331", True))
        self.assertTrue(parse_traceparent("01" + PARENT[2:] + "-more"))
        for bad in ("", "x", PARENT[:-1], PARENT + "-more", "ff" + PARENT[2:], PARENT.replace("b7ad6b7169203331", "0" * 16), PARENT.replace("0af7", "zzzz")):
            with self.subTest(bad):
                self.assertIsNone(parse_traceparent(bad))

    def test_spans_have_the_right_parent(self) -> None:
        t = Telemetry("s", "i", "v", "http://127.0.0.1:1")
        with t.span("a", parent=PARENT) as a, t.span("b") as b:
            self.assertEqual((a.trace_id.hex(), a.parent_id.hex()), (PARENT[3:35], PARENT[36:52]))
            self.assertEqual((b.trace_id, b.parent_id), (a.trace_id, a.span_id))
        # A broken header starts a new trace. It does not break the message.
        with t.span("c", parent="broken") as c:
            self.assertNotEqual(c.trace_id, a.trace_id)
        with self.assertRaises(ValueError), t.span("d") as d:
            raise ValueError("no")
        self.assertEqual((d.error, d.events[0][1]), ("no", "exception"))
        # Who started the trace decided not to record it, and the next service must know.
        with t.span("e", parent=PARENT[:-2] + "00") as e:
            pass
        self.assertTrue(e.traceparent.endswith("-00"))
        self.assertNotIn(e, t._spans)

    async def test_a_lost_receiver_costs_old_data_and_nothing_else(self) -> None:
        port = free_port()
        t = Telemetry("s", "i", "v", f"http://127.0.0.1:{port}")
        running = asyncio.create_task(t.run())
        self.addCleanup(running.cancel)
        with self.assertLogs("antifraud.telemetry", logging.INFO) as logs:
            for i in range(QUEUE + 500):
                with t.span(f"span-{i:04}"):
                    pass
            self.assertEqual(len(t._spans), QUEUE)
            await until("the complaint", lambda: any("lost" in line for line in logs.output))
            # One line in the log, not one for each attempt.
            await t.flush()
            await t.flush()
            self.assertEqual(len(logs.output), 1)
            _, got = await self.receive(port)
            await until("the last span", lambda: any(b"span-2547" in r.body for r in got))
            await until("the good news", lambda: len(logs.output) == 2)
        body = b"".join(r.body for r in got if r.path == "/v1/traces")
        # The newest survive, in order and once.
        kept = [int(n) for n in re.findall(rb"span-(\d{4})", body)]
        self.assertEqual(kept, list(range(500, QUEUE + 500)))
        self.assertFalse(running.done())

    async def test_what_the_receiver_refuses_is_not_sent_again(self) -> None:
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        for status, left in ((400, 0), (503, 1)):
            port = free_port()
            await self.receive(port, status)
            t = Telemetry("s", "i", "v", f"http://127.0.0.1:{port}")
            with t.span("a"):
                pass
            await t.flush()
            self.assertEqual(len(t._spans), left, status)

    async def test_an_answer_that_is_not_http(self) -> None:
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        answer = b""

        async def connected(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            _, headers = await http._head(reader)
            await http._body(reader, headers)
            writer.write(answer + b"\r\n\r\n")
            writer.close()

        server = await asyncio.start_server(connected, "127.0.0.1", 0)
        self.addCleanup(server.close)
        t = Telemetry("s", "i", "v", f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}")
        with t.span("a"):
            pass
        for answer, left in ((b"garbage", 1), (b"HTTP/1.1", 1), (b"HTTP/1.1 ok", 1), (b"SSH-2.0 200", 1), (b"HTTP/1.1 200", 0)):
            with self.subTest(answer):
                await t.flush()
                self.assertEqual(len(t._spans), left)

    async def test_without_an_endpoint_nothing_piles_up(self) -> None:
        t = Telemetry("s", "i", "v", None)
        with t.span("a"):
            t.log(logging.makeLogRecord({"msg": "x"}))
        await t.run()
        await t.flush()
        self.assertEqual((len(t._spans), len(t._logs)), (0, 0))


if __name__ == "__main__":
    unittest.main()
