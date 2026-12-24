"""The small HTTP server and client, over real sockets."""

import asyncio
import logging
import unittest

from antifraud.http import MAX_BODY, Request, Response, post, serve


class HttpTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.seen: list[Request] = []

        async def app(r: Request) -> Response:
            self.seen.append(r)
            if r.path == "/broken":
                raise RuntimeError("boom")
            return Response.text(f"{r.method} {r.path} {len(r.body)}")

        server = await serve(app, "127.0.0.1", 0)
        self.addCleanup(server.close)
        self.port = server.sockets[0].getsockname()[1]

    async def exchange(self, *parts: bytes) -> bytes:
        """Sends the parts, one packet each, and reads until the server closes."""
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        try:
            for part in parts:
                writer.write(part)
                await writer.drain()
                await asyncio.sleep(0)
            writer.write_eof()
            async with asyncio.timeout(5):
                return await reader.read()
        finally:
            writer.close()

    async def test_several_requests_on_a_connection_split_anywhere(self) -> None:
        text = b"POST /a?x=1 HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhelloPUT /b HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2;x=y\r\nde\r\n0\r\nt: v\r\n\r\nHEAD /c HTTP/1.1\r\n\r\nGET /d HTTP/1.1\r\nConnection: close\r\n\r\n"
        for parts in ([text], [text[i : i + 1] for i in range(len(text))]):
            self.seen.clear()
            answer = await self.exchange(*parts)
            self.assertEqual([(r.method, r.path, r.body) for r in self.seen], [("POST", "/a", b"hello"), ("PUT", "/b", b"abcde"), ("HEAD", "/c", b""), ("GET", "/d", b"")])
            self.assertEqual(answer.count(b"HTTP/1.1 200 OK"), 4)
            self.assertNotIn(b"HEAD /c 0", answer)
            self.assertTrue(answer.endswith(b"GET /d 0\n"))

    async def test_refuses_bad_requests_and_closes(self) -> None:
        for request, status in {
            b"hello\r\n\r\n": 400,
            b"GET http://h/ HTTP/1.1\r\n\r\n": 400,
            b"GET / HTTP/2.0\r\n\r\n": 400,
            b"GET / HTTP/1.1\r\nbad header\r\n\r\n": 400,
            b"GET / HTTP/1.1\r\nname : v\r\n\r\n": 400,
            b"POST / HTTP/1.1\r\ncontent-length: -1\r\n\r\n": 400,
            b"POST / HTTP/1.1\r\ncontent-length: 3\r\ntransfer-encoding: chunked\r\n\r\nabc": 400,
            b"POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\nzz\r\n": 400,
            b"POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n-5\r\n": 413,
            b"POST / HTTP/1.1\r\ncontent-length: %d\r\n\r\n" % (MAX_BODY + 1): 413,
            b"POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n%x\r\n" % (MAX_BODY + 1): 413,
            b"GET / HTTP/1.1\r\nx: " + b"y" * 70_000 + b"\r\n\r\n": 431,
        }.items():
            with self.subTest(request[:60]):
                # What follows a request that cannot be read is not another request.
                answer = await self.exchange(request + b"GET /next HTTP/1.1\r\n\r\n")
                self.assertTrue(answer.startswith(b"HTTP/1.1 %d " % status), answer)
                self.assertIn(b"connection: close", answer)
        self.assertEqual(self.seen, [])

    async def test_an_error_of_the_service_is_a_500_and_the_connection_stays(self) -> None:
        answer = await self.exchange(b"GET /broken HTTP/1.1\r\n\r\nGET /fine HTTP/1.1\r\n\r\n")
        self.assertRegex(answer, rb"(?s)^HTTP/1.1 500 .*HTTP/1.1 200 .*GET /fine 0\n$")
        self.assertNotIn(b"boom", answer)

    async def test_a_client_that_stops_in_the_middle(self) -> None:
        self.assertEqual(await self.exchange(b"POST / HTTP/1.1\r\ncontent-length: 10\r\n\r\nabc"), b"")
        self.assertEqual(self.seen, [])

    async def test_waits_for_permission_to_send_a_body(self) -> None:
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        self.addCleanup(writer.close)
        writer.write(b"PUT / HTTP/1.1\r\nexpect: 100-continue\r\ncontent-length: 2\r\n\r\n")
        self.assertEqual(await reader.readuntil(b"\r\n\r\n"), b"HTTP/1.1 100 Continue\r\n\r\n")
        writer.write(b"hi")
        self.assertIn(b"200 OK", await reader.readuntil(b"\r\n\r\n"))

    async def test_post(self) -> None:
        self.assertEqual(await post(f"http://127.0.0.1:{self.port}/v1/traces", b"x" * 100_000, "application/x-protobuf"), 200)
        self.assertEqual((self.seen[0].path, len(self.seen[0].body)), ("/v1/traces", 100_000))


if __name__ == "__main__":
    unittest.main()
