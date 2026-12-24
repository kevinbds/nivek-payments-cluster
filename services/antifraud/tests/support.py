"""The real broker, the real telemetry service and the service as processes."""

import asyncio
import atexit
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from socket import socket
from typing import Any, overload
from uuid import uuid4

from antifraud.velocity import Conflict

HERE = Path(__file__).parent
SERVICE = HERE.parent


@cache
def peer() -> str:
    """The Go side of the tests, built once."""
    binary = Path(tempfile.gettempdir()) / f"antifraud-peer-{os.getpid()}"
    subprocess.run(["go", "build", "-o", str(binary), "./services/antifraud/tests/peer"], cwd=SERVICE.parent.parent, check=True)
    atexit.register(binary.unlink)
    return str(binary)


def free_port() -> int:
    with socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Backend:
    """nats-server with the streams of the system, and telemetry."""

    def __init__(self, folder: str, port: int | None = None):
        self._process = subprocess.Popen([peer(), "backend", folder, *([str(port)] if port else [])], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert self._process.stdout
        line = self._process.stdout.readline()
        if not line:
            raise RuntimeError("the backend did not start, stderr says why")
        self.addresses: dict[str, str] = json.loads(line)

    @property
    def port(self) -> int:
        return urllib.parse.urlsplit(self.addresses["nats"]).port or 0

    def stop(self) -> None:
        self._process.communicate()


class Pod:
    """The service as Linux runs it, or `script` around it."""

    def __init__(self, backend: Backend, name: str = "antifraud-1", script: str | None = None, **env: str):
        self.port = free_port()
        self.log = tempfile.TemporaryFile("w+")
        self.process = subprocess.Popen(
            [sys.executable, "-m", "antifraud"] if script is None else [sys.executable, "-c", script],
            cwd=SERVICE, stdout=self.log, stderr=subprocess.STDOUT,
            env=os.environ | {"NATS_URL": backend.addresses["nats"], "OTLP_ENDPOINT": backend.addresses["otlp"], "POD_NAME": name,
                              "LISTEN_HOST": "127.0.0.1", "PORT": str(self.port)} | env,
        )  # fmt: skip

    def said(self) -> str:
        self.log.seek(0)
        return self.log.read()

    def call(self, path: str, method: str = "GET", body: bytes | None = None) -> tuple[int, str]:
        return fetch(f"http://127.0.0.1:{self.port}{path}", method, body)

    def ready(self) -> bool:
        if self.process.poll() is not None:
            raise RuntimeError(f"the service ended with {self.process.returncode}\n{self.said()}")
        try:
            return self.call("/readyz")[0] == 200
        except OSError:
            return False

    def stop(self) -> int:
        self.process.send_signal(signal.SIGTERM)
        return self.process.wait(15)

    def kill(self) -> None:
        self.process.kill()
        self.process.wait()
        self.log.close()


def fetch(url: str, method: str = "GET", body: bytes | None = None) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(urllib.request.Request(url, body, method=method), timeout=10) as answer:
            return answer.status, answer.read().decode()
    except urllib.error.HTTPError as err:
        with err:
            return err.code, err.read().decode()


@overload
async def until[T](what: str, check: Callable[[], Awaitable[T | None]], seconds: float = 20) -> T: ...
@overload
async def until[T](what: str, check: Callable[[], T | None], seconds: float = 20) -> T: ...
async def until(what: str, check: Callable[[], Any], seconds: float = 20) -> Any:
    """The first answer of `check` that is not false."""
    end = time.monotonic() + seconds
    while True:
        answer = check()
        if isinstance(answer, Awaitable):
            answer = await answer
        if answer:
            return answer
        if time.monotonic() > end:
            raise AssertionError(f"timeout: {what}")
        await asyncio.sleep(0.02)


class MemoryBucket:
    """velocity.Bucket without a broker."""

    def __init__(self) -> None:
        self.keys: dict[str, tuple[bytes, int]] = {}
        self.writes = 0

    async def get(self, key: str) -> tuple[bytes, int] | None:
        await asyncio.sleep(0)
        return self.keys.get(key)

    async def put(self, key: str, value: bytes, revision: int) -> int:
        await asyncio.sleep(0)
        if self.keys.get(key, (b"", 0))[1] != revision:
            raise Conflict(key)
        self.writes += 1
        self.keys[key] = value, self.writes
        return self.writes


def payment(**changes: Any) -> dict[str, Any]:
    """A message of payments.requested that nobody would suspect."""
    return {
        "payment_id": str(uuid4()), "merchant_id": "shop.1", "customer_id": "cust.1", "amount": 5000, "currency": "BRL", "method": "pix",
        "country": "BR", "device_id": "phone.1", "created_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    } | changes  # fmt: skip
