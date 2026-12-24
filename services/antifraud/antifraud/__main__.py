"""Runs the service on CPython: python -m antifraud"""

import asyncio
import signal

from .service import Service


async def main() -> None:
    stop = asyncio.Event()
    for name in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(name, stop.set)
    await Service(stop).run()


asyncio.run(main())
