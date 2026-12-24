"""Starts the service in a pod. index.ts defines `net` and `stopping`."""

import asyncio

import podloop

podloop.install(net)  # noqa: F821

from antifraud.service import Service  # noqa: E402

stop = asyncio.Event()
asyncio.ensure_future(stopping).add_done_callback(lambda _: stop.set())  # noqa: F821
await Service(stop).run()  # noqa: F704
