"""Starts the service in a pod. index.ts defines net, stopping, prefix and submit."""

import asyncio
import json

import podloop

podloop.install(net)  # noqa: F821

from antifraud.model import signals  # noqa: E402
from antifraud.registry import Score  # noqa: E402
from antifraud.service import Service  # noqa: E402


class BrowserService(Service):
    async def predict(self, registry, payment, velocity):
        if not prefix or not payment.device_id.startswith(prefix) or not registry.is_builtin:  # noqa: F821
            return await registry.score(payment, velocity)

        # Only logistic-1 knows this vector. Keep the history here, even on a
        # retry. The two hard rules need one bit each.
        features = [*signals(payment, velocity).values(), int(velocity.device_customers_1h >= 5), int(velocity.customer_repeats_10m >= 5)]
        candidate = await submit(payment.payment_id, payment.device_id, json.dumps(features))  # noqa: F821
        reference = await registry.score(payment, velocity)
        if candidate is None:
            return reference

        # A model might have changed while the request was in flight.
        result = json.loads(candidate.text)
        proposed = Score(result["score"], result["decision"], result["reasons"], reference.model)
        valid = registry.is_builtin and proposed == reference
        candidate.checked(valid)
        return proposed if valid else reference


stop = asyncio.Event()
asyncio.ensure_future(stopping).add_done_callback(lambda _: stop.set())  # noqa: F821
await BrowserService(stop).run()  # noqa: F704
