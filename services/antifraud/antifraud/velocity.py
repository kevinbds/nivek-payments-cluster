"""What a customer and a device did shortly before a payment.

The state is the list of the last payments of each customer and of each device.
It lives in a JetStream key-value bucket and not in the pod, because:

- a restart must not forget it, or fraud only has to wait for a crash;
- replicas share it: two payments of one device may go to different pods;
- the broker is already needed to do anything here, so it adds no new way to fail.

A write names the revision it read. When another replica was faster the write
is refused and the payment is looked at again with the new state.

A payment is written before it is scored. If the pod dies after that, the
message comes back and finds itself in the list. `features` ignores the payment
itself and everything newer than it, so the second score equals the first. That
ends when newer payments have pushed older ones out of the list: a payment that
comes later than all of those is scored as if there were no history.
"""

import asyncio
import json
import logging
import re
from collections import OrderedDict
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256
from statistics import median
from typing import Protocol

from .payment import Payment

log = logging.getLogger(__name__)

MINUTES_10 = 600
HOUR = 3600

CUSTOMER_EVENTS = 32
DEVICE_EVENTS = 64
"""How many payments are remembered. Counts stop growing there."""

type Event = tuple[float, str, str, str, str, int, str]
"""created_at, payment, customer, device, country, amount, currency."""


@dataclass(frozen=True, slots=True)
class Velocity:
    customer_payments_10m: int = 0
    """Earlier payments of the customer in the last 10 minutes."""
    customer_repeats_10m: int = 0
    """The ones among them with exactly the same amount and device."""
    customer_history: int = 0
    """Earlier payments remembered, at any time."""
    usual_amount: float = 0
    """Median of the earlier amounts in the same currency, or 0 without history."""
    new_device: bool = False
    """The customer paid before, but never with this device."""
    new_country: bool = False
    """The customer paid before, but never from this country."""
    device_payments_10m: int = 0
    device_customers_1h: int = 0
    """Other customers that used this device in the last hour."""


def event(p: Payment) -> Event:
    return (round(p.created_at, 3), p.payment_id, p.customer_id, p.device_id, p.country, p.amount, p.currency)


def features(p: Payment, of_customer: Iterable[Event], of_device: Iterable[Event]) -> Velocity:
    now, me = event(p)[:2]
    customer = [e for e in of_customer if e[1] != me and e[0] <= now]
    device = [e for e in of_device if e[1] != me and e[0] <= now]
    recent = [e for e in customer if e[0] > now - MINUTES_10]
    amounts = [e[5] for e in customer if e[6] == p.currency]
    return Velocity(
        customer_payments_10m=len(recent),
        customer_repeats_10m=sum(e[3] == p.device_id and e[5:] == (p.amount, p.currency) for e in recent),
        customer_history=len(customer),
        usual_amount=float(median(amounts)) if amounts else 0,
        new_device=bool(customer) and all(e[3] != p.device_id for e in customer),
        new_country=bool(customer) and all(e[4] != p.country for e in customer),
        device_payments_10m=sum(e[0] > now - MINUTES_10 for e in device),
        device_customers_1h=len({e[2] for e in device if e[0] > now - HOUR} - {p.customer_id}),
    )


class Conflict(Exception):
    """The key changed since it was read."""


class Bucket(Protocol):
    """A key-value store with compare and set."""

    async def get(self, key: str) -> tuple[bytes, int] | None:
        """Value and revision."""

    async def put(self, key: str, value: bytes, revision: int) -> int:
        """Writes if the key still has this revision, 0 when it must not exist. Returns the new one."""


class VelocityStore:
    def __init__(self, bucket: Bucket, cached: int = 500):
        self._bucket = bucket
        self._cached = cached
        self._cache: OrderedDict[str, tuple[list[Event], int]] = OrderedDict()
        self.conflicts = 0

    @property
    def cached_keys(self) -> int:
        return len(self._cache)

    async def observe(self, p: Payment) -> Velocity:
        """Remembers the payment and returns what came before it."""
        customer, device = await asyncio.gather(
            self._append("customer." + key_part(p.customer_id), event(p), CUSTOMER_EVENTS),
            self._append("device." + key_part(p.device_id), event(p), DEVICE_EVENTS),
        )
        return features(p, customer, device)

    async def _append(self, key: str, new: Event, keep: int) -> list[Event]:
        while True:
            # A stale copy is harmless: the write below fails and removes it.
            events, revision = self._cache.pop(key) if key in self._cache else await self._read(key)
            if all(e[1] != new[1] for e in events):
                # Messages arrive out of order.
                events = sorted([*events, new])[-keep:]
                try:
                    revision = await self._bucket.put(key, json.dumps(events, separators=(",", ":")).encode(), revision)
                except Conflict:
                    self.conflicts += 1
                    continue
            self._cache[key] = events, revision
            if len(self._cache) > self._cached:
                self._cache.popitem(last=False)
            return events

    async def _read(self, key: str) -> tuple[list[Event], int]:
        found = await self._bucket.get(key)
        if found is None:
            return [], 0
        try:
            events = json.loads(found[0])
            if not isinstance(events, list) or not all(isinstance(e, list) and len(e) == 7 for e in events):
                raise ValueError("not a list of events")
        except ValueError as err:
            # Another release may use another format. The next write replaces it, and until then this key has no history.
            log.warning("a stored history cannot be read, starting a new one", extra={"err": repr(err)})
            events = []
        return [tuple(e) for e in events], found[1]


_SAFE = re.compile(r"[-_a-zA-Z0-9]+")


def key_part(text: str) -> str:
    """A name for a key. Ids may have dots, which separate the parts of a key, and older data may have anything."""
    if _SAFE.fullmatch(text):
        return text
    return "=" + sha256(text.encode()).hexdigest()[:32]
