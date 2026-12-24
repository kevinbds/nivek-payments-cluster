"""Invents payments to train and test the model with.

SYNTHETIC DATA. No payment here ever happened. The shapes come from the usual
descriptions of card fraud, and the honest side is made to look like it now and
then: people buy new phones, travel, split a bill in equal parts and share a
tablet. Without that overlap the problem would be trivial.
"""

import random
from collections import defaultdict, deque
from collections.abc import Iterator
from dataclasses import dataclass
from math import exp
from uuid import UUID

from antifraud.payment import Payment
from antifraud.registry import Case
from antifraud.velocity import CUSTOMER_EVENTS, DEVICE_EVENTS, Event, event, features

HOME = ["BR"] * 8 + ["PT", "AR", "US"]
ABROAD = ["RU", "NG", "VN", "RO", "US", "PT", "CN"]


@dataclass
class Customer:
    id: str
    device: str
    country: str
    spends: float
    """Typical amount in minor units."""


class World:
    """Payments in order of time, each with the velocity the service would see."""

    def __init__(self, seed: int, customers: int = 400, per_hour: float = 900, fraud: float = 0.012):
        self._rng = random.Random(seed)
        self._gap = 3600 / per_hour
        self._fraud = fraud
        self._serial = 0
        self._customers = [self._customer() for _ in range(customers)]
        self._shared = [self._name("tablet") for _ in range(6)]

    def cases(self, count: int) -> Iterator[Case]:
        of_customer: dict[str, deque[Event]] = defaultdict(lambda: deque(maxlen=CUSTOMER_EVENTS))
        of_device: dict[str, deque[Event]] = defaultdict(lambda: deque(maxlen=DEVICE_EVENTS))
        queue: list[tuple[Payment, bool]] = []
        now = 1_750_000_000.0
        for _ in range(count):
            now += self._rng.expovariate(1 / self._gap)
            if not queue or queue[0][0].created_at > now:
                episode = self._fraud_episode(now) if self._rng.random() < self._fraud else self._honest(now)
                queue = sorted([*queue, *episode], key=lambda x: x[0].created_at)
            payment, fraud = queue.pop(0)
            yield Case(payment, features(payment, of_customer[payment.customer_id], of_device[payment.device_id]), fraud)
            of_customer[payment.customer_id].append(event(payment))
            of_device[payment.device_id].append(event(payment))

    def _name(self, kind: str) -> str:
        self._serial += 1
        return f"{kind}-{self._serial}"

    def _customer(self) -> Customer:
        return Customer(self._name("customer"), self._name("phone"), self._rng.choice(HOME), 4000 * exp(self._rng.gauss(0, 1)))

    def _payment(self, at: float, c: Customer, amount: float, **changes: str) -> Payment:
        fields = {"method": "card", "country": c.country, "device_id": c.device, **changes}
        return Payment(
            payment_id=str(UUID(int=self._rng.getrandbits(128), version=4)),
            merchant_id=f"shop-{self._rng.randrange(40)}",
            customer_id=c.id,
            amount=max(100, round(amount)),
            currency="BRL",
            created_at=at,
            **fields,
        )

    def _honest(self, at: float) -> list[tuple[Payment, bool]]:
        rng = self._rng
        c = rng.choice(self._customers)
        if rng.random() < 0.01:
            self._customers[rng.randrange(len(self._customers))] = self._customer()
        if rng.random() < 0.01:
            c.device = self._name("phone")
        method = rng.choice(["card", "card", "pix", "pix", "boleto"]) if c.country == "BR" else "card"
        amount = c.spends * exp(rng.gauss(0, 0.8))
        changes: dict[str, str] = {"method": method}
        if rng.random() < 0.02:
            changes["country"] = rng.choice(ABROAD)  # travelling
        if rng.random() < 0.02:
            changes["device_id"] = rng.choice(self._shared)
        if rng.random() < 0.01:
            amount *= 10  # the new fridge
        times = rng.randint(2, 4) if rng.random() < 0.02 else 1  # a bill in equal parts
        return [(self._payment(at + i * rng.uniform(5, 60), c, amount, **changes), False) for i in range(times)]

    def _fraud_episode(self, at: float) -> list[tuple[Payment, bool]]:
        rng = self._rng
        c = rng.choice(self._customers)
        device, country = self._name("device"), rng.choice(ABROAD)
        kind = rng.randrange(3)
        if kind == 0:
            # Card testing: one device tries small amounts with the cards of many people.
            victims = [rng.choice(self._customers) for _ in range(rng.randint(6, 25))]
            return [(self._payment(at + i * rng.uniform(1, 20), v, rng.uniform(100, 600), device_id=device, country=country), True) for i, v in enumerate(victims)]
        if kind == 1:
            # Account takeover: a known customer pays a lot from somewhere new.
            times = rng.randint(1, 4)
            return [(self._payment(at + i * rng.uniform(10, 300), c, c.spends * rng.uniform(3, 20), device_id=device, country=country), True) for i in range(times)]
        # Velocity: the same payment again and again from the stolen phone.
        amount = c.spends * rng.uniform(1, 3)
        return [(self._payment(at + i * rng.uniform(1, 30), c, amount), True) for i in range(rng.randint(5, 14))]
