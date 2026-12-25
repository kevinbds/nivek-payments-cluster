"""The payment that arrives in payments.requested (PaymentRequested in docs/contracts.md)."""

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID


class InvalidPayment(ValueError):
    """No retry can fix the message."""


@dataclass(frozen=True, slots=True)
class Payment:
    payment_id: str
    merchant_id: str
    customer_id: str
    amount: int
    """Minor units: 1050 is 10.50."""
    currency: str
    method: str
    country: str
    device_id: str
    created_at: float
    """Seconds since 1970, from the clock of payments-api."""

    @classmethod
    def parse(cls, data: bytes) -> Payment:
        try:
            body: Any = json.loads(data)
        except ValueError as err:
            raise InvalidPayment(f"not JSON: {err}") from None
        if not isinstance(body, dict):
            raise InvalidPayment("not a JSON object")

        def text(name: str) -> str:
            value = body.get(name)
            if not isinstance(value, str) or not value:
                raise InvalidPayment(f"{name} must be text, not {value!r:.100}")
            return value

        amount = body.get("amount")
        if type(amount) is not int or amount <= 0:
            raise InvalidPayment(f"amount must be a positive integer, not {amount!r:.100}")
        if amount >= 2**63:
            # The history would keep it, and then no payment of the customer could be scored.
            raise InvalidPayment(f"amount must fit in 64 bits, not {amount!r:.100}")
        try:
            payment_id = str(UUID(text("payment_id")))
            created_at = datetime.fromisoformat(text("created_at"))
        except InvalidPayment:
            raise
        except ValueError as err:
            raise InvalidPayment(str(err)) from None
        if created_at.tzinfo is None:
            raise InvalidPayment("created_at has no time zone")
        return cls(
            payment_id=payment_id,
            merchant_id=text("merchant_id"),
            customer_id=text("customer_id"),
            amount=amount,
            currency=text("currency"),
            method=text("method"),
            country=text("country"),
            device_id=text("device_id"),
            created_at=created_at.timestamp(),
        )
