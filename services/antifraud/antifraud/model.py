"""The fraud score of a payment.

This file can be replaced while the service runs: PUT /v1/model with new source.
It must define `score(payment, velocity)`, which returns the probability of
fraud, from 0 to 1, and the reasons, strongest first. NAME and THRESHOLD are
optional. antifraud/payment.py and antifraud/velocity.py list the fields.

The score is a logistic regression with a few rules on top. The weights were
trained by training/train.py with synthetic payments: nobody ever paid with
these cards, so the numbers say how the model works and nothing about real fraud.
"""

from math import exp, log2

from antifraud.payment import Payment
from antifraud.velocity import Velocity

NAME = "logistic-1"

THRESHOLD = 0.5
"""A payment with this score or more is declined."""

BIAS = -11.49

# What each signal is worth. A weight of 1 multiplies the odds of fraud by 2.7.
WEIGHTS = {
    "card": 6.08,
    "amount": 0.35,
    "amount_above_usual": 1.4,
    "new_device": 3.55,
    "new_country": 2.73,
    "many_payments": 3.4,
    "repeated_payment": 3.62,
    "shared_device": -0.17,
}

# Rough value of one unit in BRL, only to compare sizes.
BRL = {"BRL": 1.0, "USD": 5.5, "EUR": 6.0}


def signals(payment: Payment, velocity: Velocity) -> dict[str, float]:
    """Numbers from 0 to about 3 that grow with the suspicion."""
    usual = velocity.usual_amount or payment.amount
    reais = payment.amount / 100 * BRL.get(payment.currency, 1.0)
    return {
        "card": float(payment.method == "card"),
        "amount": min(log2(1 + reais / 100), 6) / 2,
        "amount_above_usual": min(max(log2(payment.amount / usual), 0), 6) / 2,
        "new_device": float(velocity.new_device),
        "new_country": float(velocity.new_country),
        "many_payments": min(max(velocity.customer_payments_10m, velocity.device_payments_10m), 12) / 4,
        "repeated_payment": min(velocity.customer_repeats_10m, 8) / 4,
        "shared_device": min(velocity.device_customers_1h, 6) / 2,
    }


def score(payment: Payment, velocity: Velocity) -> tuple[float, list[str]]:
    found = signals(payment, velocity)
    weight = {name: WEIGHTS[name] * value for name, value in found.items()}
    probability = 1 / (1 + exp(-BIAS - sum(weight.values())))
    reasons = sorted((name for name in found if weight[name] > 0.7), key=lambda name: -weight[name])

    # Rules for what is certain enough to need no arithmetic.
    if velocity.device_customers_1h >= 5:
        return max(probability, 0.97), ["card_testing", *reasons]
    if velocity.customer_repeats_10m >= 5:
        return max(probability, 0.95), ["repeated_payment", *(r for r in reasons if r != "repeated_payment")]
    return probability, reasons
