"""What a payment, its history and a model say, without a broker."""

import asyncio
import json
import logging
import time
import unittest
from dataclasses import replace
from typing import Any

from antifraud.model import signals
from antifraud.payment import InvalidPayment, Payment
from antifraud.registry import MAX_EARLIER, Model, ModelError, NothingToRollBack, Registry, builtin, deadline, explained, test_set, validate
from antifraud.velocity import CUSTOMER_EVENTS, Velocity, VelocityStore, event, features, key_part
from tests.support import MemoryBucket, payment

NOW = 1_800_000_000.0


def parsed(at: float = NOW, **changes: Any) -> Payment:
    return replace(Payment.parse(json.dumps(payment(**changes)).encode()), created_at=at)


class PaymentTest(unittest.TestCase):
    def test_reads_what_the_go_services_write(self) -> None:
        p = Payment.parse(json.dumps(payment(created_at="2026-01-02T03:04:05.123456789Z", extra=1)).encode())
        self.assertAlmostEqual(p.created_at, 1767323045.123456, places=5)

    def test_names_the_field_that_is_wrong(self) -> None:
        for change in ({"amount": 0}, {"amount": True}, {"amount": 1.5}, {"amount": "10"}, {"amount": 2**63}, {"customer_id": ""}, {"device_id": None}, {"created_at": "2026-01-02T03:04:05"}):
            with self.subTest(change), self.assertRaisesRegex(InvalidPayment, next(iter(change))):
                Payment.parse(json.dumps(payment(**change)).encode())
        for data in (b"", b"[]", b"\xff", json.dumps(payment(payment_id="x")).encode(), json.dumps(payment(created_at="soon")).encode()):
            with self.subTest(data), self.assertRaises(InvalidPayment):
                Payment.parse(data)


class VelocityTest(unittest.IsolatedAsyncioTestCase):
    def test_windows(self) -> None:
        p = parsed()
        before = [event(parsed(NOW - s, device_id=d, customer_id=c, amount=a)) for s, d, c, a in ((599, "phone.1", "cust.1", 5000), (601, "phone.1", "cust.1", 5000), (10, "phone.9", "cust.1", 100))]
        v = features(p, before, before[:2])
        self.assertEqual((v.customer_payments_10m, v.customer_repeats_10m, v.customer_history, v.usual_amount), (2, 1, 3, 5000))
        self.assertEqual((v.device_payments_10m, v.new_device, v.new_country), (1, False, False))
        shared = [event(parsed(NOW - s, customer_id=c)) for s, c in ((10, "cust.2"), (3599, "cust.3"), (3601, "cust.4"), (5, "cust.1"))]
        self.assertEqual(features(p, [], shared).device_customers_1h, 2)

    async def test_the_same_message_again_sees_the_same_history(self) -> None:
        store = VelocityStore(MemoryBucket())
        for i in range(3):
            await store.observe(parsed(NOW - 30 + i))
        p = parsed()
        first = await store.observe(p)
        # Newer payments arrive before the message comes back.
        await store.observe(parsed(NOW + 1))
        self.assertEqual(await store.observe(p), first)
        self.assertEqual(first.customer_repeats_10m, 3)

    async def test_a_payment_older_than_the_list_has_no_history(self) -> None:
        store = VelocityStore(MemoryBucket())
        for i in range(3):
            await store.observe(parsed(NOW - 30 + i))
        p = parsed()
        self.assertEqual((await store.observe(p)).customer_repeats_10m, 3)
        for i in range(CUSTOMER_EVENTS):
            await store.observe(parsed(NOW + 1 + i, device_id="phone.2"))
        again = await store.observe(p)
        self.assertEqual((again.customer_payments_10m, again.customer_history, again.usual_amount, again.new_device), (0, 0, 0, False))

    async def test_a_history_of_another_format_is_replaced(self) -> None:
        for value in (b"not json", b'{"v": 2}', b"[[1, 2]]", b"[1]"):
            with self.subTest(value), self.assertLogs("antifraud.velocity", logging.WARNING):
                bucket = MemoryBucket()
                await bucket.put("customer." + key_part("cust.1"), value, 0)
                self.assertEqual((await VelocityStore(bucket).observe(parsed(NOW))).customer_history, 0)
                self.assertEqual((await VelocityStore(bucket).observe(parsed(NOW + 1))).customer_history, 1)

    async def test_replicas_do_not_lose_each_others_payments(self) -> None:
        bucket = MemoryBucket()
        stores = [VelocityStore(bucket) for _ in range(3)]
        await asyncio.gather(*(stores[i % 3].observe(parsed(NOW - i)) for i in range(30)))
        self.assertGreater(sum(s.conflicts for s in stores), 0)
        self.assertEqual((await stores[0].observe(parsed(NOW + 1))).customer_history, 30)

    async def test_what_it_remembers_has_a_limit(self) -> None:
        store = VelocityStore(MemoryBucket(), cached=4)
        # Out of order, and the newest stay.
        for i in reversed(range(CUSTOMER_EVENTS + 10)):
            await store.observe(parsed(NOW + i, amount=1000 + i))
        v = await store.observe(parsed(NOW + 100))
        self.assertEqual((v.customer_history, v.usual_amount), (CUSTOMER_EVENTS - 1, 1000 + 10 + CUSTOMER_EVENTS / 2))
        for i in range(10):
            await store.observe(parsed(customer_id=f"c{i}", device_id=f"d{i}"))
        self.assertEqual(store.cached_keys, 4)

    def test_ids_become_keys_that_never_collide(self) -> None:
        self.assertEqual(key_part("cust_1-a"), "cust_1-a")
        odd = ["a.b", "a*b", "a b", "", "é", "x" * 5 + "\n"]
        self.assertEqual(len({key_part(o) for o in odd}), len(odd))
        for o in odd:
            self.assertRegex(key_part(o), r"^=[0-9a-f]{32}$")


class ModelTest(unittest.TestCase):
    def test_the_model_of_the_image(self) -> None:
        model, report = validate(builtin().source)
        self.assertGreater(report["auc"], 0.95)
        self.assertEqual(model.id, builtin().id)
        calm, card = parsed(), parsed(method="card")
        self.assertEqual(model.score(calm, Velocity()).decision, "approve")
        self.assertEqual(model.score(card, Velocity(customer_history=9, usual_amount=5000)).decision, "approve")
        taken = Velocity(customer_history=9, usual_amount=500, new_device=True, new_country=True)
        got = model.score(card, taken)
        self.assertEqual((got.decision, got.reasons[0]), ("decline", "card"))
        self.assertIn("new_device", got.reasons)
        self.assertEqual(model.score(calm, Velocity(device_customers_1h=5)).reasons[0], "card_testing")
        self.assertEqual(model.score(calm, Velocity(customer_repeats_10m=5)).reasons.count("repeated_payment"), 1)

    def test_the_decision_is_about_the_score_in_the_event(self) -> None:
        for value, expected in ((0.49996, (0.5, "decline")), (0.49994, (0.4999, "approve"))):
            score = Model(f"def score(p, v): return {value}, []").score(parsed(), Velocity())
            self.assertEqual((score.value, score.decision), expected)

    def test_more_suspicion_never_lowers_the_score(self) -> None:
        for case in test_set()[::20]:
            before = signals(case.payment, case.velocity)
            v = case.velocity
            worse = replace(v, new_device=True, new_country=True, customer_payments_10m=v.customer_payments_10m + 3, customer_repeats_10m=v.customer_repeats_10m + 1)
            self.assertTrue(all(after >= before[name] for name, after in signals(case.payment, worse).items()))
            self.assertGreaterEqual(builtin().score(case.payment, worse).value, builtin().score(case.payment, v).value)


HEAD = "from antifraud.model import score as base\n"
GOOD = HEAD + "NAME = 'mine'\ndef score(p, v): return base(p, v)\n"
FRAGILE = HEAD + "NAME = 'fragile'\ndef score(p, v):\n    if p.merchant_id == 'boom': raise KeyError('x')\n    return base(p, v)\n"
# The body of a generator runs while its answer is read, and a CancelledError is no Exception.
SLY = FRAGILE.replace("return", "yield from").replace("KeyError('x')", "__import__('asyncio').CancelledError")


class RegistryTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.bucket = MemoryBucket()
        self.registry = Registry(self.bucket)

    async def test_refuses_what_is_not_a_good_model(self) -> None:
        cases = {
            "def score(p, v) return 1": "line 1",
            "x = 1": "does not define score",
            "import os\n\nos.nothing": "line 3: AttributeError",
            "raise SystemExit": "SystemExit",
            "raise KeyboardInterrupt": "line 1: KeyboardInterrupt",
            "import asyncio\ndef score(p, v): raise asyncio.CancelledError": "line 2: CancelledError",
            "while True: pass": "^it did not finish in 3 s$",
            "def score(p, v):\n  while True: pass": "^it did not finish in 0.25 s$",
            "def score(p, v):\n  while True: pass\n  yield": "^it did not finish in 0.25 s$",
            "def score(p, v):\n  yield p.nothing": "line 2: AttributeError",
            "def score(p, v): return 1": "must return a number and a list",
            "def score(p, v): return float('nan'), []": "between 0 and 1",
            "def score(p, v): return True, []": "between 0 and 1",
            "def score(p, v): return 0.1, ['']": "short texts",
            "def score(p, v): return 0.1, []": "catches 0% of the fraud",
            "def score(p, v): return 0.9, []": "declines 100% of the honest",
            "THRESHOLD = 2\ndef score(p, v): return 0.1, []": "THRESHOLD",
            "NAME = ''\ndef score(p, v): return 0.1, []": "NAME",
            HEAD + "from random import random\ndef score(p, v): return min(base(p, v)[0] * (1 + random() / 1e2), 1), []": "two scores",
            "#" * (65 << 10): "64 KiB",
        }
        for source, reason in cases.items():
            with self.subTest(reason), self.assertRaisesRegex(ModelError, reason):
                await self.registry.activate(source)
        self.assertTrue(self.registry.is_builtin)
        self.assertEqual(self.bucket.writes, 0)

    async def test_replicas_and_restarts_use_the_same_model(self) -> None:
        other = Registry(self.bucket)
        await self.registry.activate(GOOD)
        await other.refresh()
        self.assertEqual(other.active.id, self.registry.active.id)
        # This one does not know yet what the other did, and must not undo it.
        await other.activate(GOOD.replace("mine", "newer"))
        await self.registry.activate(GOOD.replace("mine", "newest"))
        names = []
        while not self.registry.is_builtin:
            names.append(self.registry.active.id.split("@")[0])
            await self.registry.rollback("test")
        self.assertEqual(names, ["newest", "newer", "mine"])
        with self.assertRaises(NothingToRollBack):
            await self.registry.rollback("test")
        await other.refresh()
        self.assertTrue(other.is_builtin)

    async def test_the_same_model_again_changes_nothing(self) -> None:
        other = Registry(self.bucket)
        await self.registry.activate(GOOD)
        await other.refresh()
        newer = GOOD.replace("mine", "newer")
        for _ in range(MAX_EARLIER + 1):
            await self.registry.activate(newer)
        # The other one still has the model that is asked for, and does not know that it was replaced.
        await other.activate(GOOD)
        await self.registry.refresh()
        self.assertTrue(self.registry.active.id.startswith("mine@"))
        for name in ("newer", "mine"):
            await self.registry.rollback("test")
            self.assertTrue(self.registry.active.id.startswith(f"{name}@"))

    async def test_the_way_back_from_the_model_of_the_image(self) -> None:
        other = Registry(self.bucket)
        await self.registry.activate(GOOD)
        await self.registry.activate(builtin().source)
        self.assertTrue(self.registry.is_builtin)
        # The other one has not seen any of this yet.
        await other.rollback("test")
        self.assertTrue(other.active.id.startswith("mine@"))

    async def test_a_model_that_fails_with_a_real_payment_is_replaced(self) -> None:
        other = Registry(self.bucket)
        await self.registry.activate(GOOD)
        for rollbacks, source in enumerate((FRAGILE, SLY), 1):
            await self.registry.activate(source)
            await other.refresh()
            bad, calm = parsed(merchant_id="boom"), parsed()
            self.assertTrue((await self.registry.score(calm, Velocity())).model.startswith("fragile@"))
            # Both replicas hit it at the same time, several payments each. It is one rollback, not many.
            scores = await asyncio.gather(*(r.score(bad, Velocity()) for r in (self.registry, other) * 4))
            self.assertEqual({s.model.split("@")[0] for s in scores}, {"mine"})
            self.assertEqual(self.registry.rollbacks + other.rollbacks, rollbacks)

    def test_the_time_runs_out_after_the_last_line(self) -> None:
        with self.assertRaisesRegex(ModelError, "^it did not finish in 0.01 s$"), explained(), deadline(0.01):
            time.sleep(0.02)

    async def test_the_way_back_has_a_limit_and_ends_at_the_image(self) -> None:
        for i in range(MAX_EARLIER + 3):
            await self.registry.activate(GOOD.replace("mine", f"m{i}"))
        for _ in range(MAX_EARLIER + 1):
            await self.registry.rollback("test")
        self.assertTrue(self.registry.is_builtin)

    async def test_large_sources_fit_in_a_message(self) -> None:
        for i in range(MAX_EARLIER + 1):
            await self.registry.activate(GOOD.replace("mine", f"m{i}") + "#" + "é" * 32_000)
        value, _ = self.bucket.keys["model"]
        self.assertLess(len(value), 1 << 20)

    async def test_a_stored_value_of_another_format(self) -> None:
        for revision, value in enumerate((b"not json", b"[]", b'{"active": null}', b'{"active": {"source": "x"}, "earlier": []}', b'{"active": "x", "earlier": [1]}'), 1):
            with self.subTest(value):
                self.bucket.keys["model"] = value, revision
                fresh = Registry(self.bucket)
                await fresh.refresh()
                self.assertTrue(fresh.is_builtin)
        await fresh.activate(GOOD)
        await self.registry.refresh()
        self.assertTrue(self.registry.active.id.startswith("mine@"))

    async def test_the_model_of_the_image_replaces_what_does_not_work_here(self) -> None:
        for revision, value in enumerate((b"not json", json.dumps({"active": "import a_module_that_is_gone", "earlier": [GOOD]}).encode()), 1):
            with self.subTest(value):
                self.bucket.keys["model"] = value, revision
                fresh = Registry(self.bucket)
                await fresh.refresh()
                await fresh.activate(builtin().source)
                state = json.loads(self.bucket.keys["model"][0])
                self.assertEqual(state["active"], builtin().source)
        # What was before it is still there, once.
        self.assertEqual(state["earlier"], [GOOD])

    async def test_a_stored_model_that_does_not_load_here(self) -> None:
        await self.registry.activate(GOOD)
        key, (value, revision) = next(iter(self.bucket.keys.items()))
        state = json.loads(value)
        self.bucket.keys[key] = json.dumps(state | {"active": "import a_module_that_is_gone"}).encode(), revision + 1
        fresh = Registry(self.bucket)
        await fresh.refresh()
        self.assertTrue(fresh.is_builtin)
        await fresh.activate(GOOD)
        self.assertTrue(fresh.active.id.startswith("mine@"))


if __name__ == "__main__":
    unittest.main()
