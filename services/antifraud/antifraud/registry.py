"""Which model is in use, and how a new one gets there.

New source runs against the test set before it sees a payment. It has to keep
the contract of antifraud/model.py, answer the same thing twice, and be good
enough at finding fraud. A model that fails later, with a real payment, is
replaced by the one before it, and that payment is scored again.

The active source is in a JetStream key-value bucket: every replica uses the
same one, and a restart does not bring the old one back. Only source that passed
the test set is written, so a model cannot make the pod crash at each start.

This runs the source of whoever can reach the port. In the browser that is the
visitor, in the visitor's own page. Elsewhere it stays off unless MODEL_UPLOAD
is true: checks and a time limit are not a sandbox. While it is off, nobody
calls `refresh`, because the bucket holds the same kind of source.
"""

import asyncio
import json
import logging
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from functools import cache
from hashlib import sha256
from importlib.resources import files
from math import isfinite
from types import FrameType
from typing import Any

from .payment import Payment
from .velocity import Bucket, Conflict, Velocity

log = logging.getLogger(__name__)

KEY = "model"
MAX_SOURCE = 64 << 10
MAX_EARLIER = 5
"""How far back a rollback can go. The model of the image is always below."""

CALL_SECONDS = 0.25
TEST_SECONDS = 3.0
MIN_CAUGHT = 0.5
MAX_FALSE_ALARMS = 0.1


class ModelError(Exception):
    """The source is not a usable model. `report` says how it did, when it got that far."""

    def __init__(self, message: str, report: dict[str, Any] | None = None):
        super().__init__(message)
        self.report = report


class NothingToRollBack(Exception):
    """The model of the image is in use, and nothing was before it."""


@dataclass(frozen=True, slots=True)
class Case:
    """A payment of which we know the truth."""

    payment: Payment
    velocity: Velocity
    fraud: bool


@dataclass(frozen=True, slots=True)
class Score:
    value: float
    decision: str
    reasons: list[str]
    model: str


class Model:
    def __init__(self, source: str):
        if len(source.encode()) > MAX_SOURCE:
            raise ModelError(f"the source has more than {MAX_SOURCE >> 10} KiB")
        self.source = source
        space: dict[str, Any] = {"__name__": "model"}
        with explained(), deadline(TEST_SECONDS):
            exec(compile(source, "model.py", "exec"), space)
            function, threshold, name = space.get("score"), space.get("THRESHOLD", 0.5), space.get("NAME", "custom")
            if not callable(function):
                raise ModelError("the source does not define score(payment, velocity)")
            if type(threshold) not in (int, float) or not 0 < threshold <= 1:
                raise ModelError("THRESHOLD must be a number above 0 and up to 1")
            if not isinstance(name, str) or not 0 < len(name) <= 40 or not name.isprintable():
                raise ModelError("NAME must be text with 1 to 40 characters")
        self._function = function
        self.threshold = float(threshold)
        self.id = f"{name}@{sha256(source.encode()).hexdigest()[:8]}"

    def score(self, payment: Payment, velocity: Velocity) -> Score:
        with explained(), deadline(CALL_SECONDS):
            result = self._function(payment, velocity)
            # Looking at the answer may run code of the model too: a generator starts only here.
            try:
                value, reasons = result
            except (TypeError, ValueError):
                raise ModelError(f"score must return a number and a list of reasons, not {result!r:.100}") from None
            if type(value) not in (int, float) or not isfinite(value) or not 0 <= value <= 1:
                raise ModelError(f"the score must be between 0 and 1, not {value!r:.100}")
            if not isinstance(reasons, (list, tuple)) or len(reasons) > 10 or not all(isinstance(r, str) and 0 < len(r) <= 60 for r in reasons):
                raise ModelError("the reasons must be a list of up to 10 short texts")
            reasons = list(reasons)
        # Rounded first, so the event never says a score and a decision that contradict each other.
        value = round(float(value), 4)
        decision = "decline" if value >= self.threshold else "approve"
        return Score(value, decision, reasons, self.id)


def validate(source: str) -> tuple[Model, dict[str, Any]]:
    """Returns the model and how it did on the test set."""
    start = time.perf_counter()
    model, cases = Model(source), test_set()
    scores: list[Score] = []
    for case in cases:
        scores.append(model.score(case.payment, case.velocity))
        if time.perf_counter() - start > TEST_SECONDS:
            raise ModelError(f"too slow: {len(scores)} payments took {TEST_SECONDS:g} s")
    took = time.perf_counter() - start
    for case, first in zip(cases[::8], scores[::8], strict=True):
        if model.score(case.payment, case.velocity) != first:
            raise ModelError("the same payment got two scores. A message may arrive twice, so the model must not use chance, time or memory")
    report = measure(cases, [s.value for s in scores], model.threshold)
    report["ms_per_payment"] = round(took * 1000 / len(scores), 3)
    if report["fraud_caught"] < MIN_CAUGHT:
        raise ModelError(f"it catches {report['fraud_caught']:.0%} of the fraud in the test set and must catch {MIN_CAUGHT:.0%}", report)
    if report["false_alarms"] > MAX_FALSE_ALARMS:
        raise ModelError(f"it declines {report['false_alarms']:.0%} of the honest payments in the test set and may decline {MAX_FALSE_ALARMS:.0%}", report)
    return model, report


def measure(cases: Sequence[Case], values: Sequence[float], threshold: float) -> dict[str, Any]:
    """How well the scores separate fraud from the rest."""
    fraud = [v for v, c in zip(values, cases, strict=True) if c.fraud]
    honest = [v for v, c in zip(values, cases, strict=True) if not c.fraud]
    # Area under the ROC curve: how often a fraud scores above an honest payment. A tie counts half.
    ranks: dict[float, list[int]] = {}
    for v, c in zip(values, cases, strict=True):
        ranks.setdefault(v, [0, 0])[c.fraud] += 1
    wins, below = 0.0, 0
    for _, (good, bad) in sorted(ranks.items()):
        wins += bad * (below + good / 2)
        below += good
    return {
        "payments": len(values),
        "auc": round(wins / (len(fraud) * len(honest)), 4),
        "fraud_caught": round(sum(v >= threshold for v in fraud) / len(fraud), 4),
        "false_alarms": round(sum(v >= threshold for v in honest) / len(honest), 4),
    }


@cache
def test_set() -> list[Case]:
    """Written by training/train.py."""
    table = json.loads(files(__package__).joinpath("testset.json").read_text())
    return [
        Case(Payment(**dict(zip(table["payment"], p, strict=True))), Velocity(**dict(zip(table["velocity"], v, strict=True))), fraud)
        for p, v, fraud in table["cases"]
    ]


@cache
def builtin() -> Model:
    return Model(files(__package__).joinpath("model.py").read_text())


class _TooSlow(BaseException):
    """The time is up. `except Exception` in the model does not catch it."""


@contextmanager
def deadline(seconds: float) -> Iterator[None]:
    """Stops Python code that runs for too long. It needs `explained` around it: the
    time may run out when the block has ended, and then this function cannot catch it.

    Nothing stops a single slow instruction, such as 9**9**9, or a loop that
    catches BaseException. Those block the pod until its liveness probe fails.
    """
    end = time.perf_counter() + seconds
    before = sys.gettrace()

    def trace(_frame: FrameType, _event: str, _arg: object) -> Any:
        if time.perf_counter() > end:
            raise _TooSlow(f"it did not finish in {seconds:g} s")
        return trace

    sys.settrace(trace)
    try:
        yield
    finally:
        sys.settrace(before)


@contextmanager
def explained() -> Iterator[None]:
    """Turns any error of the source into a ModelError that names the line.

    Also the ones that end a task or a process elsewhere, such as CancelledError.
    The block does not wait for anything, so they can only come from the source.
    """
    try:
        yield
    except ModelError:
        raise
    except _TooSlow as err:
        raise ModelError(str(err)) from None
    except SyntaxError as err:
        raise ModelError(f"line {err.lineno}: {err.msg}") from None
    except BaseException as err:
        line, at = None, err.__traceback__
        while at:
            if at.tb_frame.f_code.co_filename == "model.py":
                line = at.tb_lineno
            at = at.tb_next
        raise ModelError(f"line {line}: {type(err).__name__}: {err}" if line else f"{type(err).__name__}: {err}") from None


class Registry:
    def __init__(self, bucket: Bucket):
        self._bucket = bucket
        self._revision = 0
        self._earlier: list[str | None] = []
        self._broken = False
        """The stored value does not work here, and the model of the image is used in its place."""
        self._changing = asyncio.Lock()
        """A read that started before a write must not bring the old model back."""
        self.active = builtin()
        self.rollbacks = 0

    @property
    def is_builtin(self) -> bool:
        return self.active is builtin()

    async def refresh(self) -> None:
        """Takes over what another replica activated, or an earlier life of this one."""
        async with self._changing:
            await self._load()

    async def activate(self, source: str) -> dict[str, Any]:
        """Raises ModelError, and changes nothing, when the source is not good enough."""
        model, report = validate(source)
        async with self._changing:
            # What is active may have changed on another replica.
            await self._load()

            def following() -> tuple[str | None, list[str | None]] | None:
                if model.source != self.active.source:
                    return model.source, [self._current(), *self._earlier][:MAX_EARLIER]
                # The same model once more would only push the earlier ones out.
                return (model.source, self._earlier) if self._broken else None

            if await self._write(following):
                log.info("model activated", extra={"model": self.active.id})
        return report

    async def rollback(self, why: str, bad: Model | None = None) -> None:
        """Goes back to the model before. With `bad`, only if that one is still in use."""
        async with self._changing:
            await self._load()
            before = self.active

            def previous() -> tuple[str | None, list[str | None]] | None:
                if bad is not None and self.active is not bad:
                    return None
                if self.is_builtin and not self._earlier:
                    raise NothingToRollBack
                source, *earlier = self._earlier or [None]
                return source, earlier

            if await self._write(previous):
                self.rollbacks += 1
                log.warning("model rolled back", extra={"from": before.id, "model": self.active.id, "why": why})

    async def score(self, payment: Payment, velocity: Velocity) -> Score:
        while True:
            model = self.active
            try:
                return model.score(payment, velocity)
            except ModelError as err:
                if self.is_builtin:
                    raise
                await self.rollback(str(err), model)

    def _current(self) -> str | None:
        return None if self.is_builtin else self.active.source

    async def _write(self, change: Callable[[], tuple[str | None, list[str | None]] | None]) -> bool:
        """Applies the change to the newest state, also when another replica was faster. None changes nothing."""
        while wanted := change():
            active, earlier = wanted
            # Escapes would triple other alphabets, and a message of the broker holds 1 MiB.
            value = json.dumps({"active": active, "earlier": earlier}, ensure_ascii=False).encode()
            try:
                revision = await self._bucket.put(KEY, value, self._revision)
            except Conflict:
                await self._load()
                continue
            self._use(active, earlier, revision)
            return True
        return False

    async def _load(self) -> None:
        found = await self._bucket.get(KEY)
        if found is None:
            self._use(None, [], 0)
        elif found[1] != self._revision:
            try:
                state = json.loads(found[0])
                sources = [state["active"], *state["earlier"]]
                if not all(s is None or isinstance(s, str) for s in sources):
                    raise ValueError("a source is not text")
            except (ValueError, KeyError, TypeError) as err:
                # Another release may use another format. The pod must still start, and the next PUT replaces the value.
                log.error("the stored model cannot be read, using the one of the image", extra={"err": repr(err)})
                self._use(None, [], found[1])
                self._broken = True
            else:
                self._use(sources[0], sources[1:], found[1])

    def _use(self, active: str | None, earlier: list[str | None], revision: int) -> None:
        self._earlier, self._revision, self._broken = earlier, revision, False
        if active != self._current():
            try:
                self.active = builtin() if active in (None, builtin().source) else Model(active)
            except ModelError as err:
                # It passed the tests in another release. The pod must still start.
                log.error("the active model does not load here, using the one of the image", extra={"err": str(err)})
                self.active, self._broken = builtin(), True
