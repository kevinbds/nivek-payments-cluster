"""Trains the logistic model of antifraud/model.py and writes its test set.

    python training/train.py            print the weights and how good they are
    python training/train.py --write    also write model.py and testset.json

Only the standard library, a few seconds, and the same result every time. The
data is synthetic: see synthetic.py.
"""

import json
import re
import sys
from collections.abc import Sequence
from dataclasses import asdict
from math import exp
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from antifraud import model  # noqa: E402
from antifraud.registry import Case, Model, measure  # noqa: E402
from training.synthetic import World  # noqa: E402

NAMES = list(model.WEIGHTS)
RIDGE = 1.0
"""Pulls weights towards zero, so rare signals do not get absurd ones."""


def fit(rows: Sequence[Sequence[float]], labels: Sequence[bool], rounds: int = 25) -> list[float]:
    """Logistic regression by Newton's method. Column 0 is the constant 1."""
    size = len(rows[0])
    weights = [0.0] * size
    for _ in range(rounds):
        gradient = [-RIDGE * w if i else 0.0 for i, w in enumerate(weights)]
        hessian = [[RIDGE if i == j and i else 0.0 for j in range(size)] for i in range(size)]
        for row, label in zip(rows, labels, strict=True):
            p = 1 / (1 + exp(-sum(w * x for w, x in zip(weights, row, strict=True))))
            for i, x in enumerate(row):
                if x:
                    gradient[i] += (label - p) * x
                    for j in range(i + 1):
                        hessian[i][j] += p * (1 - p) * x * row[j]
        step = solve([[hessian[max(i, j)][min(i, j)] for j in range(size)] for i in range(size)], gradient)
        weights = [w + s for w, s in zip(weights, step, strict=True)]
        if max(map(abs, step)) < 1e-6:
            break
    return weights


def solve(a: list[list[float]], b: list[float]) -> list[float]:
    """Gaussian elimination."""
    n = len(b)
    m = [[*row, value] for row, value in zip(a, b, strict=True)]
    for i in range(n):
        pivot = max(range(i, n), key=lambda r: abs(m[r][i]))
        m[i], m[pivot] = m[pivot], m[i]
        for r in range(n):
            if r != i:
                f = m[r][i] / m[i][i]
                m[r] = [x - f * y for x, y in zip(m[r], m[i], strict=True)]
    return [m[i][n] / m[i][i] for i in range(n)]


def test_set(seed: int) -> list[Case]:
    """400 payments the training never saw, a quarter of them fraud. In the stream fraud is rarer."""
    stream = list(World(seed).cases(12_000))[2_000:]
    fraud, honest = [c for c in stream if c.fraud], [c for c in stream if not c.fraud]
    # The first payment of a takeover looks like any other. Take the cases evenly from the whole stream.
    chosen = [group[i * len(group) // count] for group, count in ((fraud, 100), (honest, 300)) for i in range(count)]
    return sorted(chosen, key=lambda c: c.payment.created_at)


def main() -> None:
    train = list(World(seed=1).cases(40_000))[2_000:]
    rows = [[1.0, *model.signals(c.payment, c.velocity).values()] for c in train]
    bias, *weights = (round(w, 2) for w in fit(rows, [c.fraud for c in train]))

    path = ROOT / "antifraud/model.py"
    source = path.read_text()
    source = re.sub(r"(?m)^BIAS = .*$", f"BIAS = {bias}", source)
    for name, weight in zip(NAMES, weights, strict=True):
        source = re.sub(rf'(?m)^    "{name}": -?[\d.]+,$', f'    "{name}": {weight},', source)
    trained = Model(source)

    def quality(cases: Sequence[Case]) -> dict[str, object]:
        return measure(cases, [trained.score(c.payment, c.velocity).value for c in cases], trained.threshold)

    print("bias", bias, dict(zip(NAMES, weights, strict=True)))
    print("training stream", len(train), "payments,", sum(c.fraud for c in train), "fraud")
    later = list(World(seed=2).cases(42_000))[2_000:]
    print("another stream", quality(later))
    cases = test_set(seed=3)
    print("test set", quality(cases))

    if "--write" in sys.argv:
        path.write_text(source)
        table = {
            "about": "Synthetic payments from training/synthetic.py. None of them ever happened.",
            "payment": list(asdict(cases[0].payment)),
            "velocity": list(asdict(cases[0].velocity)),
            "cases": [[[*asdict(c.payment).values()], [*asdict(c.velocity).values()], c.fraud] for c in cases],
        }
        # One case per line, so a change shows in a diff.
        text = json.dumps(table, separators=(",", ":")).replace("[[[", "[\n[[").replace("true],", "true],\n").replace("false],[[", "false],\n[[")
        (ROOT / "antifraud/testset.json").write_text(text + "\n")


if __name__ == "__main__":
    main()
