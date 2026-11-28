"""Dempster-Shafer evidence combination on the binary frame {H, not H}.

Each piece of evidence is a basic mass assignment (h, n, t): support for the hypothesis,
support against it (a veto), and uncommitted mass on the whole frame (ignorance).
Dempster's rule combines two assignments and renormalises away the conflicting mass
K = h1*n2 + n1*h2. Belief(H) = h, Plausibility(H) = 1 - n.

Unlike a weighted sum, ignorance is explicit: two weak signals stay uncertain instead of
averaging into false confidence, and one strong veto (a matching fuel-card transaction)
can overturn several weak positives while the conflict K is reported, not hidden.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Mass:
    h: float
    n: float = 0.0

    @property
    def t(self) -> float:
        return max(0.0, 1.0 - self.h - self.n)


@dataclass(frozen=True)
class Combined:
    belief: float
    plausibility: float
    conflict: float


VACUOUS = Mass(0.0, 0.0)


def combine2(a: Mass, b: Mass) -> tuple[Mass, float]:
    k = a.h * b.n + a.n * b.h
    if k >= 1.0 - 1e-12:
        # total conflict: Dempster's rule is undefined; fall back to ignorance
        return VACUOUS, 1.0
    h = (a.h * b.h + a.h * b.t + a.t * b.h) / (1 - k)
    n = (a.n * b.n + a.n * b.t + a.t * b.n) / (1 - k)
    return Mass(h, n), k


def combine(masses: list[Mass]) -> Combined:
    acc = VACUOUS
    keep = 1.0
    for m in masses:
        acc, k = combine2(acc, m)
        keep *= 1 - k
    return Combined(round(acc.h, 4), round(1 - acc.n, 4), round(1 - keep, 4))
