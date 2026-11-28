"""Small streaming-statistics helpers (pure Python, no numpy)."""
from __future__ import annotations

import math
import random
from collections import deque


class Reservoir:
    """Fixed-size uniform sample for latency percentiles."""

    def __init__(self, size: int = 512) -> None:
        self.size = size
        self.buf: list[float] = []
        self.n = 0

    def add(self, x: float) -> None:
        self.n += 1
        if len(self.buf) < self.size:
            self.buf.append(x)
        else:
            j = random.randrange(self.n)
            if j < self.size:
                self.buf[j] = x

    def pct(self, q: float) -> float:
        if not self.buf:
            return 0.0
        s = sorted(self.buf)
        return s[min(len(s) - 1, int(q * len(s)))]

    def reset(self) -> None:
        self.buf.clear()
        self.n = 0


class RollingRobust:
    """Rolling median and MAD over the last N values."""

    def __init__(self, n: int = 400) -> None:
        self.vals: deque[float] = deque(maxlen=n)
        self._cache: tuple[float, float] | None = None
        self._dirty = 0

    def add(self, x: float) -> None:
        self.vals.append(x)
        self._dirty += 1

    def stats(self) -> tuple[float, float]:
        if self._cache is None or self._dirty > 20:
            s = sorted(self.vals)
            if not s:
                return 0.0, 0.0
            med = s[len(s) // 2]
            dev = sorted(abs(v - med) for v in s)
            self._cache = (med, dev[len(dev) // 2])
            self._dirty = 0
        return self._cache

    def z(self, x: float, mad_floor: float) -> float:
        med, mad = self.stats()
        return (x - med) / (1.4826 * max(mad, mad_floor))

    def __len__(self) -> int:
        return len(self.vals)


class WindowRegression:
    """Least-squares slope of (t, y) over a time window (t in seconds)."""

    def __init__(self, window_s: float) -> None:
        self.window = window_s
        self.pts: deque[tuple[float, float]] = deque()

    def add(self, t: float, y: float) -> None:
        self.pts.append((t, y))
        while self.pts and t - self.pts[0][0] > self.window:
            self.pts.popleft()

    def slope(self) -> float:
        return self.slope_of(self.pts)

    @staticmethod
    def slope_of(points) -> float:
        n = len(points)
        if n < 3:
            return 0.0
        mt = sum(p[0] for p in points) / n
        my = sum(p[1] for p in points) / n
        sxx = sum((p[0] - mt) ** 2 for p in points)
        if sxx == 0:
            return 0.0
        return sum((p[0] - mt) * (p[1] - my) for p in points) / sxx

    def span(self) -> float:
        return self.pts[-1][0] - self.pts[0][0] if len(self.pts) > 1 else 0.0

    def last(self) -> float:
        return self.pts[-1][1] if self.pts else math.nan
