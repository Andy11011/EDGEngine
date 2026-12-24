"""Streaming candle patterns (one instance per pair), a port of Candles_unified_1_1.pine (bullish set + Doji).

Call update() once per closed bar, in order. Returns the keys of every pattern on that bar;
which of them are shown is the caller's choice. Rules and default values are the Pine script's.
`tick` (Pine syminfo.mintick) limits the Inverted Hammer body; without it that limit is skipped.
"""

from __future__ import annotations

from collections import deque
from typing import Optional

DOJI_SIZE = 0.05
HAMMER_BODY_TICKS = 300
SHADOW = 0.33
TAIL = 0.5


class CandlePatterns:
    def __init__(self, tick: Optional[float] = None):
        self.tick = tick
        self._bars: deque[tuple[float, float, float, float]] = deque(maxlen=3)

    @property
    def bars_to_ready(self) -> int:
        return 3

    def update(self, open_: float, high: float, low: float, close: float) -> tuple[str, ...]:
        self._bars.append((open_, high, low, close))
        o, h, l, c = open_, high, low, close
        out: list[str] = []
        r = 0.001 + h - l

        if h - l > 4 * (o - c) and (c - l) / r > 0.6 and (o - l) / r > 0.6:
            out.append("hammer")
        if len(self._bars) >= 2:
            o1, _, _, c1 = self._bars[-2]
            if o1 > c1 and c > o and c >= o1 and c1 >= o and c - o > o1 - c1:
                out.append("engulf")
        if len(self._bars) == 3:
            o2, _, _, c2 = self._bars[0]
            o1, _, _, c1 = self._bars[1]
            top1 = max(o1, c1)
            if c2 < o2 and top1 < c2 and o > top1 and c > o:
                out.append("mstar")
        if len(self._bars) >= 2:
            o1, _, _, c1 = self._bars[-2]
            if c > o and h <= o1 and l >= c1 and c1 < o1:
                out.append("harami")
        if abs(o - c) <= (h - l) * DOJI_SIZE:
            out.append("doji")
        body_ok = not self.tick or round(abs(c - o) / self.tick) <= HAMMER_BODY_TICKS
        if body_ok and c > o and (h - c) * SHADOW > c - o and o - l <= (c - o) * TAIL:
            out.append("ihammer")
        return tuple(out)
