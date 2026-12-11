"""Streaming Donchian Channel with MA of the middle line (one instance per pair).

Port of the dashboard's donchian.js (TravisScanner DonchianFilter), bar for bar:
  upper  = highest high of the last `period` bars
  lower  = lowest low of the last `period` bars
  middle = (upper + lower) / 2
  ma     = EMA or SMA(`ma_period`) of the middle line (EMA is seeded with the SMA of the
           first `ma_period` middle values, like the technicalindicators library)
  signal = close > ma                  (use_close=True)
           high > previous upper band  (use_close=False)
  crossover = +1 when signal turns on, -1 when it turns off, else 0

Same usage pattern as the other indicators: call update() once per closed bar, in order.
Note: Pine's ta.ema starts from the first value instead of an SMA seed, so the Pine script
differs slightly for the first bars only; this port follows the JS used by the dashboard.
"""

from __future__ import annotations

import os
from collections import deque
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class DonchianConfig:
    period: int = 10
    ma_period: int = 40
    ma_type: str = "SMA"
    use_close: bool = True

    @classmethod
    def from_env(cls) -> "DonchianConfig":
        e = os.getenv
        return cls(
            period=int(e("DONCHIAN_PERIOD", "10")),
            ma_period=int(e("DONCHIAN_MA_PERIOD", "40")),
            ma_type=e("DONCHIAN_MA_TYPE", "SMA").strip().upper(),
            use_close=e("DONCHIAN_USE_CLOSE", "1") == "1",
        )


@dataclass(frozen=True, slots=True)
class DonchianResult:
    upper: Optional[float]
    lower: Optional[float]
    middle: Optional[float]
    ma: Optional[float]
    signal: bool          # True = bullish
    crossover: int        # +1 signal turned on, -1 turned off, 0 no change


class Donchian:
    def __init__(self, cfg: DonchianConfig = DonchianConfig()):
        if cfg.period < 1 or cfg.ma_period < 1:
            raise ValueError("period and ma_period must be >= 1")
        if cfg.ma_type not in ("EMA", "SMA"):
            raise ValueError("ma_type must be 'EMA' or 'SMA'")
        self.cfg = cfg
        self._highs: deque[float] = deque(maxlen=cfg.period)
        self._lows: deque[float] = deque(maxlen=cfg.period)
        self._mids: deque[float] = deque(maxlen=cfg.ma_period)   # window for SMA / EMA seed
        self._n_mid = 0
        self._ema: Optional[float] = None
        self._prev_upper: Optional[float] = None
        self._prev_signal = False

    @property
    def bars_to_ready(self) -> int:
        return self.cfg.period + self.cfg.ma_period - 1

    def _ma(self, mid: float) -> Optional[float]:
        c = self.cfg
        self._n_mid += 1
        self._mids.append(mid)
        if self._n_mid < c.ma_period:
            return None
        if c.ma_type == "SMA":
            return sum(self._mids) / c.ma_period
        if self._ema is None:                                   # seed: SMA of the first ma_period values
            self._ema = sum(self._mids) / c.ma_period
        else:
            k = 2.0 / (c.ma_period + 1)
            self._ema = (mid - self._ema) * k + self._ema
        return self._ema

    def update(self, high: float, low: float, close: float) -> DonchianResult:
        self._highs.append(high)
        self._lows.append(low)
        upper = lower = middle = ma = None
        if len(self._highs) == self.cfg.period:
            upper, lower = max(self._highs), min(self._lows)
            middle = (upper + lower) / 2.0
            ma = self._ma(middle)

        if ma is None:
            signal = False
        elif self.cfg.use_close:
            signal = close > ma
        else:
            signal = self._prev_upper is not None and high > self._prev_upper

        crossover = 1 if (signal and not self._prev_signal) else -1 if (not signal and self._prev_signal) else 0
        self._prev_upper = upper
        self._prev_signal = signal
        return DonchianResult(upper, lower, middle, ma, signal, crossover)


@dataclass(frozen=True, slots=True)
class DonchianBar:
    ts_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    dc: DonchianResult


class DonchianEngine:
    """Same update(ts, o, h, l, c, v) interface as signal_engine.PairSignalEngine, so the feed can drive either."""

    def __init__(self, cfg: DonchianConfig):
        self.cfg = cfg
        self.ind = Donchian(cfg)

    @property
    def bars_to_ready(self) -> int:
        return self.ind.bars_to_ready

    def update(self, ts_ms: int, o: float, h: float, l: float, c: float, v: float) -> DonchianBar:
        return DonchianBar(ts_ms, o, h, l, c, v, self.ind.update(h, l, c))
