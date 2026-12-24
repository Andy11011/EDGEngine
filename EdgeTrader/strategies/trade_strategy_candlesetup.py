"""CandleSetup per-trade strategy (LONG only).

Identical to RangeClose (same waiting state, protection, lock-at-EP, cancel/exit handling) except
for the ENTRY rule. It waits for a closed candle that
  * shows one of the patterns of candles.py, and
  * closes inside the zone [SL, EP];
then buys at market. A candle closing below the SL cancels the trade. There is no timeout.

EDGE_CANDLE_PATTERNS (comma separated) picks the patterns that trigger. Default, all of them:
    hammer,engulf,mstar,harami,doji,ihammer
"""

from __future__ import annotations

import os
from datetime import timedelta
from typing import Any, Dict

from nautilus_trader.model.data import Bar

import trade_strategy_rangeclose as _base
from candle_utils import CANCEL, ENTER, evaluate_long_pattern_candle
from candles import CandlePatterns

STRATEGY_NAME = "CandleSetup"

ALL_PATTERNS = ("hammer", "engulf", "mstar", "harami", "doji", "ihammer")


def _patterns_from_env() -> tuple[str, ...]:
    raw = os.getenv("EDGE_CANDLE_PATTERNS", "")
    names = [v.strip().lower() for v in raw.split(",") if v.strip()]
    unknown = [n for n in names if n not in ALL_PATTERNS]
    if unknown:
        print(f"⚠️ EDGE_CANDLE_PATTERNS: unknown pattern(s) {unknown}; ignored", flush=True)
    return tuple(n for n in names if n in ALL_PATTERNS) or ALL_PATTERNS


ENTRY_PATTERNS = _patterns_from_env()

TradeStrategyConfig = _base.TradeStrategyConfig


class TradeStrategy(_base.TradeStrategy):
    """RangeClose with a candle-pattern entry rule."""

    strategy_name = STRATEGY_NAME

    def __init__(self, config, close_callback=None):
        super().__init__(config, close_callback=close_callback)
        # Closed candles by ts_event (close time). Keyed, so that history arriving after a
        # live candle, or repeating it, cannot change the order or count a candle twice.
        self._candles: Dict[int, tuple[float, float, float, float]] = {}

    def on_start(self) -> None:
        super().on_start()
        if not self.sm.is_waiting_setup():
            return    # cancelled during start-up
        # engulf/harami need 1 earlier candle, mstar needs 2: load them now.
        try:
            tf = self.config.bar_type.spec.timedelta
            self.request_bars(self.config.bar_type, start=self.clock.utc_now() - tf * 10)
        except Exception as e:
            self.log.warning(f"{self.config.trade_id}: no candle history ({e}); patterns warm up from live candles")

    def on_historical_data(self, data) -> None:
        if isinstance(data, Bar):
            self._remember(data)
            return
        for item in data if isinstance(data, list) else ():
            if isinstance(item, Bar):
                self._remember(item)

    def _remember(self, bar: Bar) -> None:
        if bar.bar_type != self.config.bar_type or int(bar.ts_event) > self.clock.timestamp_ns():
            return    # another feed, or a candle that is still forming
        self._candles[int(bar.ts_event)] = (
            float(bar.open), float(bar.high), float(bar.low), float(bar.close),
        )

    def _patterns_at(self, ts_event: int) -> tuple[str, ...]:
        """Patterns on the candle closing at ts_event, using only the candles directly before it."""
        tf_ns = int(self.config.bar_type.spec.timedelta / timedelta(microseconds=1)) * 1000
        instrument = self.cache.instrument(self.config.instrument_id)
        detector = CandlePatterns(tick=float(instrument.price_increment) if instrument else None)
        run = [ts_event]
        while len(run) < detector.bars_to_ready:
            prev = [t for t in self._candles if 0 < run[0] - t <= tf_ns * 3 // 2]
            if not prev:
                break    # gap or no history: do not join candles that are not neighbours
            run.insert(0, max(prev))
        found: tuple[str, ...] = ()
        for t in run:
            found = detector.update(*self._candles[t])
        return found

    def _setup_metadata(self) -> Dict[str, Any]:
        return {"entry_patterns": list(ENTRY_PATTERNS)}

    def _evaluate_setup_bar(self, bar: Bar, bar_open_ns: int) -> None:
        ts = int(bar.ts_event)
        o, h, l, c = float(bar.open), float(bar.high), float(bar.low), float(bar.close)
        self._candles[ts] = (o, h, l, c)
        if bar_open_ns < self._started_ns - int(_base.SMART_BAR_LAG_S * 1_000_000_000):
            self.log.debug(f"{self.config.trade_id}: candle opened before the trade started; not judged")
            return

        patterns = self._patterns_at(ts)
        verdict = evaluate_long_pattern_candle(
            o, h, l, c, ep=self.config.entry_price, sl=self.config.sl_price,
            patterns=patterns, allowed=ENTRY_PATTERNS,
        )
        meta: Dict[str, Any] = {
            **verdict.as_metadata(),
            "patterns": list(patterns),
            "ep": self.config.entry_price,
            "sl": self.config.sl_price,
            "bar_ts_event_ns": ts,
        }
        self._emit("CandleChecked", metadata=meta)
        self.log.info(
            f"🕯️ {self.config.trade_id}: candle o={o} h={h} l={l} c={c} "
            f"patterns={list(patterns)} -> {verdict.decision} ({verdict.reason})"
        )

        if verdict.decision == CANCEL:
            self.sm.setup_cancelled(reason=_base.REASON_CANDLE_BELOW_SL)
            self._finalize_and_stop()
        elif verdict.decision == ENTER:
            self.sm.setup_confirmed()        # AWAITING_SETUP -> PLACING_ENTRY
            self._submit_entry(meta)
