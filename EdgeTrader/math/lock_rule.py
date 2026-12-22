"""
lock_rule.py — "lock the stop at EP after N candles" (pure helpers, used by both strategies).

The fill candle is candle 0. At the close of the Nth candle after it (default 6):
  price beyond EP (above it for a long, below it for a short) -> move the stop-loss to EP
  otherwise                                                    -> exit at market
Env: EDGE_LOCK_AFTER_BARS (default 6, 0 disables).
"""

from __future__ import annotations

import os

LOCK_AFTER_BARS = int(os.getenv("EDGE_LOCK_AFTER_BARS", "6"))


def bars_after_fill(bar_close_ns: int, fill_ns: int, tf_ns: int) -> int:
    """Candles closed after the fill candle. Works whether the bar is stamped at the
    boundary (15:00:00.000) or 1 ms before it (14:59:59.999)."""
    bar_index = (bar_close_ns + tf_ns // 2) // tf_ns - 1
    return bar_index - fill_ns // tf_ns


def in_profit(long: bool, price: float, ep: float) -> bool:
    return price > ep if long else price < ep
