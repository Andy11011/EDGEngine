"""
r_multiple.py — R-multiple helpers for the "trade reached 2R / 3R / ..." Telegram alert.

Pure functions (no nautilus_trader / DB dependency), same idea as position_sizing.py.

    1R = |entry_fill_price - initial_stop_loss|   (the money risked per unit)
    r  = direction * (price - entry_fill_price) / 1R
         direction = +1 for BUY, -1 for SELL

The INITIAL stop-loss must be used: after break-even moves the stop to the entry,
|entry - stop| would be 0 and R would be undefined.
"""

from __future__ import annotations

import math
from typing import Optional


def r_multiple(side: str, fill_price: float, initial_sl: float, price: float) -> float:
    """Current profit in R. Returns 0.0 if the risk distance is not positive."""
    risk = abs(fill_price - initial_sl)
    if risk <= 0:
        return 0.0
    direction = 1.0 if side.upper() == "BUY" else -1.0
    return direction * (price - fill_price) / risk


def new_r_level(r: float, last_notified: int, first_level: int = 2) -> Optional[int]:
    """Highest whole R level reached that has not been announced yet, else None.

    A jump from 1R straight to 5R returns 5 once (not 2, 3, 4, 5), and the caller
    stores it as the new `last_notified`, so each level fires at most once and a
    pullback followed by a new push never repeats an old level.
    """
    if not math.isfinite(r):
        return None
    lvl = math.floor(r)
    return lvl if lvl >= first_level and lvl > last_notified else None
