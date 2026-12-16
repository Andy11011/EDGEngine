"""
strategy_registry.py — picks the per-trade strategy class at runtime.

Both trade_strategy_classic.py and trade_strategy_smart.py stay as they are (same
TradeStrategy / TradeStrategyConfig names, same SM events, same request_cancel /
request_sl_update contract). They are imported under their own module names, so the
old "copy one of them to trade_strategy.py at image build time" step is not needed.

Which strategy a trade gets (first match wins):
  1. the "strategy" field of the open message ("smart" | "classic"), if present
  2. trades_config.entry_strategy (set with PUT /strategy on edge-api)
  3. env DEFAULT_ENTRY_STRATEGY
  4. "smart"

Smart is long-only. For a SELL, EDGE_SMART_SHORTS decides:
  "classic" (default) -> the trade runs on the classic strategy instead
  "cancel"            -> it stays smart, which cancels it (smart_long_only)

Unknown values never crash the node: they are logged and the next level is used.
"""

from __future__ import annotations

import os
import sys
from typing import Any, Optional, Tuple, Type

import trade_strategy_classic as _classic
import trade_strategy_smart as _smart

STRATEGIES = {
    "classic": (_classic.TradeStrategy, _classic.TradeStrategyConfig),
    "smart": (_smart.TradeStrategy, _smart.TradeStrategyConfig),
}
VALID = tuple(STRATEGIES)
HARD_DEFAULT = "smart"


def _clean(v: Any) -> Optional[str]:
    if v is None:
        return None
    s = str(v).strip().lower()
    return s or None


def _valid(v: Any, where: str) -> Optional[str]:
    s = _clean(v)
    if s is None:
        return None
    if s in STRATEGIES:
        return s
    print(f"⚠️ unknown strategy {s!r} from {where}; ignoring it", file=sys.stderr)
    return None


def resolve_strategy(
    message_value: Any,
    config_value: Any,
    side: str,
) -> Tuple[str, Type, Type]:
    """Returns (name, TradeStrategy class, TradeStrategyConfig class)."""
    name = (
        _valid(message_value, "the open message")
        or _valid(config_value, "trades_config.entry_strategy")
        or _valid(os.getenv("DEFAULT_ENTRY_STRATEGY"), "DEFAULT_ENTRY_STRATEGY")
        or HARD_DEFAULT
    )
    if name == "smart" and str(side).upper() == "SELL":
        if (_clean(os.getenv("EDGE_SMART_SHORTS")) or "classic") == "classic":
            print("ℹ️ smart is long-only; this SELL runs on the classic strategy", file=sys.stderr)
            name = "classic"
    strategy_cls, config_cls = STRATEGIES[name]
    return name, strategy_cls, config_cls