"""
strategy_registry.py — picks the per-trade strategy class at runtime.

Strategies: "classic", "RangeClose" (formerly "smart"), "CandleSetup". Names are matched
case-insensitively, and the old name "smart" still means RangeClose.

Which strategy a trade gets (first match wins):
  1. the "strategy" field of the open message, if present
  2. trades_config.entry_strategy (set with PUT /strategy on edge-api)
  3. env DEFAULT_ENTRY_STRATEGY
  4. "RangeClose"

RangeClose and CandleSetup are long-only. For a SELL, EDGE_SMART_SHORTS decides:
  "classic" (default) -> the trade runs on the classic strategy instead
  "cancel"            -> it keeps its strategy, which cancels it (long_only)

Unknown values never crash the node: they are logged and the next level is used.
"""

from __future__ import annotations

import os
import sys
from typing import Any, Optional, Tuple, Type

import trade_strategy_candlesetup as _candlesetup
import trade_strategy_classic as _classic
import trade_strategy_rangeclose as _rangeclose

STRATEGIES = {
    "classic": (_classic.TradeStrategy, _classic.TradeStrategyConfig),
    "RangeClose": (_rangeclose.TradeStrategy, _rangeclose.TradeStrategyConfig),
    "CandleSetup": (_candlesetup.TradeStrategy, _candlesetup.TradeStrategyConfig),
}
VALID = tuple(STRATEGIES)
HARD_DEFAULT = "RangeClose"
LONG_ONLY = ("RangeClose", "CandleSetup")
_ALIASES = {**{n.lower(): n for n in STRATEGIES}, "smart": "RangeClose"}


def canonical_name(v: Any) -> Optional[str]:
    """'smart' / 'rangeclose' -> 'RangeClose', etc. None if unknown or empty."""
    return _ALIASES.get(str(v).strip().lower()) if v is not None else None


def _clean(v: Any) -> Optional[str]:
    if v is None:
        return None
    s = str(v).strip().lower()
    return s or None


def _valid(v: Any, where: str) -> Optional[str]:
    s = _clean(v)
    if s is None:
        return None
    name = canonical_name(s)
    if name is None:
        print(f"⚠️ unknown strategy {s!r} from {where}; ignoring it", file=sys.stderr)
    return name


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
    if name in LONG_ONLY and str(side).upper() == "SELL":
        if (_clean(os.getenv("EDGE_SMART_SHORTS")) or "classic") == "classic":
            print(f"ℹ️ {name} is long-only; this SELL runs on the classic strategy", file=sys.stderr)
            name = "classic"
    strategy_cls, config_cls = STRATEGIES[name]
    return name, strategy_cls, config_cls
