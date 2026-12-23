"""
portfolio_metrics.py — year-to-date portfolio statistics from closed trades.

Pure functions, no DB / FastAPI dependency (same idea as trade_metrics.py and
position_sizing.py): easy to unit test, and the single place where PnL, win
rate, drawdown, CAGR, Calmar, Sharpe, Sortino, Rdyn and the REAL/PAPER switch
are defined for the API.

The formulas are a port of Trading_portfolio.gs (plotPnL, plotEquityCurvePercent,
plotTradingModeAndRisk + its utility functions), so the API and the Google
Sheet agree. Where the script is inconsistent with itself the choice made here
is noted next to the code.

Input: one `ClosedTrade` per trade that closed inside the period, in any order
(they are sorted by close time here), plus the equity the period started with.
Real and virtual trades are combined here (the CALLER decides whether to filter
by target — main-api.py defaults to target=all). `ClosedTrade.target` records
which pool each trade came from so callers can partition when they need to.

Definitions
-----------
    pnl_i        PnL of the trade in USDT BEFORE fees (trade_metrics.pnl). Every
                 statistic below is built on it; fees are only summed up for
                 reporting (fees_usdt, net_pnl) and for rebuilding balances
    equity_i     start_equity + sum(pnl_1..pnl_i)
    roi_i        pnl_i / equity_(i-1)          (return on ACCOUNT equity before
                 the trade, like Day_Trading.gs: profit / previous balance — NOT
                 the return on trade notional that trade_metrics.roi_pct reports)
    win          pnl_i > 0
    gains/losses roi_i > 0 / roi_i < 0 (breakeven is neither)

    win_rate     wins / trades
    ER           wr * avg_win_usdt + (1 - wr) * avg_loss_usdt
                 (USDT per trade — how much USDT you expect to make on average
                 per trade; the old per-% ER lived on trade notional, which is
                 not what "expected return" usually means)
    RR           avg_win_usdt / |avg_loss_usdt|   realised reward:risk (payoff ratio):
                 how many USDT the average winner makes per USDT the average loser
                 costs. None until there is at least one losing trade (pnl < 0)
    Sharpe       mean(roi) / std(roi)         population std; one ratio computed
                                              over ALL trades (mean and std of
                                              the per-trade roi sequence), no
                                              risk-free rate, not annualised
    Sortino      mean(roi) / sqrt(mean(roi^2 over roi < 0))  same aggregate
                                              treatment as Sharpe; denominator
                                              counts the losing trades only
    max_dd       max over the equity curve (incl. the starting point) of
                 (peak - equity) / peak
    duration     calendar days from the first to the last close, inclusive
    CAGR         (end/start)^(365/duration) - 1
    Calmar       CAGR / max_dd                               (fractions)
    monthly rate trades / duration * 30.44
    Rdyn (%)     Rmin + (Rmax - Rmin) / (1 + exp(-k * (CAGR% - Cmid)))
    trade_mode   starts REAL. REAL -> PAPER when drawdown from the running peak
                 >= 15% or 15 losses in a row. PAPER -> REAL when equity is back
                 at its running peak (new all-time high); streak resets.
    current_loss_streak   most recent trades back-to-back with pnl <= 0; resets on pnl > 0.
                          A breakeven trade (pnl == 0) counts as a continuation, matching
                          the mode-switch counter. Independent of the REAL/PAPER switch.
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional, Sequence

DAYS_PER_MONTH = 30.44
DAYS_PER_YEAR = 365.0


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, default))
    except ValueError:
        return default


@dataclass(frozen=True)
class RdynParams:
    """Sigmoid risk curve; defaults are the constants in plotTradingModeAndRisk()."""
    r_min: float = field(default_factory=lambda: _env_float("RDYN_R_MIN", 0.1))    # % risk at low CAGR
    r_max: float = field(default_factory=lambda: _env_float("RDYN_R_MAX", 1.0))    # % risk at high CAGR
    c_mid: float = field(default_factory=lambda: _env_float("RDYN_C_MID", 2.5))    # CAGR % where risk is halfway
    k: float = field(default_factory=lambda: _env_float("RDYN_K", 1.5))            # slope


@dataclass(frozen=True)
class ModeParams:
    """REAL -> PAPER triggers, as MAX_DD_THRESHOLD / CONSECUTIVE_LOSS_THRESHOLD in the script."""
    max_dd: float = field(default_factory=lambda: _env_float("MODE_MAX_DD", 0.15))
    max_consecutive_losses: int = field(default_factory=lambda: int(_env_float("MODE_MAX_LOSSES", 15)))


@dataclass(frozen=True)
class ClosedTrade:
    finished_at: datetime
    pnl: float                  # USDT, before fees: drives every statistic
    fees: float = 0.0           # USDT, positive; reporting / balance reconstruction only
    # Which execution path the trade ran on. Recorded here so callers that want
    # to split the portfolio (e.g. to compute a combined start_equity for
    # target=all) can partition without a second DB round-trip. Defaults to ""
    # so any legacy callers/tests that don't pass it keep working.
    target: str = ""


@dataclass(frozen=True)
class PortfolioStats:
    trades_count: int
    wins: int
    losses: int                       # pnl <= 0 (what feeds the loss-streak counter)
    pnl: float                        # USDT, before fees
    fees_usdt: float                  # USDT, positive
    net_pnl: float                    # pnl - fees_usdt
    start_equity: float
    end_equity: float
    win_rate_pct: Optional[float]
    monthly_trades_rate: Optional[float]
    equity_percent: float             # (end / start - 1) * 100
    max_dd_percent: float
    max_dd_usdt: float
    avg_gain_pct: Optional[float]     # mean roi of winning trades, in %
    avg_loss_pct: Optional[float]     # mean roi of losing trades, in % (negative)
    avg_win_usdt: float               # mean net_pnl of winning trades, in USDT
    avg_loss_usdt: float              # mean net_pnl of losing trades, in USDT (negative)
    er_usdt: Optional[float]          # expected return per trade, in USDT
    rr: Optional[float]               # realised reward:risk = avg_win_usdt / |avg_loss_usdt|
    cagr_pct: Optional[float]         # None if it overflows or cannot be defined
    calmar: Optional[float]
    sharpe: Optional[float]
    sortino: Optional[float]
    trade_mode: int                   # 1 = REAL, 0 = PAPER
    rdyn_pct: float                   # risk per trade in % (risk_ratio * 100)
    duration_days: int
    first_close: Optional[datetime]
    last_close: Optional[datetime]
    current_loss_streak: int = 0 

def _mean(xs: Sequence[float]) -> float:
    return sum(xs) / len(xs)


def _std_pop(xs: Sequence[float]) -> float:
    m = _mean(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / len(xs))


def _downside_dev(xs: Sequence[float]) -> float:
    neg = [x for x in xs if x < 0]
    if not neg:
        return 0.0
    return math.sqrt(sum(x * x for x in neg) / len(neg))


def _sigmoid(x: float) -> float:
    if x >= 0:
        return 1.0 / (1.0 + math.exp(-x))
    e = math.exp(x)
    return e / (1.0 + e)


def rdyn_from_cagr(cagr_pct: float, p: Optional[RdynParams] = None) -> float:
    """Rdyn in % for a given CAGR in %. cagr_pct may be +/-inf (saturates at r_max / r_min)."""
    p = p or RdynParams()
    if math.isinf(cagr_pct):
        s = 1.0 if cagr_pct > 0 else 0.0
    else:
        s = _sigmoid(p.k * (cagr_pct - p.c_mid))
    return p.r_min + (p.r_max - p.r_min) * s


def _cagr_pct_raw(start: float, end: float, days: int) -> float:
    years = days / DAYS_PER_YEAR
    if years <= 0 or start <= 0:
        return 0.0
    if end <= 0:
        return -100.0
    exponent = math.log(end / start) / years
    if exponent > 700:                      # exp() would overflow
        return math.inf
    return (math.exp(exponent) - 1.0) * 100.0


def compute_portfolio_stats(
    trades: Sequence[ClosedTrade],
    start_equity: float,
    *,
    rdyn: Optional[RdynParams] = None,
    mode: Optional[ModeParams] = None,
) -> PortfolioStats:
    if not (start_equity > 0) or math.isinf(start_equity):
        raise ValueError(f"start_equity must be a positive number, got {start_equity}")
    rdyn = rdyn or RdynParams()
    mode = mode or ModeParams()

    ordered: List[ClosedTrade] = sorted(trades, key=lambda t: t.finished_at)

    equity = start_equity
    peak = start_equity            # the script keeps peakEquity and allTimeHighEquity; they are always equal
    max_dd = 0.0
    max_dd_usdt = 0.0
    rois: List[float] = []
    wins = 0
    losing_streak = 0
    current_loss_streak = 0
    real = True

    for t in ordered:
        roi = t.pnl / equity if equity > 0 else -1.0
        rois.append(roi)
        equity += t.pnl

        if equity > peak:
            peak = equity
        dd = (peak - equity) / peak if peak > 0 else 0.0
        max_dd = max(max_dd, dd)
        max_dd_usdt = max(max_dd_usdt, peak - equity)

        if t.pnl > 0:
            wins += 1
            losing_streak = 0
            current_loss_streak = 0
        else:
            losing_streak += 1
            current_loss_streak += 1

        if real:
            if dd >= mode.max_dd or losing_streak >= mode.max_consecutive_losses:
                real = False
        elif equity >= peak:       # back at the all-time high
            real = True
            losing_streak = 0

    n = len(ordered)
    pnl = equity - start_equity
    fees_total = sum(t.fees for t in ordered)

    if n:
        first, last = ordered[0].finished_at, ordered[-1].finished_at
        duration_days = (last.date() - first.date()).days + 1
    else:
        first = last = None
        duration_days = 0

    gains = [r for r in rois if r > 0]
    losses = [r for r in rois if r < 0]
    avg_gain = _mean(gains) if gains else 0.0
    avg_loss = _mean(losses) if losses else 0.0

    pnls = [t.pnl for t in ordered]
    wins_pnl = [p for p in pnls if p > 0]
    losses_pnl = [p for p in pnls if p < 0]     # strictly negative (breakeven excluded)
    avg_win_usdt = _mean(wins_pnl) if wins_pnl else 0.0
    avg_loss_usdt = _mean(losses_pnl) if losses_pnl else 0.0

    win_rate = wins / n if n else None
    er_usdt = (win_rate * avg_win_usdt + (1 - win_rate) * avg_loss_usdt) if n else None

    rr = avg_win_usdt / abs(avg_loss_usdt) if avg_loss_usdt < 0 else None

    # Aggregate Sharpe / Sortino: mean and std (resp. downside deviation) are
    # taken over the WHOLE per-trade roi sequence, not per trade.
    std = _std_pop(rois) if n else 0.0
    sharpe = _mean(rois) / std if n and std > 0 else None
    dd_dev = _downside_dev(rois) if n else 0.0
    sortino = _mean(rois) / dd_dev if n and dd_dev > 0 else None

    cagr_raw = _cagr_pct_raw(start_equity, equity, duration_days) if n else 0.0
    cagr_pct = cagr_raw if math.isfinite(cagr_raw) else None
    calmar = (cagr_raw / 100.0) / max_dd if math.isfinite(cagr_raw) and max_dd > 0 else None

    return PortfolioStats(
        trades_count=n,
        wins=wins,
        losses=n - wins,
        pnl=pnl,
        fees_usdt=fees_total,
        net_pnl=pnl - fees_total,
        start_equity=start_equity,
        end_equity=equity,
        win_rate_pct=win_rate * 100 if win_rate is not None else None,
        monthly_trades_rate=(n / duration_days) * DAYS_PER_MONTH if n else None,
        equity_percent=(equity / start_equity - 1.0) * 100.0,
        max_dd_percent=max_dd * 100.0,
        max_dd_usdt=max_dd_usdt,
        avg_gain_pct=avg_gain * 100.0 if n else None,
        avg_loss_pct=avg_loss * 100.0 if n else None,
        avg_win_usdt=avg_win_usdt,
        avg_loss_usdt=avg_loss_usdt,
        er_usdt=er_usdt,
        rr=rr,
        cagr_pct=cagr_pct,
        calmar=calmar,
        sharpe=sharpe,
        sortino=sortino,
        trade_mode=1 if real else 0,
        rdyn_pct=rdyn_from_cagr(cagr_raw, rdyn),
        duration_days=duration_days,
        first_close=first,
        last_close=last,
        current_loss_streak=current_loss_streak,
    )


# ---------------------------------------------------------------------------
# Month-by-month breakdown
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class MonthStats:
    month: int                      # 1..12
    trades_count: int
    wins: int
    losses: int                     # pnl < 0 (breakeven is neither)
    rr: Optional[float]             # avg win / |avg loss|; 0.0 = no wins; None = wins but no losses
    win_rate_pct: float             # 0.0 for a month without trades
    pnl: float                      # USDT, before fees
    pnl_total: float                # USDT, running total since 1 January
    roi_pct: Optional[float]        # pnl / equity at the start of the month * 100
    cumulative_roi_pct: float       # (equity at month end / start_equity - 1) * 100
    fees_usdt: float
    start_equity: float             # equity at the start of the month
    end_equity: float


def compute_monthly_stats(
    trades: Sequence[ClosedTrade],  # closed trades of ONE calendar year
    start_equity: float,            # equity on 1 January
    last_month: int = 12,
) -> List[MonthStats]:
    """One row per month from January to last_month, including months without trades.
    A trade belongs to the month (UTC) it closed in."""
    if not (start_equity > 0) or math.isinf(start_equity):
        raise ValueError(f"start_equity must be a positive number, got {start_equity}")

    rows: List[MonthStats] = []
    equity = start_equity
    for month in range(1, last_month + 1):
        in_month = [t for t in trades if t.finished_at.month == month]
        wins = [t.pnl for t in in_month if t.pnl > 0]
        losses = [t.pnl for t in in_month if t.pnl < 0]
        pnl = sum(t.pnl for t in in_month)
        month_start, equity = equity, equity + pnl

        if losses:
            rr = _mean(wins) / abs(_mean(losses)) if wins else 0.0
        else:
            rr = None if wins else 0.0

        rows.append(MonthStats(
            month=month,
            trades_count=len(in_month),
            wins=len(wins),
            losses=len(losses),
            rr=rr,
            win_rate_pct=len(wins) / len(in_month) * 100.0 if in_month else 0.0,
            pnl=pnl,
            pnl_total=equity - start_equity,
            roi_pct=pnl / month_start * 100.0 if month_start > 0 else None,
            cumulative_roi_pct=(equity / start_equity - 1.0) * 100.0,
            fees_usdt=sum(t.fees for t in in_month),
            start_equity=month_start,
            end_equity=equity,
        ))
    return rows
