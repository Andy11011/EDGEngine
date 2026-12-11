"""EDGEScannerBT: historical-only scan of ALL Binance spot pairs on Nautilus' BacktestEngine, results -> edge_signals.

No live data: no TradingNode, no subscriptions, no pair reconciler, no webhook / SQS, no purge loop.
Only public Binance kline endpoints are used (no API keys).

Pipeline
    1. UNIVERSE   every TRADING spot pair on Binance (quote asset BT_QUOTE_ASSETS, default USDT; stable-vs-stable
                  pairs excluded). --symbols overrides the list.
    2. 1W GATE    each pair's closed weekly candles go through the Donchian indicator (same code as EdgeDesk's
                  donchian.js). A pair passes only if its Donchian signal is BULLISH on the last closed week.
                  Pairs with too little weekly history (< ~period + ma_period weeks) cannot pass. This runs
                  BEFORE the engine because the engine needs its data up front: the gate decides which pairs'
                  15m history is worth downloading at all.
    3. ENGINE     the pairs that passed are loaded into a BacktestEngine (batches of BT_BATCH_SIZE pairs, one
                  engine per batch). One strategy, EdgeBTStrategy, receives every bar in on_bar and runs MLMI
                  (signal source), SuperTrend (filter), Z-Score Volume (tier) exactly like EDGEScanner. The
                  intraday Donchian is computed and stored in the payload; it only filters when
                  DONCHIAN_FILTER=1 (default 0, the Donchian check already happened on the weekly timeframe).
                  engine.run() returns when the data is exhausted, so no "history finished" detection is needed.
    4. DB         every kept signal goes into edge_signals with source='historical' (idempotent on
                  symbol/timeframe/signal_type/bar_time), written after each batch. The payload contains
                  "donchian_1w" with the weekly values that let the pair through.

Nautilus gets: instruments (built from Binance exchangeInfo), bars (from REST klines, timestamped on bar OPEN
like EDGEScanner's time_bars_timestamp_on_close=False) and the strategy. The 1-minute volume deltas for the
Z-Score Volume are still fetched over REST (intrabar_delta.py), exactly as in EDGEScanner.

NOTE: EDGEScanner's purge loop deletes edge_signals rows whose bar_time is older than SIGNAL_TTL_HOURS. If the live
scanner is running, older historical rows written here will disappear within an hour. Use --ttl-only to write only
rows that would survive that purge.

Environment: same names/defaults as EDGEScanner (DATABASE_URL, BINANCE_BAR_INTERVAL, HISTORICAL_BARS, MLMI_*,
SUPERTREND_*, ZVOL_*, VOLUME_*, DISPLAY_TIMEZONE, SIGNAL_TTL_HOURS), plus:
    DONCHIAN_PERIOD / DONCHIAN_MA_PERIOD / DONCHIAN_MA_TYPE / DONCHIAN_USE_CLOSE    intraday Donchian (10/40/SMA/1)
    DONCHIAN_1W_PERIOD / _MA_PERIOD / _MA_TYPE / _USE_CLOSE                         weekly gate; each falls back to the DONCHIAN_* value
    DONCHIAN_FILTER         0     1 = also require the intraday Donchian to be bullish on the signal bar
    BT_QUOTE_ASSETS         USDT  comma separated quote assets, or ALL
    BT_EXCLUDE_BASES        USDC,FDUSD,TUSD,USDP,DAI,AEUR,EUR,USDE,XUSD,BUSD,USD1   base assets to skip
    BT_GATE_CONCURRENCY     5     parallel weekly checks
    BT_CONCURRENCY          3     parallel downloads of pair history
    BT_BATCH_SIZE           20    pairs per BacktestEngine run (bounds memory)
    BT_PAIR_STAGGER_SECONDS 0.5   delay between starting downloads (Binance rate limits)
"""

from __future__ import annotations

import argparse
import asyncio
import functools
import os
import re
import sys
import time
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Optional

from nautilus_trader.backtest.engine import BacktestEngine
from nautilus_trader.config import BacktestEngineConfig, LoggingConfig, StrategyConfig
from nautilus_trader.model.currencies import USDT
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.enums import AccountType, CurrencyType, OmsType
from nautilus_trader.model.identifiers import InstrumentId, Symbol, Venue
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Currency, Money, Price, Quantity
from nautilus_trader.trading.strategy import Strategy

from donchian import Donchian, DonchianConfig, DonchianResult
from intrabar_delta import MINUTE_MS, _http_get, intrabar_deltas, supports as intrabar_supported
from mlmi import MLMI, MLMIResult
from signal_sink import SIGNAL_SYMBOLS, bar_time_local, bar_time_utc, display_timezone_info
from signals_db_async import SignalsDB
from supertrend import SuperTrend, SuperTrendResult
from zscore_volume import BEARISH_DIVERGENCE, NEUTRAL, STRONG_BULLISH, ZScoreVolume, ZScoreVolumeResult

# Volume tiers: the Z-Score Volume cluster of the signal bar decides the tier.
TIER_GOLDEN = "GOLDEN"          # Strong Bullish
TIER_SILVER = "SILVER"          # Bearish Divergence
TIER_PLATINUM = "PLATINUM"      # Neutral
TIERS = (TIER_GOLDEN, TIER_SILVER, TIER_PLATINUM)
_TIER_BY_CLUSTER = {STRONG_BULLISH: TIER_GOLDEN, BEARISH_DIVERGENCE: TIER_SILVER, NEUTRAL: TIER_PLATINUM}

_BINANCE_INTERVALS = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d"}
PAGE = 1000
WEEK_MS = 7 * 24 * 3600 * 1000


def log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


# -----------------------------------------------------------------------------
# Config (defaults are the ones EDGEScanner.main() uses)
# -----------------------------------------------------------------------------
def _parse_interval_minutes(interval_str: str) -> int:
    """'15-MINUTE' / '1-HOUR' / '1-DAY' -> minutes."""
    m = re.match(r"(\d+)-(MINUTE|HOUR|DAY)", interval_str, re.IGNORECASE)
    if not m:
        raise ValueError(f"Unsupported interval format: {interval_str}")
    value, unit = int(m.group(1)), m.group(2).upper()
    return value * {"MINUTE": 1, "HOUR": 60, "DAY": 1440}[unit]


def _binance_interval(minutes: int) -> str:
    if minutes % 1440 == 0:
        s = f"{minutes // 1440}d"
    elif minutes % 60 == 0:
        s = f"{minutes // 60}h"
    else:
        s = f"{minutes}m"
    if s not in _BINANCE_INTERVALS:
        raise ValueError(f"Binance has no {s} kline interval (valid: {sorted(_BINANCE_INTERVALS)})")
    return s


def _csv_env(name: str, default: str) -> tuple[str, ...]:
    return tuple(t.strip().upper() for t in os.getenv(name, default).split(",") if t.strip())


def _donchian_1w_config(base: DonchianConfig) -> DonchianConfig:
    e = os.getenv
    return DonchianConfig(
        period=int(e("DONCHIAN_1W_PERIOD", str(base.period))),
        ma_period=int(e("DONCHIAN_1W_MA_PERIOD", str(base.ma_period))),
        ma_type=e("DONCHIAN_1W_MA_TYPE", base.ma_type).strip().upper(),
        use_close=e("DONCHIAN_1W_USE_CLOSE", "1" if base.use_close else "0") == "1",
    )


@dataclass(frozen=True)
class BTConfig:
    bar_interval: str
    binance_interval: str
    bar_ms: int
    historical_bars: int
    # MLMI
    mlmi_k: int
    momentum_window: int
    band_window: int
    band_min_bars: int
    zone_threshold: float
    confirm_threshold: float
    aligned_labels: bool
    # SuperTrend
    supertrend_period: int
    supertrend_factor: float
    supertrend_filter: bool
    # Donchian: intraday (stored / optional filter) and the weekly gate
    donchian: DonchianConfig
    donchian_filter: bool
    donchian_1w: DonchianConfig
    # Z-Score Volume
    zvol_length: int
    zvol_max_points: int
    zvol_anchor: str
    zvol_cvd_mode: str
    intrabar: bool
    intrabar_history_bars: int
    volume_filter: bool
    volume_filter_types: tuple[str, ...]
    volume_lookback_bars: int
    volume_tiers: tuple[str, ...]

    @classmethod
    def from_env(cls, historical_bars: Optional[int] = None) -> "BTConfig":
        e = os.getenv
        bar_interval = e("BINANCE_BAR_INTERVAL", "15-MINUTE")
        minutes = _parse_interval_minutes(bar_interval)
        bar_ms = minutes * MINUTE_MS
        hist = historical_bars if historical_bars is not None else int(e("HISTORICAL_BARS", "3000"))
        zvol_length = int(e("ZVOL_LENGTH", "20"))
        zvol_max_points = int(e("ZVOL_MAX_POINTS", "200"))
        cvd_mode = e("ZVOL_CVD_MODE", "intrabar").strip().lower()
        tiers = _csv_env("VOLUME_TIERS", ",".join(TIERS))
        if not tiers or any(t not in TIERS for t in tiers):
            raise ValueError(f"VOLUME_TIERS must be a comma separated subset of {list(TIERS)}, got {tiers!r}")
        dc = DonchianConfig.from_env()
        return cls(
            bar_interval=bar_interval,
            binance_interval=_binance_interval(minutes),
            bar_ms=bar_ms,
            historical_bars=hist,
            mlmi_k=int(e("MLMI_K", "200")),
            momentum_window=int(e("MLMI_MOMENTUM_WINDOW", "20")),
            band_window=int(e("MLMI_BAND_WINDOW", "30000")),
            band_min_bars=int(e("MLMI_BAND_MIN_BARS", "20000")),
            zone_threshold=float(e("MLMI_ZONE_THRESHOLD", "0.0")),
            confirm_threshold=float(e("MLMI_CONFIRM_THRESHOLD", "0.0")),
            aligned_labels=e("MLMI_ALIGNED_LABELS", "0") == "1",
            supertrend_period=int(e("SUPERTREND_PERIOD", "30")),
            supertrend_factor=float(e("SUPERTREND_FACTOR", "8.0")),
            supertrend_filter=e("SUPERTREND_FILTER", "1") == "1",
            donchian=dc,
            donchian_filter=e("DONCHIAN_FILTER", "0") == "1",
            donchian_1w=_donchian_1w_config(dc),
            zvol_length=zvol_length,
            zvol_max_points=zvol_max_points,
            zvol_anchor=e("ZVOL_ANCHOR", "1D").strip(),
            zvol_cvd_mode=cvd_mode,
            intrabar=cvd_mode == "intrabar" and intrabar_supported(bar_ms),
            # exact 1-minute deltas for the signal window + the percentile window; older bars use candle direction
            intrabar_history_bars=hist + zvol_max_points + zvol_length + 100,
            volume_filter=e("VOLUME_FILTER", "1") == "1",
            volume_filter_types=_csv_env("VOLUME_FILTER_TYPES", "OS_CROSSOVER"),
            volume_lookback_bars=int(e("VOLUME_LOOKBACK_BARS", "2")),
            volume_tiers=tiers,
        )


# -----------------------------------------------------------------------------
# Binance public endpoints (blocking; run them in threads)
# -----------------------------------------------------------------------------
def _get_retry(path: str, params: dict, tries: int = 4):
    for attempt in range(1, tries + 1):
        try:
            return _http_get(path, params)
        except Exception:
            if attempt == tries:
                raise
            time.sleep(5.0 * attempt)       # most likely a rate limit: back off


def fetch_klines(symbol: str, interval: str, start_ms: int, end_ms: int) -> list:
    """Klines whose open time is in [start_ms, end_ms], oldest first."""
    rows: list = []
    while True:
        page = _get_retry("/api/v3/klines", {"symbol": symbol, "interval": interval,
                                             "startTime": start_ms, "endTime": end_ms, "limit": PAGE})
        rows += page
        if len(page) < PAGE:
            return rows
        start_ms = int(page[-1][0]) + 1


def discover_symbols(only: Optional[set[str]] = None) -> dict[str, dict]:
    """TRADING spot pairs of Binance as {symbol: exchangeInfo entry}. `only` = explicit symbols (no quote /
    exclude filtering)."""
    quotes = _csv_env("BT_QUOTE_ASSETS", "USDT")
    exclude = set(_csv_env("BT_EXCLUDE_BASES", "USDC,FDUSD,TUSD,USDP,DAI,AEUR,EUR,USDE,XUSD,BUSD,USD1"))
    info = _get_retry("/api/v3/exchangeInfo", {"permissions": "SPOT"})
    out: dict[str, dict] = {}
    for s in info.get("symbols", []):
        if s.get("status") != "TRADING" or not s.get("isSpotTradingAllowed", True):
            continue
        if only is not None:
            if s["symbol"] not in only:
                continue
        else:
            if "ALL" not in quotes and s.get("quoteAsset", "").upper() not in quotes:
                continue
            if s.get("baseAsset", "").upper() in exclude:
                continue
        out[s["symbol"]] = s
    return dict(sorted(out.items()))


# -----------------------------------------------------------------------------
# Stage 1: weekly Donchian gate
# -----------------------------------------------------------------------------
def gate_1w(symbol: str, c: BTConfig) -> Optional[dict]:
    """Weekly Donchian on closed 1w candles. Returns the weekly values if the signal is bullish on the last
    closed week (pair passes), else None."""
    dc = Donchian(c.donchian_1w)
    now_ms = int(time.time() * 1000)
    rows = fetch_klines(symbol, "1w", now_ms - (dc.bars_to_ready + 12) * WEEK_MS, now_ms)
    rows = [r for r in rows if int(r[6]) < now_ms]              # closed weeks only
    res: Optional[DonchianResult] = None
    for r in rows:
        res = dc.update(float(r[2]), float(r[3]), float(r[4]))
    if res is None or not res.signal:
        return None
    return {
        "week_open_ms": int(rows[-1][0]),
        "upper": res.upper, "lower": res.lower, "middle": res.middle, "ma": res.ma,
        "bullish": res.signal, "crossover": res.crossover, "weeks": len(rows),
        "config": {"period": c.donchian_1w.period, "ma_period": c.donchian_1w.ma_period,
                   "ma_type": c.donchian_1w.ma_type, "use_close": c.donchian_1w.use_close},
    }


# -----------------------------------------------------------------------------
# Filters (same rules as EDGEScanner)
# -----------------------------------------------------------------------------
def volume_tier(c: BTConfig, signal_type: str, vol_ok: bool, zv: Optional[ZScoreVolumeResult]) -> Optional[str]:
    if not (c.volume_filter and signal_type in c.volume_filter_types):
        return None
    if vol_ok:
        return TIER_GOLDEN
    if zv is None or zv.label is None:
        return None
    return _TIER_BY_CLUSTER.get(zv.label)


def reject_reason(c: BTConfig, signal_type: str, st: Optional[SuperTrendResult],
                  dc: Optional[DonchianResult], tier: Optional[str]) -> Optional[str]:
    if c.supertrend_filter and (st is None or not st.uptrend):
        return "SuperTrend not in uptrend"
    if c.donchian_filter and (dc is None or not dc.signal):
        return "Donchian not bullish"
    if c.volume_filter and signal_type in c.volume_filter_types:
        if tier is None:
            return "volume cluster not available yet"
        if tier not in c.volume_tiers:
            return f"{tier} tier not enabled"
    return None


def build_item(c: BTConfig, symbol: str, ts_ms: int, close: float, signal_type: str, res: MLMIResult,
               st: Optional[SuperTrendResult], dc: Optional[DonchianResult], zv: Optional[ZScoreVolumeResult],
               strong_bars_ago: Optional[int], tier: Optional[str], gate: dict) -> dict:
    """One signal in the shape SignalsDB.insert_signal expects (payload layout = EDGEScanner's + donchian)."""
    payload = {
        "symbol": f"{symbol}.BINANCE",
        "type": signal_type,
        "signal_symbol": SIGNAL_SYMBOLS.get(signal_type, ""),
        "tier": tier,
        "utc_time": bar_time_utc(ts_ms),
        "local_time": bar_time_local(ts_ms),
        "rsi": res.prediction,
        "mlmi": {
            "prediction": res.prediction,
            "prediction_ma": res.prediction_ma,
            "upper": res.upper,
            "lower": res.lower,
            "ob_level": res.ob_level,
            "os_level": res.os_level,
            "zone": res.zone,
            "confirmation_zone": res.confirmation_zone,
        },
        "supertrend": {"uptrend": st.uptrend, "value": st.value, "flipped": st.flipped} if st else None,
        "donchian": (
            {"upper": dc.upper, "lower": dc.lower, "middle": dc.middle, "ma": dc.ma,
             "bullish": dc.signal, "crossover": dc.crossover}
            if dc else None
        ),
        "donchian_1w": gate,
        "zvolume": (
            {"z": zv.z, "cvd": zv.cvd, "cluster": zv.label, "strong_bullish_bars_ago": strong_bars_ago}
            if zv else None
        ),
        "close": close,
        "timestamp": ts_ms,
        "source": "historical",
    }
    return {
        "symbol": symbol,
        "signal_type": signal_type,
        "timeframe": c.bar_interval,
        "bar_time_ms": ts_ms,
        "rsi": res.prediction,          # column name kept; value is the MLMI prediction
        "close": close,
        "source": "historical",
        "payload": payload,
    }


# -----------------------------------------------------------------------------
# Stage 2a: download one pair's history (blocking, REST)
# -----------------------------------------------------------------------------
VENUE = Venue("BINANCE")


def _new_indicators(c: BTConfig):
    mlmi = MLMI(
        num_neighbors=c.mlmi_k, momentum_window=c.momentum_window, band_window=c.band_window,
        band_min_bars=c.band_min_bars, zone_threshold=c.zone_threshold,
        confirmation_threshold=c.confirm_threshold, aligned_labels=c.aligned_labels,
    )
    st = SuperTrend(period=c.supertrend_period, factor=c.supertrend_factor)
    dc = Donchian(c.donchian)
    zv = ZScoreVolume(length=c.zvol_length, max_points=c.zvol_max_points, anchor=c.zvol_anchor,
                      cvd_mode=c.zvol_cvd_mode)
    return mlmi, st, dc, zv


@dataclass
class PairData:
    symbol: str
    info: dict                                  # Binance exchangeInfo entry (builds the instrument)
    gate: dict                                  # weekly Donchian values that let the pair through
    rows: list = field(default_factory=list)    # closed klines, oldest first
    deltas: dict = field(default_factory=dict)  # bar open ms -> 1-minute volume delta


def download_pair(symbol: str, info: dict, gate: dict, c: BTConfig) -> PairData:
    mlmi, st, dc, zv = _new_indicators(c)
    warmup = max(mlmi.bars_to_ready, st.bars_to_ready, dc.bars_to_ready, zv.bars_to_ready)
    now_ms = int(time.time() * 1000)
    rows = fetch_klines(symbol, c.binance_interval, now_ms - (c.historical_bars + warmup) * c.bar_ms, now_ms)
    rows = [r for r in rows if int(r[6]) < now_ms]              # closed bars only
    data = PairData(symbol, info, gate, rows)
    if rows and c.intrabar:
        last_open = int(rows[-1][0])
        first_open = max(int(rows[0][0]), last_open - (c.intrabar_history_bars - 1) * c.bar_ms)
        first_open = first_open // c.bar_ms * c.bar_ms
        call = functools.partial(intrabar_deltas, symbol, first_open, last_open, c.bar_ms)
        for attempt in (1, 2, 3):
            try:
                data.deltas = call()
                break
            except Exception as e:
                if attempt == 3:
                    log(f"❌ {symbol}: no 1-minute volume deltas ({e!r}); Z-Score Volume uses the candle "
                        f"direction, so Strong Bullish may differ from TradingView")
                else:
                    log(f"⚠️ {symbol}: 1m volume deltas failed ({e!r}), retrying")
                    time.sleep(5.0 * attempt)
    return data


# -----------------------------------------------------------------------------
# Stage 2b: Nautilus objects (instrument, bars) from Binance data
# -----------------------------------------------------------------------------
def _decimals(step: str) -> int:
    """'0.01000000' -> 2, '1.00000000' -> 0."""
    s = step.rstrip("0")
    return len(s.split(".")[1]) if "." in s else 0


def _currency(code: str) -> Currency:
    try:
        return Currency.from_str(code)
    except Exception:
        return Currency(code, 8, 0, code, CurrencyType.CRYPTO)


def make_instrument(info: dict) -> CurrencyPair:
    """CurrencyPair from a Binance exchangeInfo entry. Size precision is fixed to 8 (the precision of kline
    volumes) so no volume is rounded; price precision comes from the tick size."""
    filters = {f["filterType"]: f for f in info.get("filters", [])}
    price_prec = _decimals(filters.get("PRICE_FILTER", {}).get("tickSize", "0.00000001"))
    symbol = info["symbol"]
    quote = _currency(info["quoteAsset"])
    return CurrencyPair(
        instrument_id=InstrumentId(Symbol(symbol), VENUE),
        raw_symbol=Symbol(symbol),
        base_currency=_currency(info["baseAsset"]),
        quote_currency=quote,
        price_precision=price_prec,
        size_precision=8,
        price_increment=Price(10 ** -price_prec, precision=price_prec),
        size_increment=Quantity(1e-08, precision=8),
        lot_size=None,
        max_quantity=None,
        min_quantity=None,
        max_notional=None,
        min_notional=None,
        max_price=None,
        min_price=None,
        margin_init=Decimal(0),
        margin_maint=Decimal(0),
        maker_fee=Decimal("0.001"),
        taker_fee=Decimal("0.001"),
        ts_event=0,
        ts_init=0,
    )


def make_bars(bar_type: BarType, instrument: CurrencyPair, rows: list) -> list[Bar]:
    """Klines -> Bars stamped on bar OPEN (like EDGEScanner's time_bars_timestamp_on_close=False)."""
    out = []
    for r in rows:
        ts = int(r[0]) * 1_000_000
        out.append(Bar(
            bar_type,
            instrument.make_price(float(r[1])), instrument.make_price(float(r[2])),
            instrument.make_price(float(r[3])), instrument.make_price(float(r[4])),
            instrument.make_qty(float(r[5])),
            ts, ts,
        ))
    return out


# -----------------------------------------------------------------------------
# Stage 2c: the strategy the engine runs (same logic as EDGEScanner's, minus everything live)
# -----------------------------------------------------------------------------
class EdgeBTConfig(StrategyConfig, frozen=True):
    bar_types: tuple[str, ...] = ()


class _PairState:
    __slots__ = ("data", "mlmi", "st", "dc", "zv", "n_bars", "last_strong", "kept", "dropped")

    def __init__(self, c: BTConfig, data: PairData):
        self.data = data
        self.mlmi, self.st, self.dc, self.zv = _new_indicators(c)
        self.n_bars = 0
        self.last_strong = -1
        self.kept = 0
        self.dropped = 0


class EdgeBTStrategy(Strategy):
    def __init__(self, config: EdgeBTConfig, bt: BTConfig, pairs: dict[InstrumentId, PairData]):
        super().__init__(config)
        self._bt = bt
        self._pairs = pairs
        self._states: dict[InstrumentId, _PairState] = {}
        self.items: list[dict] = []

    def on_start(self) -> None:
        for iid, data in self._pairs.items():
            self._states[iid] = _PairState(self._bt, data)
        for bt_str in self.config.bar_types:
            self.subscribe_bars(BarType.from_str(bt_str))

    def on_bar(self, bar: Bar) -> None:
        c = self._bt
        state = self._states.get(bar.bar_type.instrument_id)
        if state is None:
            return
        ts_ms = bar.ts_event // 1_000_000
        o, h, l, cl, v = float(bar.open), float(bar.high), float(bar.low), float(bar.close), float(bar.volume)

        # every indicator sees every bar, before any early exit
        state.n_bars += 1
        st = state.st.update(h, l, cl)
        dc = state.dc.update(h, l, cl)
        zv = state.zv.update(ts_ms, o, cl, v, state.data.deltas.get(ts_ms))
        if zv.strong_bullish:
            state.last_strong = state.n_bars
        strong_bars_ago = state.n_bars - state.last_strong if state.last_strong >= 0 else None
        res = state.mlmi.update(cl)
        if res is None or not res.signals:
            return

        symbol = state.data.symbol
        vol_ok = strong_bars_ago is not None and strong_bars_ago <= c.volume_lookback_bars
        for signal_type in res.signals:
            tier = volume_tier(c, signal_type, vol_ok, zv)
            if reject_reason(c, signal_type, st, dc, tier) is not None:
                state.dropped += 1
                continue
            self.items.append(build_item(c, symbol, ts_ms, cl, signal_type, res, st, dc, zv,
                                         strong_bars_ago, tier, state.data.gate))
            state.kept += 1

    def stats(self) -> dict[str, dict]:
        return {s.data.symbol: {"bars": s.n_bars, "kept": s.kept, "dropped": s.dropped}
                for s in self._states.values()}


def run_engine(c: BTConfig, batch: list[PairData]) -> tuple[list[dict], dict[str, dict]]:
    """Replay one batch of pairs on a fresh BacktestEngine (blocking). Returns (signals, per-pair stats)."""
    engine = BacktestEngine(config=BacktestEngineConfig(logging=LoggingConfig(bypass_logging=True)))
    try:
        engine.add_venue(
            venue=VENUE,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=None,
            starting_balances=[Money(1_000, USDT)],
        )
        pairs: dict[InstrumentId, PairData] = {}
        bar_types: list[str] = []
        for data in batch:
            if not data.rows:
                continue
            inst = make_instrument(data.info)
            bar_type = BarType.from_str(f"{inst.id}-{c.bar_interval}-LAST-EXTERNAL")
            engine.add_instrument(inst)
            engine.add_data(make_bars(bar_type, inst, data.rows))
            pairs[inst.id] = data
            bar_types.append(str(bar_type))
        if not pairs:
            return [], {}
        strategy = EdgeBTStrategy(EdgeBTConfig(bar_types=tuple(bar_types)), c, pairs)
        engine.add_strategy(strategy)
        engine.run()                                        # returns when all bars have been delivered
        items = sorted(strategy.items, key=lambda it: (it["bar_time_ms"], it["symbol"], it["signal_type"]))
        return items, strategy.stats()
    finally:
        engine.dispose()


# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------
def _parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Historical scan of all Binance pairs: 1w Donchian gate, then MLMI + SuperTrend + Z-Score Volume -> edge_signals")
    ap.add_argument("--symbols", help="only these Binance symbols (comma separated) instead of every pair")
    ap.add_argument("--bars", type=int, help="signal-eligible bars to look back (overrides HISTORICAL_BARS)")
    ap.add_argument("--ttl-only", action="store_true",
                    help="write only signals newer than SIGNAL_TTL_HOURS (the ones EDGEScanner's purge would keep)")
    return ap.parse_args()


async def amain(args: argparse.Namespace) -> int:
    cfg = BTConfig.from_env(args.bars)
    d, w = cfg.donchian, cfg.donchian_1w
    log(f"🕒 Display timezone: {display_timezone_info()}")
    log(f"🧪 EDGEScannerBT | historical only | interval={cfg.bar_interval}, bars={cfg.historical_bars} | "
        f"1w gate: Donchian({w.period}, {w.ma_period}, {w.ma_type}, {'close' if w.use_close else 'high'}) | "
        f"supertrend=({cfg.supertrend_period}, {cfg.supertrend_factor}) filter={'ON' if cfg.supertrend_filter else 'off'} | "
        f"intraday donchian=({d.period}, {d.ma_period}, {d.ma_type}) filter={'ON' if cfg.donchian_filter else 'off'} | "
        f"zvol=({cfg.zvol_length}, {cfg.zvol_anchor}, {cfg.zvol_cvd_mode}"
        f"{' -> bar fallback' if cfg.zvol_cvd_mode == 'intrabar' and not cfg.intrabar else ''})")

    db = await SignalsDB.get_instance()                         # fail fast if DATABASE_URL is missing
    loop = asyncio.get_running_loop()

    only = {s.strip().upper() for s in args.symbols.split(",") if s.strip()} if args.symbols else None
    universe = await loop.run_in_executor(None, discover_symbols, only)
    if only:
        missing = sorted(only - set(universe))
        if missing:
            log(f"⚠️ not TRADING on Binance spot, skipped: {', '.join(missing)}")
    symbols = list(universe)
    log(f"🔎 {len(symbols)} pair(s) to check on the 1w Donchian")

    # ---- stage 1: weekly gate ----
    gate_sem = asyncio.Semaphore(max(1, int(os.getenv("BT_GATE_CONCURRENCY", "5"))))
    passed: dict[str, dict] = {}
    gate_failed: list[str] = []

    async def gate_one(sym: str) -> None:
        async with gate_sem:
            try:
                g = await loop.run_in_executor(None, gate_1w, sym, cfg)
            except Exception as e:
                gate_failed.append(sym)
                log(f"❌ {sym}: 1w check failed ({e!r})")
                return
            if g is not None:
                passed[sym] = g
            await asyncio.sleep(0.1)

    await asyncio.gather(*(gate_one(s) for s in symbols))
    log(f"🚪 1w Donchian: {len(passed)}/{len(symbols)} pair(s) bullish"
        f"{f', {len(gate_failed)} could not be checked' if gate_failed else ''}")

    # ---- stage 2: batches of passed pairs -> download -> BacktestEngine -> DB ----
    dl_sem = asyncio.Semaphore(max(1, int(os.getenv("BT_CONCURRENCY", "3"))))
    stagger = float(os.getenv("BT_PAIR_STAGGER_SECONDS", "0.5"))
    batch_size = max(1, int(os.getenv("BT_BATCH_SIZE", "20")))
    ttl_hours = int(os.getenv("SIGNAL_TTL_HOURS", "48"))
    min_ts = int((time.time() - ttl_hours * 3600) * 1000)
    totals = {"pairs": 0, "kept": 0, "inserted": 0, "existing": 0, "skipped_old": 0, "db_errors": 0}
    failed: list[str] = []

    async def download_one(sym: str) -> Optional[PairData]:
        async with dl_sem:
            try:
                data = await loop.run_in_executor(None, download_pair, sym, universe[sym], passed[sym], cfg)
            except Exception as e:
                failed.append(sym)
                log(f"❌ {sym}: download failed ({e!r})")
                return None
            await asyncio.sleep(stagger)
            return data

    names = list(passed)
    for i in range(0, len(names), batch_size):
        chunk = names[i:i + batch_size]
        log(f"📦 batch {i // batch_size + 1}/{-(-len(names) // batch_size)}: downloading {len(chunk)} pair(s)")
        downloads = []
        for sym in chunk:
            downloads.append(asyncio.create_task(download_one(sym)))
            await asyncio.sleep(stagger)
        batch = [d for d in await asyncio.gather(*downloads) if d is not None]

        try:
            items, stats = await loop.run_in_executor(None, run_engine, cfg, batch)
        except Exception as e:
            failed.extend(d.symbol for d in batch)
            log(f"❌ engine run failed for {[d.symbol for d in batch]} ({e!r})")
            continue

        new = dup = old = err = 0
        for it in items:
            if args.ttl_only and it["bar_time_ms"] < min_ts:
                old += 1
                continue
            try:
                row_id = await db.insert_signal(**it, notify=False)    # bulk history: don't wake listeners
            except Exception as e:
                err += 1
                log(f"❌ {it['symbol']}: DB insert failed ({e!r})")
                continue
            if row_id is None:
                dup += 1
            else:
                new += 1
        for sym, st in stats.items():
            log(f"✅ {sym}: {st['bars']} bars, {st['kept']} signal(s) kept ({st['dropped']} filtered out)")
        log(f"🗄️ batch written: {new} new, {dup} existing"
            f"{f', {old} older than {ttl_hours}h skipped' if old else ''}{f', {err} DB errors' if err else ''}")
        totals["pairs"] += len(stats)
        totals["kept"] += len(items)
        totals["inserted"] += new
        totals["existing"] += dup
        totals["skipped_old"] += old
        totals["db_errors"] += err

    log(f"🏁 done: {totals['pairs']} pair(s) replayed, {totals['kept']} signal(s) kept, {totals['inserted']} inserted, "
        f"{totals['existing']} already in edge_signals"
        f"{f', {totals['skipped_old']} skipped (older than {ttl_hours}h)' if totals['skipped_old'] else ''}"
        f"{f', {totals['db_errors']} DB errors' if totals['db_errors'] else ''}")
    if failed:
        log(f"⚠️ failed: {', '.join(failed)}")
    await db.close()
    return 1 if (failed or totals["db_errors"]) else 0


def main() -> None:
    args = _parse_args()
    try:
        sys.exit(asyncio.run(amain(args)))
    except KeyboardInterrupt:
        pass
    except Exception as e:
        log(f"❌ {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()