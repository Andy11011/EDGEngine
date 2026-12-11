"""
edge-node-bt-api.py — read-only API for the signals EDGEScannerBT wrote into Postgres.

Separate from main-api.py on purpose: the BT history can be months long (the main API caps /edge_signals at 48h
because the live scanner purges older rows), and it is not part of the trading dashboard's hot path.

Like main-api.py it holds ONLY a Postgres pool (signals_db_async.SignalsDB, DATABASE_URL), no AWS, no Nautilus.
It defines the FastAPI `app`; to serve it either run this file directly

    python edge-node-bt-api.py          # PORT (default 8001), LOG_LEVEL

or point any ASGI runner at the `app` object (the hyphens in the filename rule out `module:attr` strings, which
is why edge-point.py loads main-api.py by path; the __main__ block below avoids that by passing `app` straight
to uvicorn).

Which rows are "BT signals"?  edge_signals holds live rows (source='live') and historical ones (source='historical'),
and the live scanner also writes historical rows when it backfills its warm-up window. EDGEScannerBT marks its rows
with a "donchian_1w" block in the payload, so by default (origin=bt) only rows carrying that block are returned.
origin=all returns every historical row. If the live scanner had already stored the same bar's signal, EDGEScannerBT
could not overwrite it (the table is unique on symbol/timeframe/signal_type/bar_time), so that row has no marker and
only shows up with origin=all.

Routes:
  - /bt/signals          list, filterable by symbol / type / tier / timeframe / time range, paginated
  - /bt/signals/{id}     one signal with its full payload (all indicator values)
  - /bt/summary          counts grouped by symbol | signal_type | tier | timeframe | day
  - /health              DB ping
  - /help                lists every route
"""

from __future__ import annotations

import json
import os
import re
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional

import asyncpg
from fastapi import FastAPI, HTTPException, Query
from fastapi.routing import APIRoute
from pydantic import BaseModel

from signals_db_async import SignalsDB


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    if SignalsDB._instance is not None:
        await SignalsDB._instance.close()


app = FastAPI(title="EDGE BT signals", lifespan=lifespan)

SIGNAL_TYPES = ("OB_CROSSOVER", "OB_CROSSUNDER", "OS_CROSSOVER", "OS_CROSSUNDER")
TIERS = ("GOLDEN", "SILVER", "PLATINUM")
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,20}$")
_TIMEFRAME_RE = re.compile(r"^\d{1,3}-(MINUTE|HOUR|DAY)$")
MAX_LIMIT = 5000

# Condition that identifies rows written by EDGEScannerBT (see module docstring).
_BT_ONLY = "payload ? 'donchian_1w'"


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------
class BtSignalOut(BaseModel):
    id: int
    symbol: str
    signal_type: str
    timeframe: str
    mlmi: float                                  # MLMI prediction (stored in the legacy "rsi" column)
    close_price: float
    bar_time: datetime                           # bar OPEN time, UTC
    source: str
    tier: Optional[str] = None                   # GOLDEN | SILVER | PLATINUM
    strong_bullish_bars_ago: Optional[int] = None
    zvol_cluster: Optional[str] = None
    supertrend_uptrend: Optional[bool] = None
    donchian_bullish: Optional[bool] = None      # intraday Donchian on the signal bar
    donchian_1w_bullish: Optional[bool] = None   # weekly gate (always true for BT rows)
    created_at: datetime


class BtSignalDetail(BtSignalOut):
    payload: Dict[str, Any]


class BtSignalsResponse(BaseModel):
    count: int                                   # rows in this page
    total: int                                   # rows matching the filters
    limit: int
    offset: int
    signals: List[BtSignalOut]


class BtSummaryRow(BaseModel):
    key: str
    count: int
    first_bar_time: datetime
    last_bar_time: datetime


class BtSummaryResponse(BaseModel):
    group_by: str
    total: int
    rows: List[BtSummaryRow]


class HelpEndpoint(BaseModel):
    method: str
    path: str
    description: str


# ---------------------------------------------------------------------------
# Query building
# ---------------------------------------------------------------------------
_SELECT = """
    id, symbol, signal_type, timeframe, rsi AS mlmi, close_price::float8 AS close_price,
    bar_time, source, created_at,
    payload->>'tier' AS tier,
    (payload->'zvolume'->>'strong_bullish_bars_ago')::int AS strong_bullish_bars_ago,
    payload->'zvolume'->>'cluster' AS zvol_cluster,
    (payload->'supertrend'->>'uptrend')::boolean AS supertrend_uptrend,
    (payload->'donchian'->>'bullish')::boolean AS donchian_bullish,
    (payload->'donchian_1w'->>'bullish')::boolean AS donchian_1w_bullish
"""


async def _db() -> SignalsDB:
    return await SignalsDB.get_instance()


def _csv(value: Optional[str], *, name: str, allowed: Optional[tuple] = None,
         pattern: Optional[re.Pattern] = None, upper: bool = True) -> Optional[List[str]]:
    if not value:
        return None
    items = [v.strip().upper() if upper else v.strip() for v in value.split(",") if v.strip()]
    if not items:
        return None
    bad = [v for v in items if (allowed is not None and v not in allowed) or (pattern is not None and not pattern.match(v))]
    if bad:
        hint = f"; use {', '.join(allowed)}" if allowed else ""
        raise HTTPException(status_code=422, detail=f"Invalid {name}: {bad}{hint}")
    return items


def _aware(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is not None and dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)      # naive input = UTC
    return dt


class _Where:
    """Builds a parameterised WHERE clause; every value goes through $n placeholders."""

    def __init__(self) -> None:
        self.parts: List[str] = []
        self.args: List[Any] = []

    def add(self, sql: str, value: Any) -> None:
        self.args.append(value)
        self.parts.append(sql.replace("$?", f"${len(self.args)}"))

    def raw(self, sql: str) -> None:
        self.parts.append(sql)

    @property
    def clause(self) -> str:
        return "WHERE " + " AND ".join(self.parts) if self.parts else ""


def _build_where(
    *, symbol: Optional[str], signal_type: Optional[str], tier: Optional[str], timeframe: Optional[str],
    since: Optional[datetime], until: Optional[datetime], days: Optional[int], origin: str,
) -> _Where:
    w = _Where()
    w.raw("source = 'historical'")
    if origin == "bt":
        w.raw(_BT_ONLY)

    symbols = _csv(symbol, name="symbol", pattern=_SYMBOL_RE)
    if symbols:
        w.add("symbol = ANY($?::text[])", symbols)
    types = _csv(signal_type, name="signal_type", allowed=SIGNAL_TYPES)
    if types:
        w.add("signal_type = ANY($?::text[])", types)
    tiers = _csv(tier, name="tier", allowed=TIERS)
    if tiers:
        w.add("payload->>'tier' = ANY($?::text[])", tiers)
    tfs = _csv(timeframe, name="timeframe", pattern=_TIMEFRAME_RE)
    if tfs:
        w.add("timeframe = ANY($?::text[])", tfs)

    since, until = _aware(since), _aware(until)
    if since is None and days is not None:
        since = datetime.now(timezone.utc) - timedelta(days=days)
    if since is not None:
        w.add("bar_time >= $?", since)
    if until is not None:
        w.add("bar_time < $?", until)
    if since is not None and until is not None and since >= until:
        raise HTTPException(status_code=422, detail="'since' must be earlier than 'until'")
    return w


_SINCE_Q = Query(None, description="Only bars at/after this time (ISO-8601; naive = UTC). Overrides `days`.")
_UNTIL_Q = Query(None, description="Only bars before this time (ISO-8601; naive = UTC)")
_DAYS_Q = Query(30, ge=1, le=3650, description="Look back this many days (ignored when `since` is given)")
_ORIGIN_Q = Query("bt", description="bt = rows written by EDGEScannerBT | all = every historical row")


def _check_origin(origin: str) -> str:
    origin = (origin or "bt").lower()
    if origin not in ("bt", "all"):
        raise HTTPException(status_code=422, detail="origin must be 'bt' or 'all'")
    return origin


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.get("/bt/signals", response_model=BtSignalsResponse, summary="Signals found by EDGEScannerBT")
async def get_bt_signals(
    symbol: Optional[str] = Query(None, description="e.g. BTCUSDT (comma separated for several)"),
    signal_type: Optional[str] = Query(None, description="OB_CROSSOVER | OB_CROSSUNDER | OS_CROSSOVER | OS_CROSSUNDER (comma separated)"),
    tier: Optional[str] = Query(None, description="GOLDEN | SILVER | PLATINUM (comma separated)"),
    timeframe: Optional[str] = Query(None, description="e.g. 15-MINUTE"),
    since: Optional[datetime] = _SINCE_Q,
    until: Optional[datetime] = _UNTIL_Q,
    days: Optional[int] = _DAYS_Q,
    origin: str = _ORIGIN_Q,
    order: Literal["desc", "asc"] = Query("desc", description="by bar_time"),
    limit: int = Query(500, ge=1, le=MAX_LIMIT),
    offset: int = Query(0, ge=0, le=1_000_000),
):
    """Newest first by default. `total` is the number of rows matching the filters, so a client can page with
    limit/offset until offset >= total."""
    w = _build_where(symbol=symbol, signal_type=signal_type, tier=tier, timeframe=timeframe,
                     since=since, until=until, days=days, origin=_check_origin(origin))
    direction = "ASC" if order == "asc" else "DESC"
    n = len(w.args)
    try:
        db = await _db()
        async with db.pool.acquire() as conn:
            total = await conn.fetchval(f"SELECT count(*) FROM edge_signals {w.clause}", *w.args)
            rows = await conn.fetch(
                f"SELECT {_SELECT} FROM edge_signals {w.clause} "
                f"ORDER BY bar_time {direction}, id {direction} LIMIT ${n + 1} OFFSET ${n + 2}",
                *w.args, limit, offset,
            )
    except asyncpg.UndefinedTableError:
        return BtSignalsResponse(count=0, total=0, limit=limit, offset=offset, signals=[])
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not read edge_signals: {e}")
    signals = [BtSignalOut(**dict(r)) for r in rows]
    return BtSignalsResponse(count=len(signals), total=total, limit=limit, offset=offset, signals=signals)


@app.get("/bt/signals/{signal_id}", response_model=BtSignalDetail, summary="One BT signal with its full payload")
async def get_bt_signal(signal_id: int, origin: str = _ORIGIN_Q):
    cond = "id = $1 AND source = 'historical'" + (f" AND {_BT_ONLY}" if _check_origin(origin) == "bt" else "")
    try:
        db = await _db()
        async with db.pool.acquire() as conn:
            row = await conn.fetchrow(f"SELECT {_SELECT}, payload FROM edge_signals WHERE {cond}", signal_id)
    except asyncpg.UndefinedTableError:
        row = None
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not read edge_signals: {e}")
    if row is None:
        raise HTTPException(status_code=404, detail=f"No BT signal with id {signal_id}")
    d = dict(row)
    payload = d["payload"]
    if isinstance(payload, (str, bytes)):               # asyncpg returns JSONB as text by default
        payload = json.loads(payload)
    d["payload"] = payload or {}
    return BtSignalDetail(**d)


_GROUP_EXPR = {
    "symbol": "symbol",
    "signal_type": "signal_type",
    "tier": "COALESCE(payload->>'tier', 'none')",
    "timeframe": "timeframe",
    "day": "to_char(bar_time AT TIME ZONE 'UTC', 'YYYY-MM-DD')",
}


@app.get("/bt/summary", response_model=BtSummaryResponse, summary="BT signal counts grouped by symbol / type / tier / timeframe / day")
async def get_bt_summary(
    group_by: Literal["symbol", "signal_type", "tier", "timeframe", "day"] = Query("symbol"),
    symbol: Optional[str] = Query(None, description="comma separated"),
    signal_type: Optional[str] = Query(None, description="comma separated"),
    tier: Optional[str] = Query(None, description="comma separated"),
    timeframe: Optional[str] = Query(None),
    since: Optional[datetime] = _SINCE_Q,
    until: Optional[datetime] = _UNTIL_Q,
    days: Optional[int] = _DAYS_Q,
    origin: str = _ORIGIN_Q,
    limit: int = Query(200, ge=1, le=MAX_LIMIT),
):
    """Most signals first (for group_by=day: newest day first)."""
    w = _build_where(symbol=symbol, signal_type=signal_type, tier=tier, timeframe=timeframe,
                     since=since, until=until, days=days, origin=_check_origin(origin))
    expr = _GROUP_EXPR[group_by]
    order = "key DESC" if group_by == "day" else "count DESC, key"
    try:
        db = await _db()
        async with db.pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT {expr} AS key, count(*)::int AS count, min(bar_time) AS first_bar_time, "
                f"max(bar_time) AS last_bar_time FROM edge_signals {w.clause} "
                f"GROUP BY 1 ORDER BY {order} LIMIT ${len(w.args) + 1}",
                *w.args, limit,
            )
    except asyncpg.UndefinedTableError:
        rows = []
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not read edge_signals: {e}")
    out = [BtSummaryRow(**dict(r)) for r in rows]
    return BtSummaryResponse(group_by=group_by, total=sum(r.count for r in out), rows=out)


@app.get("/health", summary="Postgres ping")
async def health():
    try:
        db = await _db()
        async with db.pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as e:
        return {"status": "degraded", "postgres": {"status": "failed", "detail": str(e)}}
    return {"status": "ok", "postgres": {"status": "connected", "detail": None}}


@app.get("/help", response_model=List[HelpEndpoint], summary="List all available API endpoints")
async def help_endpoints():
    """Built from the registered routes at request time, so it can't drift out of date."""
    endpoints: List[HelpEndpoint] = []
    for route in app.routes:
        if not isinstance(route, APIRoute) or not route.include_in_schema:
            continue
        description = route.summary or (route.endpoint.__doc__ or "").strip().split("\n")[0]
        for method in sorted(route.methods - {"HEAD", "OPTIONS"}):
            endpoints.append(HelpEndpoint(method=method, path=route.path, description=description))
    return endpoints


if __name__ == "__main__":
    import uvicorn

    print(f"🚀 EDGE BT API on port {os.getenv('PORT', '8001')}", file=sys.stderr)
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8001")),
        log_level=os.getenv("LOG_LEVEL", "info").lower(),
    )
