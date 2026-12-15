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
  - /help                lists every route with the name, type, default and meaning of every parameter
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
from fastapi import FastAPI, HTTPException, Path, Query
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field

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
    id: int = Field(..., description="Row id in edge_signals; use it with /bt/signals/{id}.")
    symbol: str = Field(..., description="Binance symbol, e.g. 'BTCUSDT'.")
    signal_type: str = Field(..., description="OB_CROSSOVER | OB_CROSSUNDER | OS_CROSSOVER | OS_CROSSUNDER (overbought/oversold MLMI crosses).")
    timeframe: str = Field(..., description="Bar size, e.g. '15-MINUTE'.")
    mlmi: float = Field(..., description="MLMI prediction value at the signal bar (stored in the legacy 'rsi' column).")
    close_price: float = Field(..., description="Close of the signal bar, USDT.")
    bar_time: datetime = Field(..., description="OPEN time of the signal bar, UTC.")
    source: str = Field(..., description="Always 'historical' here: BT rows are back-tested, not live.")
    tier: Optional[str] = Field(None, description="GOLDEN | SILVER | PLATINUM; null = untiered signal type.")
    strong_bullish_bars_ago: Optional[int] = Field(None, description="Bars since the last strong bullish Z-volume bar; null if none.")
    zvol_cluster: Optional[str] = Field(None, description="Z-volume cluster label of the signal bar, if recorded.")
    supertrend_uptrend: Optional[bool] = Field(None, description="True when SuperTrend was in an uptrend on the signal bar.")
    donchian_bullish: Optional[bool] = Field(None, description="Intraday Donchian channel bullish flag on the signal bar.")
    donchian_1w_bullish: Optional[bool] = Field(None, description="Weekly Donchian gate (always true for BT rows).")
    created_at: datetime = Field(..., description="When the row was written to Postgres.")


class BtSignalDetail(BtSignalOut):
    payload: Dict[str, Any] = Field(..., description="Full stored payload: every indicator value computed for the signal.")


class BtSignalsResponse(BaseModel):
    count: int = Field(..., description="Rows in this page.")
    total: int = Field(..., description="Rows matching the filters (all pages); page with limit/offset until offset >= total.")
    limit: int = Field(..., description="Page size that was applied.")
    offset: int = Field(..., description="Rows skipped before this page.")
    signals: List[BtSignalOut] = Field(..., description="The signals of this page.")


class BtSummaryRow(BaseModel):
    key: str = Field(..., description="Value of the group_by field (symbol, signal type, tier or 'none', timeframe, or YYYY-MM-DD day).")
    count: int = Field(..., description="Signals in this group.")
    first_bar_time: datetime = Field(..., description="Earliest signal bar in the group (UTC).")
    last_bar_time: datetime = Field(..., description="Latest signal bar in the group (UTC).")


class BtSummaryResponse(BaseModel):
    group_by: str = Field(..., description="The grouping that was applied.")
    total: int = Field(..., description="Sum of count over the returned rows.")
    rows: List[BtSummaryRow] = Field(..., description="Groups, most signals first (newest day first for group_by=day).")


class HelpParameter(BaseModel):
    name: str = Field(..., description="Parameter or body-field name.")
    location: str = Field(..., description="'query', 'path', 'header' or 'body'.")
    type: str = Field(..., description="Value type, e.g. integer, string, boolean, enum(a|b).")
    required: bool = Field(..., description="True if the call fails without it.")
    default: Optional[Any] = Field(None, description="Value used when omitted.")
    description: Optional[str] = Field(None, description="What the variable means, units and allowed values.")


class HelpEndpoint(BaseModel):
    method: str = Field(..., description="HTTP method.")
    path: str = Field(..., description="URL path; {name} marks a path parameter.")
    description: str = Field(..., description="What the endpoint does.")
    parameters: List[HelpParameter] = Field(default_factory=list, description="Every query/path/header parameter and body field with type, default and meaning.")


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
    symbol: Optional[str] = Query(None, description="Only this Binance symbol, e.g. BTCUSDT (comma separated for several)"),
    signal_type: Optional[str] = Query(None, description="OB_CROSSOVER | OB_CROSSUNDER | OS_CROSSOVER | OS_CROSSUNDER (comma separated)"),
    tier: Optional[str] = Query(None, description="GOLDEN | SILVER | PLATINUM (comma separated)"),
    timeframe: Optional[str] = Query(None, description="Bar size, e.g. 15-MINUTE (comma separated for several)"),
    since: Optional[datetime] = _SINCE_Q,
    until: Optional[datetime] = _UNTIL_Q,
    days: Optional[int] = _DAYS_Q,
    origin: str = _ORIGIN_Q,
    order: Literal["desc", "asc"] = Query("desc", description="Sort direction by bar_time: desc = newest first, asc = oldest first"),
    limit: int = Query(500, ge=1, le=MAX_LIMIT, description="Page size (max 5000)"),
    offset: int = Query(0, ge=0, le=1_000_000, description="Rows to skip, for paging"),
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
async def get_bt_signal(signal_id: int = Path(..., description="Row id of the signal, as returned in `id` by /bt/signals."), origin: str = _ORIGIN_Q):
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
    group_by: Literal["symbol", "signal_type", "tier", "timeframe", "day"] = Query("symbol", description="What to count signals by"),
    symbol: Optional[str] = Query(None, description="Only these Binance symbols, e.g. BTCUSDT (comma separated)"),
    signal_type: Optional[str] = Query(None, description="OB_CROSSOVER | OB_CROSSUNDER | OS_CROSSOVER | OS_CROSSUNDER (comma separated)"),
    tier: Optional[str] = Query(None, description="GOLDEN | SILVER | PLATINUM (comma separated)"),
    timeframe: Optional[str] = Query(None, description="Bar size, e.g. 15-MINUTE (comma separated)"),
    since: Optional[datetime] = _SINCE_Q,
    until: Optional[datetime] = _UNTIL_Q,
    days: Optional[int] = _DAYS_Q,
    origin: str = _ORIGIN_Q,
    limit: int = Query(200, ge=1, le=MAX_LIMIT, description="Max groups to return"),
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
    """Response: status ("ok" | "degraded"), postgres {status: "connected" | "failed", detail: error text or null}."""
    try:
        db = await _db()
        async with db.pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as e:
        return {"status": "degraded", "postgres": {"status": "failed", "detail": str(e)}}
    return {"status": "ok", "postgres": {"status": "connected", "detail": None}}


def _ref_name(schema: Dict[str, Any]) -> Optional[str]:
    ref = schema.get("$ref")
    return ref.split("/")[-1] if ref else None


def _schema_type(schema: Dict[str, Any]) -> str:
    if "$ref" in schema:
        return _ref_name(schema) or "object"
    if "enum" in schema:
        return "enum(" + "|".join(str(v) for v in schema["enum"]) + ")"
    for key in ("anyOf", "oneOf"):
        if key in schema:
            parts = [_schema_type(x) for x in schema[key] if x.get("type") != "null"]
            return " | ".join(parts) or "any"
    t = schema.get("type", "any")
    if t == "array":
        return f"array[{_schema_type(schema.get('items', {}))}]"
    return str(t)


def _help_parameters(spec: Dict[str, Any], operation: Dict[str, Any]) -> List[HelpParameter]:
    """Parameters and JSON body fields of one operation, read from the OpenAPI schema."""
    out: List[HelpParameter] = []
    for prm in operation.get("parameters", []):
        sch = prm.get("schema", {})
        out.append(HelpParameter(
            name=prm["name"], location=prm["in"], type=_schema_type(sch),
            required=bool(prm.get("required")), default=sch.get("default"),
            description=prm.get("description") or sch.get("description"),
        ))
    body = operation.get("requestBody", {}).get("content", {}).get("application/json", {}).get("schema")
    if body:
        model = spec.get("components", {}).get("schemas", {}).get(_ref_name(body) or "", {})
        required = set(model.get("required", []))
        for name, sch in model.get("properties", {}).items():
            out.append(HelpParameter(
                name=name, location="body", type=_schema_type(sch), required=name in required,
                default=sch.get("default"), description=sch.get("description"),
            ))
    return out


@app.get("/help", response_model=List[HelpEndpoint], summary="List all available API endpoints and their parameters")
async def help_endpoints():
    """Built from the OpenAPI schema at request time, so it can't drift out of date. Each endpoint lists
    every parameter (query / path / header) and body field with its type, default and meaning."""
    spec = app.openapi()
    endpoints: List[HelpEndpoint] = []
    for path, item in spec.get("paths", {}).items():
        for method in ("get", "post", "put", "patch", "delete"):
            operation = item.get(method)
            if operation is None:
                continue
            description = operation.get("summary") or (operation.get("description") or "").strip().split("\n")[0]
            endpoints.append(HelpEndpoint(
                method=method.upper(), path=path, description=description,
                parameters=_help_parameters(spec, operation),
            ))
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
