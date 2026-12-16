"""
main-api.py — the single, centralized, stateless read-api service from
MultiVenueTOD.md. Replaces api.py + the dashboard-facing half of the old
EDGETrader.py.

This module defines ONLY the FastAPI `app` and its routes — no server
startup code. Run it via edge-point.py (this file's hyphen means it can't
be imported with a normal `import` statement, so edge-point.py loads it by
file path via importlib instead — see that file for details).

Deliberately holds ONLY a Postgres connection pool:
  - no AWS credentials (no boto3, no Secrets Manager, no SQS send)
  - no trading logic (no nautilus_trader import at all)
  - no reference to the node processes (binance_real_node.py,
    binance_virtual_mainnet_node.py) — it can't be, they're separate
    containers now.

Everything it serves comes from Postgres:
  - /health           — node_heartbeats rows (written by the node processes
                         every ~15s) + a trivial DB ping.
  - /balance/virtual   — trades_config.virtual_balance_usdt (plain DB read);
                         PUT on the same path updates it (virtual only).
  - /balance/mainnet   — the real node's latest heartbeat balance snapshot.
  - /active_trades     — derived from trade_events (Opened without a later
                         Closed/Cancelled), not in-memory process state.
  - /trades_history    — every trade (open, closed, cancelled), one row per
                         trade plus its full event-sourced chain (entry
                         submitted/opened/filled, SL/TP placed, SL/TP hit,
                         closed/cancelled, rejections ...). Also
                         /trades_history/{trade_id} for a single trade.
  - /pnl /wr /total_trades_count /mounthly_trades_rate /equity_percent
    /max_dd_percent /er /rr /cagr /calmar /sharp /sortino /consecutive_losses /trade_mode /rdyn
                       — year-to-date portfolio statistics, computed from the
                         closed trades in trade_events (portfolio_metrics.py).
                         By DEFAULT they combine real AND virtual trades into
                         one portfolio (target=all); pass ?target=virtual or
                         ?target=real to restrict. /stats returns all of them
                         at once.
  - /tickers           — GET: pairs edge-scanner watches (latest row of
                         scanner_results_l1); POST: replace that list (TravisScanner).
  - /update_sl         — POST: move the stop-loss of an open trade by hand; GET
                         /update_sl/{request_id}: its outcome (implemented directly in this module).
  - /help              — lists every route this service exposes, with the name, type,
                         default and meaning of every parameter and body field.

Every request/response variable is described with pydantic Field(description=...) or
Query(description=...), so the same text shows up in /docs, /openapi.json and /help.
"""

from __future__ import annotations

import json
import os
import asyncio
import re
import sys
import time
import asyncpg
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple, Union

from fastapi import Depends, FastAPI, Header, HTTPException, Path, Query
from fastapi.routing import APIRoute
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, StrictFloat, StrictInt, field_validator

from portfolio_metrics import ClosedTrade, PortfolioStats, compute_portfolio_stats
from trade_metrics import compute_trade_metrics
from trades_db_async import TradeEventsDB

app = FastAPI()

VENUE = "binance"

# Optional BNB/USDT rate used to value BNB-denominated fees when the fill events
# themselves don't carry `bnb_usdt_price`. Unset -> BNB fees stay unpriced and the
# trade's net_pnl is null instead of being guessed (pnl / win / roi_pct do not depend on fees).
_bnb_fallback_raw = os.getenv("BNB_USDT_FALLBACK_PRICE")
BNB_USDT_FALLBACK: Optional[float] = float(_bnb_fallback_raw) if _bnb_fallback_raw else None


class TradeStatus(BaseModel):
    """One currently open trade (see /active_trades)."""
    trade_id: str = Field(..., description="Unique trade id, '<TICKER>_<signal time>_<target>', e.g. 'BTCUSDT_20260115T093000_real'.")
    state: str = Field(..., description="Always 'Opened': the trade has an Opened event and no Closed/Cancelled event yet. "
                                        "Use /trades_history/{trade_id} for the detailed lifecycle.")
    instrument: str = Field(..., description="Nautilus instrument id: ticker + venue, e.g. 'BTCUSDT.BINANCE'.")
    side: str = Field(..., description="'BUY' (long) or 'SELL' (short).")
    size: float = Field(..., description="Position size in base-asset units (e.g. BTC), calculated from equity, risk ratio, entry and stop-loss.")
    entry_price: Optional[float] = Field(..., description="Planned entry price (EP) in USDT; null if the trade has none.")
    sl_price: Optional[float] = Field(..., description="INITIAL stop-loss in USDT: the one the size was calculated from. It never changes, "
                                                       "even after the stop was moved with POST /update_sl.")
    tp_price: Optional[float] = Field(..., description="Take-profit price in USDT; null if the trade has none.")
    current_sl_price: Optional[float] = Field(None, description="Stop-loss resting now, in USDT: the last stop-loss moved with POST /update_sl, "
                                                                "or the initial one (sl_price) if it was never moved.")
    strategy: Optional[str] = Field(None, description="Entry strategy that manages the trade: 'smart' or 'classic'. Null for trades opened before the strategy was recorded.")


class TradeEventOut(BaseModel):
    """One immutable row of the trade's event log."""
    event_id: int = Field(..., description="Unique, increasing id of the event.")
    previous_event_id: Optional[int] = Field(..., description="event_id of the previous event of the same trade; null for the first one.")
    event_type: str = Field(..., description="What happened, e.g. EntrySubmitted, Opened, Filled, SLPlaced, TPPlaced, SLHit, TPHit, "
                                             "SLMoveRequested, SLMoveCancelSent, SLMoved, CancelRequested, CloseRequested, CloseFilled, "
                                             "OrderRejected, OrderDenied, RMultipleReached, Closed, Cancelled.")
    size: float = Field(..., description="Trade size in base-asset units.")
    ep: Optional[float] = Field(..., description="Planned entry price (USDT).")
    sl: Optional[float] = Field(..., description="INITIAL stop-loss (USDT), repeated on every event. Moves are in metadata.new_sl of SLMoved events.")
    tp: Optional[float] = Field(..., description="Take-profit price (USDT).")
    fill_price: Optional[float] = Field(..., description="Execution price (USDT) for fill events (Filled, SLHit, TPHit, CloseFilled, Closed); null otherwise.")
    close_reason: Optional[str] = Field(..., description="Why the position was exited (Closed event): sl_hit, tp_hit, user_close, "
                                                         "scanner_<signal type>, sl_update_failed_exit, protection_failed_exit ...")
    cancel_reason: Optional[str] = Field(..., description="Why the trade was cancelled (Cancelled event): entry_cancelled, target_before_fill, "
                                                          "price_beyond_sl, node_restart_lost, scanner_<signal type> ...")
    metadata: Optional[Dict[str, Any]] = Field(None, description="Event details: order_role (entry/sl/tp/close), client/venue order ids, "
                                                                 "last_qty, last_px, commission, reason, old_sl/new_sl, request_id ...")
    occurred_at: datetime = Field(..., description="When the event was written (UTC).")


class TradeMetricsOut(BaseModel):
    """Derived from the trade's events by trade_metrics.compute_trade_metrics
    (definitions live there). Null for trades that are still open."""
    ticker: str = Field(..., description="Instrument without the venue suffix, e.g. 'BTCUSDT'.")
    side: str = Field(..., description="'BUY' or 'SELL'.")
    target: str = Field(..., description="'virtual' (sandbox) or 'real' (live Binance).")
    win: Optional[bool] = Field(..., description="True when pnl > 0 (fees not considered); null if the PnL is unknown.")
    pnl: Optional[float] = Field(..., description="Profit/loss in USDT BEFORE fees: direction * (exit - entry fill) * size, direction +1 BUY / -1 SELL.")
    fee_usdt: float = Field(..., description="Fees paid in USDT (base-asset fees converted at the fill price), positive number.")
    fee_bnb: float = Field(..., description="Fees paid in BNB, native units. Reported only; not part of net_pnl.")
    fee_bnb_usdt: Optional[float] = Field(..., description="Always null: BNB fees are deliberately not valued in USDT.")
    net_pnl: Optional[float] = Field(..., description="pnl - fee_usdt (BNB fees excluded); null if fees could not be priced.")
    roi_pct: Optional[float] = Field(..., description="pnl / (entry fill price * size) * 100: return on the entry notional, before fees.")
    duration_s: Optional[float] = Field(..., description="Seconds spent in the position (entry fill -> finish); null if the entry never filled.")
    fills_complete: Optional[bool] = Field(..., description="False when the recorded fill quantities don't add up to the size (fees may be understated); "
                                                            "null if no fill quantities were recorded.")
    notes: List[str] = Field(default_factory=list, description="Why a field is null, and other caveats.")


class TradeHistory(BaseModel):
    """One trade (open, closed or cancelled) with its derived numbers."""
    trade_id: str = Field(..., description="Unique trade id.")
    target: str = Field(..., description="'virtual' (sandbox) or 'real' (live Binance).")
    instrument: str = Field(..., description="Instrument id, e.g. 'BTCUSDT.BINANCE'.")
    side: str = Field(..., description="'BUY' (long) or 'SELL' (short).")
    size: float = Field(..., description="Position size in base-asset units.")
    entry_price: Optional[float] = Field(..., description="Planned entry price (EP), USDT.")
    sl_price: Optional[float] = Field(..., description="INITIAL stop-loss, USDT (the one the size was calculated from).")
    tp_price: Optional[float] = Field(..., description="Take-profit price, USDT.")
    current_sl_price: Optional[float] = Field(None, description="Stop-loss resting now (or at the end, for a finished trade), USDT: the last "
                                                                "SLMoved value, else the initial sl_price.")
    strategy: Optional[str] = Field(None, description="Entry strategy that managed the trade: 'smart' or 'classic'. Null for trades recorded before the strategy was stored.")
    status: Literal["Open", "Closed", "Cancelled"] = Field(..., description="Open = no terminal event yet; Closed = position exited; "
                                                                            "Cancelled = cancelled (check cancel_reason and entry_fill_price).")
    entry_fill_price: Optional[float] = Field(..., description="Price the entry filled at, USDT; null if the entry never filled.")
    exit_price: Optional[float] = Field(..., description="Price of the exit fill (SL/TP/market close), USDT.")
    close_reason: Optional[str] = Field(..., description="Why the position was exited: sl_hit, tp_hit, user_close, scanner_<signal type> ...")
    cancel_reason: Optional[str] = Field(..., description="Why the trade was cancelled, if it was.")
    started_at: datetime = Field(..., description="Time of the trade's first event (UTC).")
    filled_at: Optional[datetime] = Field(..., description="Time the entry filled (UTC); null if it never did.")
    finished_at: Optional[datetime] = Field(..., description="Time of the terminal event (UTC); null while the trade is open.")
    events: Optional[List[TradeEventOut]] = Field(None, description="Full event chain in chronological order (only when include_events=true).")
    metrics: Optional[TradeMetricsOut] = Field(None, description="PnL / fees / ROI / duration; null while the trade is open.")


class HelpParameter(BaseModel):
    name: str = Field(..., description="Parameter or body-field name.")
    location: str = Field(..., description="Where it goes: 'query', 'path', 'header' or 'body' (JSON field).")
    type: str = Field(..., description="Value type, e.g. integer, number, string, boolean, array[string], enum(a|b).")
    required: bool = Field(..., description="True if the call fails without it.")
    default: Optional[Any] = Field(None, description="Value used when it is omitted.")
    description: Optional[str] = Field(None, description="What the variable means, units and allowed values.")


class HelpEndpoint(BaseModel):
    method: str = Field(..., description="HTTP method.")
    path: str = Field(..., description="URL path; {name} marks a path parameter.")
    description: str = Field(..., description="What the endpoint does.")
    parameters: List[HelpParameter] = Field(default_factory=list, description="Every query/path/header parameter and JSON body field the endpoint accepts.")


class BalanceResponse(BaseModel):
    source: str = Field(..., description='Which balance this is: "virtual" (configured), "testnet" or "mainnet" (real account).')
    balance_usdt: Optional[float] = Field(None, description="Equity / free balance in USDT; null when not available.")
    available: bool = Field(..., description="False when the balance could not be read (see detail).")
    detail: Optional[str] = Field(None, description="Why it is not available (stale heartbeat, DB error ...); null when available.")


class SetVirtualBalanceRequest(BaseModel):
    # gt=0: sizing raises PositionSizingError for equity <= 0, so reject it here
    # rather than storing a value that makes every virtual trade fail.
    # le=1e12 also keeps inf out of the NUMERIC column (NaN already fails gt=0).
    balance_usdt: float = Field(..., gt=0, le=1e12, description="New virtual equity in USDT (> 0). Used to size the NEXT virtual trade; open trades keep their size.")


class EdgeSignalOut(BaseModel):
    id: int = Field(..., description="Row id in edge_signals.")
    symbol: str = Field(..., description="Binance symbol, e.g. 'BTCUSDT'.")
    signal_type: str = Field(..., description="OB_CROSSOVER | OB_CROSSUNDER | OS_CROSSOVER | OS_CROSSUNDER (overbought/oversold MLMI crosses).")
    timeframe: str = Field(..., description="Bar size, e.g. '15-MINUTE'.")
    mlmi: float = Field(..., description="MLMI prediction value at the signal bar (stored in the legacy 'rsi' column).")
    close_price: float = Field(..., description="Close of the signal bar, USDT.")
    bar_time: datetime = Field(..., description="Open time of the signal bar (UTC).")
    source: str = Field(..., description="'live' (found by the running scanner) or 'historical' (back-filled).")
    strong_bullish_bars_ago: Optional[int] = Field(None, description="Bars since the last strong bullish Z-volume bar; null if none.")
    tier: Optional[str] = Field(None, description="GOLDEN | SILVER | PLATINUM; null = untiered type / row written before tiers existed.")


async def _get_db() -> TradeEventsDB:
    return await TradeEventsDB.get_instance()


# Optional shared secret for the stop-loss update (it moves a REAL stop order). Unset -> open, like
# PUT /balance/virtual; set SL_UPDATE_KEY and send it as the X-API-Key header.
SL_UPDATE_KEY = os.getenv("SL_UPDATE_KEY") or None


async def _require_sl_key(x_api_key: Optional[str] = Header(None, description="Shared secret; required only when SL_UPDATE_KEY is set on the server.")) -> None:
    if SL_UPDATE_KEY and x_api_key != SL_UPDATE_KEY:
        raise HTTPException(status_code=401, detail="Missing or invalid X-API-Key")




# ---------------------------------------------------------------------------
# /update_sl — move the stop-loss of an open trade.
# The API writes a request to Postgres; the owning real/virtual node performs
# the venue operation and records the result. No direct exchange access here.
# ---------------------------------------------------------------------------
FINAL_STATUSES = ("applied", "rejected", "failed")
HTTP_BY_STATUS = {"applied": 200, "processing": 202, "pending": 202, "rejected": 409, "failed": 502}


class SLUpdateRequest(BaseModel):
    trade_id: str = Field(
        ...,
        description="Id of the trade whose stop-loss should move, as returned by /active_trades "
                    "(e.g. 'BTCUSDT_20260115T093000_real'). The trade must be open with its entry filled.",
        examples=["BTCUSDT_20260115T093000_real"],
    )
    new_sl: float = Field(
        ...,
        gt=0,
        description="The new stop-loss trigger price, in quote currency (USDT). For a long it must be "
                    "at or above the INITIAL stop-loss (the one the position size was calculated from) "
                    "and below the current market price; it is rounded to the instrument's tick size. "
                    "A SELL/short trade mirrors this (at or below the initial SL, above the price).",
        examples=[101.25],
    )
    wait_seconds: float = Field(
        10.0,
        ge=0,
        le=30,
        description="How long (seconds) the call waits for the node to finish moving the order before "
                    "answering. If it is not finished in time you get HTTP 202 with status 'processing'; "
                    "poll GET /update_sl/{request_id}. 0 = answer immediately.",
    )


class SLUpdateResponse(BaseModel):
    request_id: int = Field(..., description="Id of the request row in sl_update_requests; use it with GET /update_sl/{request_id}.")
    trade_id: str = Field(..., description="The trade the request was for.")
    target: Optional[str] = Field(None, description="Execution path of the trade: 'real' (live Binance) or 'virtual' (sandbox).")
    status: str = Field(
        ...,
        description="'pending' = node has not seen it yet; 'processing' = node accepted it and is swapping the order; "
                    "'applied' = the new stop-loss is live on the venue; 'rejected' = refused, nothing changed (see message); "
                    "'failed' = accepted but the swap did not complete (see message) — check the trade, a failed swap can "
                    "leave the position exited at market.",
    )
    message: Optional[str] = Field(None, description="Human-readable explanation of the status (reason for a refusal or failure).")
    initial_sl: Optional[float] = Field(None, description="Stop-loss the position size was calculated from; lower bound for new_sl on a long.")
    previous_sl: Optional[float] = Field(None, description="Stop-loss that was resting when the request was made.")
    requested_sl: float = Field(..., description="The stop-loss you asked for.")
    applied_sl: Optional[float] = Field(None, description="Stop-loss now live on the venue (after tick-size rounding). Only set when status is 'applied'.")



def _dump(model: BaseModel) -> Dict[str, Any]:
    return model.model_dump() if hasattr(model, "model_dump") else model.dict()


def _sl_update_response(row: Dict[str, Any], ctx: Optional[Dict[str, Any]]) -> JSONResponse:
    body = SLUpdateResponse(
        request_id=row["id"],
        trade_id=row["trade_id"],
        target=row.get("target"),
        status=row["status"],
        message=row.get("message"),
        initial_sl=ctx["initial_sl"] if ctx else None,
        previous_sl=ctx["current_sl"] if ctx else None,
        requested_sl=row["new_sl"],
        applied_sl=row.get("applied_sl"),
    )
    return JSONResponse(status_code=HTTP_BY_STATUS.get(row["status"], 200), content=_dump(body))


@app.post(
    "/update_sl",
    response_model=SLUpdateResponse,
    summary="Move the stop-loss of an open trade",
    description=(
        "Moves the stop-loss of an OPEN trade (entry filled, not yet closed) to `new_sl`.\n\n"
        "Rule for a long: `initial SL <= new_sl < current price`, and `new_sl` differs from the "
        "stop-loss that is resting now. The initial SL is the one the position size was calculated from. "
        "Binance spot cannot amend a stop order, so the node cancels the old one and places a new one; if "
        "the new one is refused the position is exited at market rather than left unprotected.\n\n"
        "Status codes: 200 applied; 202 still processing; 404 unknown trade; 409 trade not open / request "
        "already in progress / refused by the node; 422 new_sl violates the rule; 502 the swap failed."
    ),
    responses={
        202: {"model": SLUpdateResponse, "description": "Accepted, not finished within wait_seconds."},
        404: {"description": "No trade with this trade_id."},
        409: {"description": "Trade is not open, a request is already in progress, or the node refused (see message)."},
        422: {"description": "new_sl is below the initial SL (above it for a SELL)."},
        502: {"model": SLUpdateResponse, "description": "The node accepted it but the order swap failed."},
    },
    dependencies=[Depends(_require_sl_key)],
)
async def update_sl(body: SLUpdateRequest) -> JSONResponse:
    db = await _get_db()
    ctx = await db.get_sl_context(body.trade_id)
    if ctx is None:
        raise HTTPException(status_code=404, detail=f"trade {body.trade_id!r} not found")
    if ctx["terminal_type"] is not None:
        raise HTTPException(status_code=409, detail=f"trade is already finished ({ctx['terminal_type']})")
    if not ctx["filled"]:
        raise HTTPException(status_code=409, detail="entry is not filled yet; the stop-loss can only be moved on an open position")
    if ctx["initial_sl"] is None:
        raise HTTPException(status_code=409, detail="this trade has no stop-loss")

    initial_sl, current_sl = float(ctx["initial_sl"]), float(ctx["current_sl"])
    long = str(ctx["side"]).upper() == "BUY"
    if (body.new_sl < initial_sl) if long else (body.new_sl > initial_sl):
        raise HTTPException(
            status_code=422,
            detail=f"new_sl {body.new_sl} is {'below' if long else 'above'} the initial stop-loss {initial_sl}",
        )
    if body.new_sl == current_sl:
        raise HTTPException(status_code=409, detail=f"the stop-loss is already at {current_sl}")

    request_id = await db.enqueue_sl_update_request(body.trade_id, ctx["target"], body.new_sl, source="api")
    if request_id is None:
        raise HTTPException(status_code=409, detail="another stop-loss update for this trade is still in progress")

    loop = asyncio.get_running_loop()
    deadline = loop.time() + body.wait_seconds
    row = await db.get_sl_update_request(request_id)
    while row is not None and row["status"] not in FINAL_STATUSES and loop.time() < deadline:
        await asyncio.sleep(0.25)
        row = await db.get_sl_update_request(request_id)
    return _sl_update_response(row, ctx)


@app.get(
    "/update_sl/{request_id}",
    response_model=SLUpdateResponse,
    summary="Outcome of a stop-loss update request",
    description="Returns the current status of a request made with POST /update_sl (see its `status` field).",
    dependencies=[Depends(_require_sl_key)],
)
async def get_update_sl(
    request_id: int = Path(..., description="Id returned by POST /update_sl."),
) -> JSONResponse:
    db = await _get_db()
    row = await db.get_sl_update_request(request_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"request {request_id} not found")
    ctx = await db.get_sl_context(row["trade_id"])
    return _sl_update_response(row, ctx)

def _heartbeat_stale(hb: Optional[Dict[str, Any]], max_age_seconds: float = 60.0) -> bool:
    if hb is None or hb.get("updated_at") is None:
        return True
    updated_at = hb["updated_at"]
    if updated_at.tzinfo is None:
        updated_at = updated_at.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - updated_at).total_seconds() > max_age_seconds


@app.get("/health", summary="Node, SQS and Postgres health (from node heartbeats)")
async def health_check():
    """
    Reads node_heartbeats (written independently by binance_real_node.py
    and binance_virtual_mainnet_node.py every ~15s) instead of holding any
    live reference to those processes. A heartbeat older than 60s is
    treated the same as "not running" — a dead process stops writing,
    it doesn't write "not running".

    Overall status is "ok" when at least one node is healthy (trader running
    and its SQS connected); see `healthy_nodes` in the response.

    Response variables:
      status              "ok" when at least one node is healthy, else "degraded".
      healthy_nodes       names ("real", "virtual") of nodes whose trader runs and whose SQS is connected.
      active_trades_count number of open trades (null if it could not be read).
      dependencies        postgres / nautilus_real / nautilus_virtual / sqs, each {status, detail, ...}:
                            node status = running | starting | stale_heartbeat (no heartbeat for 60 s) | not_started,
                            trader_running = whether the Nautilus trader is running, last_seen = last heartbeat (UTC),
                            sqs status = connected | disconnected | unknown, updated_at = heartbeat time of that report.
    """
    try:
        db = await _get_db()
        postgres_status = {"status": "connected", "detail": None}
    except Exception as e:
        return {
            "status": "degraded",
            "active_trades_count": None,
            "dependencies": {
                "postgres": {"status": "failed", "detail": str(e)},
                "nautilus_real": {"status": "unknown"},
                "nautilus_virtual": {"status": "unknown"},
                "sqs": {"status": "unknown"},
            },
        }

    real_hb = await db.get_heartbeat(VENUE, "real")
    virtual_hb = await db.get_heartbeat(VENUE, "virtual")

    def node_status(hb: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        if hb is None:
            return {"status": "not_started", "trader_running": False}
        if _heartbeat_stale(hb):
            return {"status": "stale_heartbeat", "trader_running": False, "last_seen": hb["updated_at"].isoformat()}
        return {
            "status": "running" if hb["is_running"] else "starting",
            "trader_running": bool(hb["is_running"]),
            "detail": hb.get("detail"),
        }

    def sqs_status(*heartbeats: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        """There is ONE trade-events queue, consumed by whichever node processes
        are running. Each node reports what its own receive_message calls saw
        (see sqs.get_sqs_status / common_tasks.heartbeat_loop); edge-api never
        talks to AWS itself. The queue counts as connected when ANY fresh
        heartbeat reports a successful receive."""
        fresh = [hb for hb in heartbeats if hb is not None and not _heartbeat_stale(hb)]
        if not fresh:
            return {"status": "unknown", "detail": "no fresh node heartbeat", "updated_at": None}

        reported = [hb for hb in fresh if hb.get("sqs_ok") is not None]
        if not reported:
            return {
                "status": "unknown",
                "detail": "no node has reported sqs status yet",
                "updated_at": max(hb["updated_at"] for hb in fresh).isoformat(),
            }

        ok = [hb for hb in reported if hb["sqs_ok"]]
        if ok:
            newest = max(ok, key=lambda hb: hb["updated_at"])
            return {"status": "connected", "detail": None, "updated_at": newest["updated_at"].isoformat()}

        newest = max(reported, key=lambda hb: hb["updated_at"])
        return {
            "status": "disconnected",
            "detail": newest.get("sqs_detail"),
            "updated_at": newest["updated_at"].isoformat(),
        }

    real_status = node_status(real_hb)
    virtual_status = node_status(virtual_hb)
    sqs_state = sqs_status(real_hb, virtual_hb)

    try:
        active_trades = await db.get_active_trades()
        active_count = len(active_trades)
    except Exception:
        active_count = None

    # A node counts as healthy when its trader is running AND the (single)
    # trade-events queue is reachable. The API is "ok" as soon as AT LEAST ONE
    # node is healthy (a deployment may legitimately run only the virtual node,
    # or only the real one); it is "degraded" only when none is.
    sqs_connected = sqs_state.get("status") == "connected"
    healthy_nodes = [
        name
        for name, node in (("real", real_status), ("virtual", virtual_status))
        if node.get("trader_running") is True and sqs_connected
    ]
    overall_ok = bool(healthy_nodes)

    return {
        "status": "ok" if overall_ok else "degraded",
        "healthy_nodes": healthy_nodes,
        "active_trades_count": active_count,
        "dependencies": {
            "postgres": postgres_status,
            "nautilus_real": real_status,
            "nautilus_virtual": virtual_status,
            "sqs": sqs_state,
        },
    }


@app.get("/balance/virtual", response_model=BalanceResponse, summary="Configured virtual equity (USDT)")
async def get_virtual_usdt_balance():
    """Configured virtual equity (trades_config.virtual_balance_usdt) — a
    plain DB read, unchanged in behavior from the old api.py."""
    try:
        db = await _get_db()
        cfg = await db.get_trades_config()
        return BalanceResponse(source="virtual", balance_usdt=cfg["virtual_balance_usdt"], available=True)
    except Exception as e:
        return BalanceResponse(source="virtual", available=False, detail=str(e))


@app.put("/balance/virtual", response_model=BalanceResponse, summary="Set the virtual equity (USDT)")
async def set_virtual_usdt_balance(body: SetVirtualBalanceRequest):
    """Overwrites trades_config.virtual_balance_usdt (risk_ratio is left
    untouched). Virtual only — there is deliberately no way to set the real
    balance. The virtual node reads this value from the DB each time it sizes
    a trade, so the new equity applies to the next trade without a restart;
    trades already open keep the size they were opened with."""
    try:
        db = await _get_db()
        cfg = await db.update_trades_config(virtual_balance_usdt=body.balance_usdt)
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not update virtual balance: {e}")
    print(f"💾 PUT /balance/virtual: virtual_balance_usdt set to {cfg['virtual_balance_usdt']}", file=sys.stderr)
    return BalanceResponse(source="virtual", balance_usdt=cfg["virtual_balance_usdt"], available=True)


@app.get("/balance/mainnet", response_model=BalanceResponse, summary="Real account balance from the real node's latest heartbeat")
async def get_mainnet_usdt_balance():
    """Real node's latest balance snapshot, from its heartbeat row (edge-api
    has no live account/node reference anymore)."""
    try:
        db = await _get_db()
        hb = await db.get_heartbeat(VENUE, "real")
    except Exception as e:
        return BalanceResponse(source="mainnet", available=False, detail=str(e))

    if hb is None:
        return BalanceResponse(source="mainnet", available=False, detail="Real node has not reported a heartbeat yet")
    if _heartbeat_stale(hb):
        return BalanceResponse(source="mainnet", available=False, detail=f"Real node heartbeat is stale (last seen {hb['updated_at'].isoformat()})")
    if hb.get("balance_usdt") is None:
        return BalanceResponse(source="mainnet", available=False, detail=hb.get("detail") or "Balance not available yet")
    return BalanceResponse(source="mainnet", balance_usdt=float(hb["balance_usdt"]), available=True)


# ---------------------------------------------------------------------------
# /strategy — which entry strategy NEW trades use ('smart' by default).
# Stored in trades_config.entry_strategy; the nodes read it when a trade opens,
# so a change applies to the next trade without a restart. Trades already open
# keep the strategy they started with. A message that carries its own "strategy"
# field overrides this value for that one trade.
# ---------------------------------------------------------------------------
STRATEGY_WRITE_KEY = os.getenv("STRATEGY_WRITE_KEY") or None


class StrategyResponse(BaseModel):
    strategy: Literal["smart", "classic"] = Field(..., description="Entry strategy used for new trades.")
    available: List[str] = Field(default_factory=lambda: ["smart", "classic"], description="Accepted values.")


class SetStrategyRequest(BaseModel):
    strategy: Literal["smart", "classic"] = Field("smart", description="'smart' (default): waits for a qualifying candle close, long only (shorts fall back to classic). "
                                                                       "'classic': limit entry at EP.")


def _meta_dict(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    return raw if isinstance(raw, dict) else {}


def _strategy_from_events(events: Optional[List[Dict[str, Any]]]) -> Optional[str]:
    """The strategy name recorded in the trade's first event metadata that has one."""
    for e in events or []:
        name = _meta_dict(e.get("metadata")).get("strategy")
        if name:
            return str(name)
    return None


@app.get("/strategy", response_model=StrategyResponse, summary="Entry strategy used for new trades")
async def get_strategy():
    try:
        db = await _get_db()
        cfg = await db.get_trades_config()
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not read strategy: {e}")
    return StrategyResponse(strategy=cfg.get("entry_strategy") or "smart")


@app.put("/strategy", response_model=StrategyResponse, summary="Set the entry strategy for new trades (smart | classic)")
async def set_strategy(
    body: SetStrategyRequest,
    x_api_key: Optional[str] = Header(None, description="Shared secret; required only when STRATEGY_WRITE_KEY is set on the server."),
):
    """Applies to the NEXT trade of both nodes (real and virtual); open trades are not touched."""
    if STRATEGY_WRITE_KEY and x_api_key != STRATEGY_WRITE_KEY:
        raise HTTPException(status_code=401, detail="Missing or invalid X-API-Key")
    try:
        db = await _get_db()
        cfg = await db.update_trades_config(entry_strategy=body.strategy)
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not update strategy: {e}")
    print(f"💾 PUT /strategy: entry_strategy set to {cfg['entry_strategy']}", file=sys.stderr)
    return StrategyResponse(strategy=cfg["entry_strategy"])


@app.get("/active_trades", response_model=List[TradeStatus], summary="Currently open trades (Opened with no Closed/Cancelled yet)")
async def get_active_trades():
    """Derived from trade_events (Opened without a later Closed/Cancelled),
    per MultiVenueTOD.md — no in-memory process state to read anymore."""
    db = await _get_db()
    events = await db.get_active_trades()
    print(f"📊 /active_trades: {len(events)} open trade(s)", file=sys.stderr)

    result = []
    for ev in events:
        try:
            try:
                sl_ctx = await db.get_sl_context(ev["trade_id"])
                current_sl = _to_float(sl_ctx["current_sl"]) if sl_ctx else None
            except Exception:
                current_sl = None          # never hide an open trade because of this lookup
            result.append(TradeStatus(
                trade_id=ev["trade_id"],
                state="Opened",
                instrument=ev["instrument"],
                side=ev["side"],
                size=float(ev["size"]),
                entry_price=float(ev["ep"]) if ev["ep"] is not None else None,
                sl_price=float(ev["sl"]) if ev["sl"] is not None else None,
                tp_price=float(ev["tp"]) if ev["tp"] is not None else None,
                current_sl_price=current_sl,
                strategy=_meta_dict(ev.get("metadata")).get("strategy"),
            ))
        except Exception as e:
            print(f"⚠️ Error building TradeStatus for {ev.get('trade_id')}: {e}", file=sys.stderr)
    return result

@app.get("/edge_signals", response_model=List[EdgeSignalOut],
         summary="Signals stored by edge-scanner (edge_signals table)")
async def get_edge_signals(
    signal_type: Optional[str] = Query(None, description="Only this signal type, e.g. OS_CROSSOVER (OB_CROSSOVER | OB_CROSSUNDER | OS_CROSSOVER | OS_CROSSUNDER)"),
    tier: Optional[str] = Query(None, description="GOLDEN | SILVER | PLATINUM (comma separated for several)"),
    source: Optional[str] = Query("live", description="live = found by the running scanner | historical = back-filled | all = both"),
    hours: int = Query(24, ge=1, le=48, description="Look back this many hours from now, by bar time (max 48: the scanner purges older live rows)"),
    limit: int = Query(500, ge=1, le=2000, description="Max signals to return, newest first"),
):
    tiers = [t.strip().upper() for t in tier.split(",") if t.strip()] if tier else None
    if tiers:
        bad = [t for t in tiers if t not in ("GOLDEN", "SILVER", "PLATINUM")]
        if bad:
            raise HTTPException(status_code=422, detail=f"Unknown tier(s) {bad}; use GOLDEN, SILVER, PLATINUM")
    try:
        db = await _get_db()
        async with db.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, symbol, signal_type, timeframe, rsi AS mlmi, close_price::float8 AS close_price,
                       bar_time, source,
                       (payload->'zvolume'->>'strong_bullish_bars_ago')::int AS strong_bullish_bars_ago,
                       payload->>'tier' AS tier
                FROM edge_signals
                WHERE bar_time > now() - make_interval(hours => $1)
                  AND ($2::text IS NULL OR signal_type = $2)
                  AND ($3 = 'all' OR source = $3)
                  AND ($5::text[] IS NULL OR payload->>'tier' = ANY($5))
                ORDER BY bar_time DESC LIMIT $4
                """,
                hours, signal_type.strip().upper() if signal_type else None, source or "live", limit, tiers)
    except asyncpg.UndefinedTableError:
        return []                      # scanner hasn't created the table yet
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not read edge_signals: {e}")
    return [dict(r) for r in rows]


def _to_float(v: Any) -> Optional[float]:
    return float(v) if v is not None else None


def _build_event(e: Dict[str, Any]) -> TradeEventOut:
    return TradeEventOut(
        event_id=e["event_id"],
        previous_event_id=e["previous_event_id"],
        event_type=e["event_type"],
        size=float(e["size"]),
        ep=_to_float(e["ep"]),
        sl=_to_float(e["sl"]),
        tp=_to_float(e["tp"]),
        fill_price=_to_float(e["fill_price"]),
        close_reason=e["close_reason"],
        cancel_reason=e["cancel_reason"],
        metadata=e.get("metadata") or None,
        occurred_at=e["occurred_at"],
    )


def _build_metrics(t: Dict[str, Any]) -> Optional[TradeMetricsOut]:
    """A metrics failure must never hide the trade itself, so log and return null."""
    try:
        m = compute_trade_metrics(t, t.get("events", []), bnb_usdt_fallback=BNB_USDT_FALLBACK)
    except Exception as e:
        print(f"⚠️ Error computing metrics for {t.get('trade_id')}: {type(e).__name__}: {e}", file=sys.stderr)
        return None
    return TradeMetricsOut(**asdict(m)) if m is not None else None


def _current_sl_from_events(t: Dict[str, Any]) -> Optional[float]:
    """Last SLMoved.new_sl of the trade, else its initial stop-loss."""
    for e in reversed(t.get("events") or []):
        if e.get("event_type") == "SLMoved":
            new_sl = (e.get("metadata") or {}).get("new_sl")
            if new_sl is not None:
                return float(new_sl)
    return _to_float(t["sl"])


def _build_trade_history(t: Dict[str, Any], include_events: bool) -> TradeHistory:
    return TradeHistory(
        trade_id=t["trade_id"],
        target=t["target"],
        instrument=t["instrument"],
        side=t["side"],
        size=float(t["size"]),
        entry_price=_to_float(t["ep"]),
        sl_price=_to_float(t["sl"]),
        tp_price=_to_float(t["tp"]),
        current_sl_price=_current_sl_from_events(t),
        strategy=_strategy_from_events(t.get("events")),
        status=t["terminal_type"] or "Open",
        entry_fill_price=_to_float(t["entry_fill_price"]),
        exit_price=_to_float(t["exit_price"]),
        close_reason=t["close_reason"],
        cancel_reason=t["cancel_reason"],
        started_at=t["started_at"],
        filled_at=t["filled_at"],
        finished_at=t["finished_at"],
        events=[_build_event(e) for e in t.get("events", [])] if include_events else None,
        metrics=_build_metrics(t),
    )


@app.get(
    "/trades_history",
    response_model=List[TradeHistory],
    summary="Trade history with the full event chain of each trade, newest first",
)
async def get_trades_history(
    limit: int = Query(50, ge=1, le=500, description="Max trades to return"),
    offset: int = Query(0, ge=0, description="Skip this many trades (paging)"),
    target: Optional[Literal["virtual", "real"]] = Query(None, description="Only this execution target"),
    status: Optional[Literal["Open", "Closed", "Cancelled"]] = Query(None, description="Only trades in this state"),
    instrument: Optional[str] = Query(None, description="Only this instrument, exactly as stored"),
    include_events: bool = Query(True, description="Include each trade's event chain (set false for a light listing)"),
    filled_only: bool = Query(False, description="Only trades whose entry actually filled (drops cancelled/rejected "
                                                 "and not-yet-filled ones). Applied in the DB query, before limit/offset"),
):
    """Every trade (open, closed or cancelled) with its event-sourced chain:
    EntrySubmitted -> Opened -> Filled -> SLPlaced/TPPlaced -> SLHit/TPHit ->
    Closed (or Cancelled / OrderRejected / OrderDenied ...), in chronological
    order, each with its `metadata`."""
    db = await _get_db()
    trades = await db.get_trades_history(
        limit=limit, offset=offset, target=target, status=status,
        instrument=instrument, filled_only=filled_only,
        include_events=True,  # metrics are derived from the events; they are only echoed back when include_events is set
    )
    print(f"📊 /trades_history: {len(trades)} trade(s) returned", file=sys.stderr)

    result = []
    for t in trades:
        try:
            result.append(_build_trade_history(t, include_events))
        except Exception as e:
            print(f"⚠️ Error building TradeHistory for {t.get('trade_id')}: {e}", file=sys.stderr)
    return result


@app.get(
    "/trades_history/{trade_id}",
    response_model=TradeHistory,
    summary="One trade with its full event chain",
)
async def get_trade_history(trade_id: str = Path(..., description="Trade id as returned by /active_trades or /trades_history, e.g. 'BTCUSDT_20260115T093000_real'.")):
    db = await _get_db()
    trades = await db.get_trades_history(limit=1, trade_id=trade_id, include_events=True)
    if not trades:
        raise HTTPException(status_code=404, detail=f"No trade with trade_id {trade_id}")
    return _build_trade_history(trades[0], include_events=True)


# ---------------------------------------------------------------------------
# Portfolio statistics (year to date)
#
# Every number comes from the closed trades in trade_events: only trades whose
# terminal "Closed" event falls inside the calendar year (UTC) count, so the
# statistics start from scratch on 1 January. By DEFAULT both real AND virtual
# trades are combined into a single portfolio (target=all). Use ?target=virtual
# or ?target=real to restrict. Definitions: portfolio_metrics.py.
# ---------------------------------------------------------------------------

STATS_CACHE_SECONDS = float(os.getenv("STATS_CACHE_SECONDS", "5"))


@dataclass
class _StatsContext:
    stats: PortfolioStats
    start_equity_source: str
    excluded_trades: int


_stats_cache: Dict[Tuple[str, int, Optional[float]], Tuple[float, _StatsContext]] = {}


class MetricResponse(BaseModel):
    metric: str = Field(..., description="Metric name, e.g. 'pnl', 'wr', 'sharpe'.")
    value: Optional[Union[StrictInt, StrictFloat]] = Field(..., description="The metric value in `unit`; null when it cannot be computed (e.g. Sharpe with no variance).")
    unit: str = Field(..., description="Unit of value: USDT, %, trades, trades/month, ratio ...")
    target: str = Field(..., description='Which trades were evaluated: "virtual", "real" or "all" (real + virtual combined).')
    year: int = Field(..., description="Calendar year (UTC) the statistics cover; they restart on 1 January.")
    trades_count: int = Field(..., description="Closed trades of that year that the metric is built on.")
    start_equity: float = Field(..., description="Account equity (USDT) at the start of the year used for returns and drawdown.")
    start_equity_source: str = Field(..., description="Where start_equity came from: query_param | virtual_balance_usdt | mainnet_balance_minus_ytd_pnl | "
                                                     "virtual_balance_usdt+mainnet_balance_minus_real_ytd_pnl.")
    details: Dict[str, Any] = Field(default_factory=dict, description="Extra numbers specific to this metric (e.g. wins/losses, start_equity/end_equity).")


class StatsResponse(BaseModel):
    target: str = Field(..., description='Which trades were evaluated: "virtual", "real" or "all".')
    year: int = Field(..., description="Calendar year (UTC) covered.")
    start_equity_source: str = Field(..., description="Where the start equity came from (see MetricResponse.start_equity_source).")
    excluded_trades: int = Field(..., description="Closed trades left out because their PnL could not be determined (see /trades_history notes).")
    stats: Dict[str, Any] = Field(..., description=(
        "All statistics (PortfolioStats): trades_count, wins, losses (pnl <= 0), pnl (USDT before fees), fees_usdt, net_pnl (pnl - fees), "
        "start_equity, end_equity, win_rate_pct, monthly_trades_rate, equity_percent, max_dd_percent, max_dd_usdt, avg_gain_pct, avg_loss_pct "
        "(mean per-trade return on account equity, %), avg_win_usdt, avg_loss_usdt, er_usdt (expected USDT per trade), rr (avg win / |avg loss|), "
        "cagr_pct, calmar, sharpe, sortino, trade_mode (1 real / 0 paper), rdyn_pct (risk per trade, %), duration_days, first_close, last_close, "
        "current_loss_streak."))


def _current_year() -> int:
    return datetime.now(timezone.utc).year


async def _load_year_stats(
    target: str,                # "virtual" | "real" | "all"
    year: int,
    start_equity: Optional[float],
) -> _StatsContext:
    key = (target, year, start_equity)
    hit = _stats_cache.get(key)
    if hit is not None and time.monotonic() - hit[0] < STATS_CACHE_SECONDS:
        return hit[1]

    db = await _get_db()
    db_target = None if target == "all" else target     # None = no DB-side filter
    try:
        trades = await db.get_trades_history(
            limit=100_000, target=db_target, status="Closed", include_events=True,
            finished_from=datetime(year, 1, 1), finished_to=datetime(year + 1, 1, 1),  # naive UTC, like trade_events
        )
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not read trades: {e}")

    closed: List[ClosedTrade] = []
    excluded = 0
    for t in trades:
        try:
            m = compute_trade_metrics(t, t.get("events", []), bnb_usdt_fallback=BNB_USDT_FALLBACK)
        except Exception as e:
            print(f"⚠️ stats: metrics failed for {t.get('trade_id')}: {type(e).__name__}: {e}", file=sys.stderr)
            m = None
        if m is None or m.pnl is None or t.get("finished_at") is None:
            excluded += 1
            continue
        closed.append(ClosedTrade(
            finished_at=t["finished_at"],
            pnl=m.pnl,
            fees=m.fee_usdt,
            target=m.target,
        ))

    # Equity the year started with. Per-trade returns are measured against the account
    # equity before each trade (Day_Trading.gs: profit / previous balance).
    if start_equity is not None:
        equity0, source = start_equity, "query_param"
    elif target == "virtual":
        try:
            cfg = await db.get_trades_config()
        except Exception as e:
            raise HTTPException(status_code=503, detail=f"Could not read virtual balance: {e}")
        equity0, source = float(cfg["virtual_balance_usdt"]), "virtual_balance_usdt"
    elif target == "real":
        try:
            hb = await db.get_heartbeat(VENUE, "real")
        except Exception as e:
            raise HTTPException(status_code=503, detail=f"Could not read real balance: {e}")
        if hb is None or _heartbeat_stale(hb) or hb.get("balance_usdt") is None:
            raise HTTPException(
                status_code=503,
                detail="Real balance unavailable (no fresh heartbeat); pass ?start_equity=<USDT at the start of the year>",
            )
        equity0 = float(hb["balance_usdt"]) - sum(c.pnl - c.fees for c in closed)   # balance already has fees deducted
        source = "mainnet_balance_minus_ytd_pnl"
    else:  # target == "all"
        # Combined start_equity = virtual_start + real_start.
        #   virtual_start = trades_config.virtual_balance_usdt (same figure
        #                   virtual sizing uses; this is what the virtual
        #                   account "has" at the start of the year).
        #   real_start    = current real free USDT - real YTD PnL.
        # The real side needs a fresh heartbeat; if it isn't there, we refuse
        # rather than guess (an explicit ?start_equity= overrides this branch).
        try:
            cfg = await db.get_trades_config()
            hb = await db.get_heartbeat(VENUE, "real")
        except Exception as e:
            raise HTTPException(status_code=503, detail=f"Could not read balances for target=all: {e}")
        if hb is None or _heartbeat_stale(hb) or hb.get("balance_usdt") is None:
            raise HTTPException(
                status_code=503,
                detail="target=all needs a fresh real heartbeat and the virtual balance; "
                       "either wait for the real node or pass ?start_equity=<USDT at the start of the year>",
            )
        real_pnl = sum(c.pnl - c.fees for c in closed if c.target == "real")   # balance already has fees deducted
        virtual_start = float(cfg["virtual_balance_usdt"])
        real_start = float(hb["balance_usdt"]) - real_pnl
        equity0 = virtual_start + real_start
        source = "virtual_balance_usdt+mainnet_balance_minus_real_ytd_pnl"

    try:
        stats = compute_portfolio_stats(closed, equity0)
    except ValueError as e:
        raise HTTPException(status_code=503, detail=f"Cannot compute statistics: {e}")

    ctx = _StatsContext(stats=stats, start_equity_source=source, excluded_trades=excluded)
    _stats_cache[key] = (time.monotonic(), ctx)
    return ctx


_TARGET_Q = Query(
    "all",
    description="Which trades to evaluate: 'virtual', 'real', or 'all' (default). "
                "'all' combines real and virtual trades into a single portfolio.",
)
_YEAR_Q = Query(None, ge=2000, le=2100, description="Calendar year (UTC); default = the current year")
_EQUITY_Q = Query(
    None, gt=0, le=1e12,
    description="Override: account equity (USDT) at the start of the year. Default: virtual_balance_usdt "
                "(virtual), latest real balance minus the year's PnL (real), or "
                "virtual_balance_usdt + real_balance - real YTD PnL (all).",
)


def _metric_route(
    path: str,
    metric: str,
    unit: str,
    getter: Callable[[PortfolioStats], Any],
    summary: str,
    *,
    integer: bool = False,
    details: Optional[Callable[[PortfolioStats], Dict[str, Any]]] = None,
    aliases: Tuple[str, ...] = (),
) -> None:
    async def endpoint(
        target: Literal["virtual", "real", "all"] = _TARGET_Q,
        year: Optional[int] = _YEAR_Q,
        start_equity: Optional[float] = _EQUITY_Q,
    ) -> MetricResponse:
        y = year or _current_year()
        ctx = await _load_year_stats(target, y, start_equity)
        st: PortfolioStats = ctx.stats
        raw = getter(st)
        value = None if raw is None else (int(raw) if integer else float(raw))
        return MetricResponse(
            metric=metric, value=value, unit=unit, target=target, year=y,
            trades_count=st.trades_count, start_equity=st.start_equity,
            start_equity_source=ctx.start_equity_source,
            details=details(st) if details else {},
        )

    endpoint.__name__ = f"get_{metric}"
    endpoint.__doc__ = summary
    app.get(path, response_model=MetricResponse, summary=summary)(endpoint)
    for alias in aliases:   # correctly spelled twins, hidden from /help
        app.get(alias, response_model=MetricResponse, include_in_schema=False)(endpoint)


_metric_route("/pnl", "pnl", "USDT", lambda s: s.pnl,
              "Year-to-date PnL (USDT), BEFORE fees (fees are in details of /stats as fees_usdt / net_pnl) — aggregate over all closed trades",
              details=lambda s: {"start_equity": s.start_equity, "end_equity": s.end_equity})
_metric_route("/wr", "wr", "%", lambda s: s.win_rate_pct,
              "Year-to-date win rate (% of trades with PnL > 0, fees not considered)",
              details=lambda s: {"wins": s.wins, "losses": s.losses})
_metric_route("/total_trades_count", "total_trades_count", "trades", lambda s: s.trades_count,
              "Number of trades closed this year", integer=True)
_metric_route("/mounthly_trades_rate", "monthly_trades_rate", "trades/month", lambda s: s.monthly_trades_rate,
              "Trades per month: trades / days between first and last close * 30.44",
              details=lambda s: {"duration_days": s.duration_days},
              aliases=("/monthly_trades_rate",))
_metric_route("/equity_percent", "equity_percent", "%", lambda s: s.equity_percent,
              "Equity change since the start of the year (%)",
              details=lambda s: {"start_equity": s.start_equity, "end_equity": s.end_equity})
_metric_route("/max_dd_percent", "max_dd_percent", "%", lambda s: s.max_dd_percent,
              "Maximum drawdown of the equity curve this year (%)",
              details=lambda s: {"max_dd_usdt": s.max_dd_usdt})
_metric_route("/er", "er", "USDT per trade", lambda s: s.er_usdt,
              "Expected return per trade (USDT): WR * avg win USDT + (1 - WR) * avg loss USDT",
              details=lambda s: {
                  "avg_win_usdt": s.avg_win_usdt,
                  "avg_loss_usdt": s.avg_loss_usdt,
                  "avg_gain_pct": s.avg_gain_pct,
                  "avg_loss_pct": s.avg_loss_pct,
              })
_metric_route("/rr", "rr", "ratio", lambda s: s.rr,
              "Realised risk/reward: average winning trade (USDT) / average losing trade (USDT, absolute). "
              "Null while there is no losing trade",
              details=lambda s: {"avg_win_usdt": s.avg_win_usdt, "avg_loss_usdt": s.avg_loss_usdt,
                                 "wins": s.wins, "losses": s.losses},
              aliases=("/risk_reward",))
_metric_route("/cagr", "cagr", "%", lambda s: s.cagr_pct,
              "CAGR annualised from the first to the last close of the year (%)",
              details=lambda s: {"duration_days": s.duration_days})
_metric_route("/calmar", "calmar", "ratio", lambda s: s.calmar,
              "Calmar ratio: CAGR / max drawdown (null while there is no drawdown)")
_metric_route("/sharp", "sharpe", "ratio", lambda s: s.sharpe,
              "Sharpe ratio: mean / std across ALL trades' per-trade returns (not annualised)",
              aliases=("/sharpe",))
_metric_route("/sortino", "sortino", "ratio", lambda s: s.sortino,
              "Sortino ratio: mean per-trade return / downside deviation, over ALL trades "
              "(null while there is no losing trade)")
_metric_route("/consecutive_losses", "consecutive_losses", "trades", lambda s: s.current_loss_streak,
              "Current number of consecutive losing trades (most recent trades back until a win). "
              "A breakeven trade (pnl == 0) counts as a loss; a winning trade (pnl > 0) resets the streak. "
              "REAL -> PAPER mode switches at 15 in a row (MODE_MAX_LOSSES).",
              integer=True)
_metric_route("/trade_mode", "trade_mode", "1=real, 0=paper", lambda s: s.trade_mode,
              "Trading mode: 1 = real, 0 = paper (paper after 15% drawdown or 15 losses in a row, "
              "back to real at a new equity high)",
              integer=True,
              details=lambda s: {"mode": "REAL" if s.trade_mode == 1 else "PAPER"})
_metric_route("/rdyn", "rdyn", "% risk per trade", lambda s: s.rdyn_pct,
              "Dynamic risk per trade (%): sigmoid of the year's CAGR, between 0.1% and 1.0%",
              details=lambda s: {"risk_ratio": s.rdyn_pct / 100.0, "cagr_pct": s.cagr_pct})


@app.get("/stats", response_model=StatsResponse, summary="All year-to-date portfolio statistics in one call")
async def get_stats(
    target: Literal["virtual", "real", "all"] = _TARGET_Q,
    year: Optional[int] = _YEAR_Q,
    start_equity: Optional[float] = _EQUITY_Q,
):
    y = year or _current_year()
    ctx = await _load_year_stats(target, y, start_equity)
    return StatsResponse(
        target=target, year=y, start_equity_source=ctx.start_equity_source,
        excluded_trades=ctx.excluded_trades, stats=asdict(ctx.stats),
    )


# ---------------------------------------------------------------------------
# /tickers — the list of pairs edge-scanner watches.
# Backed by scanner_results_l1, the table travis-scanner used to write directly
# (one row per scan, newest row wins; see TradeEventsDB.get_scan_tickers).
# TravisScanner now POSTs here instead of writing to Postgres itself.
# ---------------------------------------------------------------------------
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,20}$")
_PAIR_TYPE_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
_COLOR_RE = re.compile(r"^[a-z]{1,16}$")
# Optional shared secret for POST /tickers. Unset -> POST is open (like the other
# write route, PUT /balance/virtual); set TICKERS_WRITE_KEY and send it as X-API-Key.
TICKERS_WRITE_KEY = os.getenv("TICKERS_WRITE_KEY") or None


class TickerIn(BaseModel):
    symbol: str = Field(..., description='Binance symbol, e.g. "BTCUSDT"')
    pair_type: str = Field("filtered", description='travis pair type, e.g. "filtered" or "newcomer"')
    color: Optional[str] = Field(None, description='travis watchlist colour ("green", "yellow", "red", "blue", "default"); kept so the scanner dashboard can show it')

    @field_validator("symbol")
    @classmethod
    def _symbol(cls, v: str) -> str:
        v = v.strip().upper()
        if not _SYMBOL_RE.match(v):
            raise ValueError(f"invalid symbol {v!r} (expected 2-20 chars A-Z0-9, e.g. BTCUSDT)")
        return v

    @field_validator("pair_type")
    @classmethod
    def _pair_type(cls, v: str) -> str:
        v = v.strip().lower()
        if not _PAIR_TYPE_RE.match(v):
            raise ValueError(f"invalid pair_type {v!r}")
        return v


    @field_validator("color")
    @classmethod
    def _color(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        v = v.strip().lower()
        if not _COLOR_RE.match(v):
            raise ValueError(f"invalid color {v!r}")
        return v


class SetTickersRequest(BaseModel):
    # Bare strings are accepted too: ["BTCUSDT", {"symbol": "ETHUSDT", "pair_type": "newcomer"}]
    tickers: List[Union[TickerIn, str]] = Field(..., min_length=1, max_length=2000,
        description="The COMPLETE desired watch list (1-2000 items): objects {symbol, pair_type, color} or bare symbol strings. "
                    "Replaces the previous list; duplicates are collapsed (first wins).")


class TickerOut(BaseModel):
    symbol: str = Field(..., description='Binance symbol, e.g. "BTCUSDT".')
    pair_type: str = Field(..., description='travis pair type, e.g. "filtered" or "newcomer".')
    color: Optional[str] = Field(None, description="travis watchlist colour, if any.")


class TickersResponse(BaseModel):
    scan_id: Optional[int] = Field(None, description="Id of the scan row these tickers come from (higher = newer); null when no scan is stored.")
    scanned_at: Optional[datetime] = Field(None, description="When that scan was stored (naive local time of the scanner host).")
    count: int = Field(..., description="Number of tickers returned.")
    tickers: List[TickerOut] = Field(..., description="The watch list.")


@app.get("/tickers", response_model=TickersResponse, summary="Tickers edge-scanner is scanning (latest scan)")
async def get_tickers(pair_type: Optional[str] = Query(None, description="Only tickers of this pair type, e.g. filtered or newcomer")):
    """Pairs of the most recent row of scanner_results_l1 (what edge-scanner watches).
    Empty list when no scan has been stored yet."""
    try:
        db = await _get_db()
        scan = await db.get_scan_tickers()
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not read tickers: {e}")
    if scan is None:
        return TickersResponse(count=0, tickers=[])
    tickers = scan["tickers"]
    if pair_type:
        tickers = [t for t in tickers if t["pair_type"] == pair_type.strip().lower()]
    return TickersResponse(
        scan_id=scan["scan_id"], scanned_at=scan["scanned_at"], count=len(tickers),
        tickers=[TickerOut(**t) for t in tickers],
    )


@app.post("/tickers", response_model=TickersResponse, summary="Set the tickers edge-scanner should scan (replaces the list)")
async def set_tickers(
    body: SetTickersRequest,
    x_api_key: Optional[str] = Header(None, description="Shared secret; required only when TICKERS_WRITE_KEY is set on the server."),
):
    """Stores `tickers` as a NEW scan row, which becomes the latest scan and so the
    complete watch list: pairs not in the request stop being watched (after
    edge-scanner's grace period). Duplicates are collapsed (first wins).
    Send the FULL desired set every time, not a delta."""
    if TICKERS_WRITE_KEY and x_api_key != TICKERS_WRITE_KEY:
        raise HTTPException(status_code=401, detail="Missing or invalid X-API-Key")

    unique: Dict[str, TickerIn] = {}
    try:
        for item in body.tickers:
            t = item if isinstance(item, TickerIn) else TickerIn(symbol=item)
            unique.setdefault(t.symbol, t)
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    rows = [{"symbol": t.symbol, "pair_type": t.pair_type, "color": t.color} for t in unique.values()]

    try:
        db = await _get_db()
        saved = await db.insert_scan_tickers(rows)
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not store tickers: {e}")
    print(f"💾 POST /tickers: scan #{saved['scan_id']} stored with {len(rows)} tickers", file=sys.stderr)
    return TickersResponse(
        scan_id=saved["scan_id"], scanned_at=saved["scanned_at"], count=len(rows),
        tickers=[TickerOut(**r) for r in rows],
    )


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
    """Query/path/header parameters and JSON body fields of one operation, read from the OpenAPI schema
    (which is where the Field/Query descriptions end up), so /help can't drift from /docs."""
    out: List[HelpParameter] = []
    for prm in operation.get("parameters", []):
        sch = prm.get("schema", {})
        out.append(HelpParameter(
            name=prm["name"], location=prm["in"], type=_schema_type(sch),
            required=bool(prm.get("required")), default=sch.get("default"),
            description=prm.get("description") or sch.get("description"),
        ))
    body = (operation.get("requestBody", {}).get("content", {}).get("application/json", {}).get("schema"))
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
    """Built from the app's OpenAPI schema at request time, so it can't drift out of date when
    endpoints or variables are added (routers mounted with include_router are covered too).
    Each endpoint lists every parameter (query / path / header) and JSON body field with its
    type, default and meaning."""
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
