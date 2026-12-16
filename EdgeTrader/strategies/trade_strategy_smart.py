"""SMART per‑trade strategy and state machine (LONG only).

Same lifecycle as trade_strategy_classic.py (SL/TP protection, manual SL updates, cancel/exit
requests, event sourcing), but the ENTRY is different:

  * no limit / market order is placed up front;
  * the trade waits (state AWAITING_SETUP) and judges every candle that closes;
  * for a long with entry zone [SL, EP] it enters with a MARKET order, right at the close,
    only when the closed candle is
        Case A: its whole body inside the zone, or
        Case B: closed inside the zone AND its lower wick (the one pointing at the SL)
                is >= EDGE_SMART_WICK_RATIO (default 30%) of the high-low range;
  * a candle that closes below the SL cancels the trade;
  * there is no timeout.

The size is calculated by the node from EP and SL, exactly as before.

This file is copied to `trade_strategy.py` at image build time (see the Dockerfiles), so the
nodes keep doing `from trade_strategy import TradeStrategy, TradeStrategyConfig`.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import time
from enum import Enum, auto
from typing import Optional, Dict, Any, Callable

from candle_utils import CANCEL as _CANDLE_CANCEL, ENTER as _CANDLE_ENTER, evaluate_long_zone_candle
from nautilus_trader.config import StrategyConfig
from nautilus_trader.model.data import Bar, BarType, QuoteTick, TradeTick
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.events import (
    OrderAccepted,
    OrderCancelRejected,
    OrderCanceled,
    OrderDenied,
    OrderFilled,
    OrderRejected,
    OrderSubmitted,
)
from nautilus_trader.model.identifiers import ClientOrderId, InstrumentId
from nautilus_trader.trading.strategy import Strategy

from r_multiple import new_r_level, r_multiple

# We'll import the DB lazily inside the strategy to avoid circular imports
# from trades_db_async import TradeEventsDB

# A market exit first cancels the resting SL/TP orders and waits for the venue to
# confirm. If a confirmation never arrives, exit anyway after this many seconds.
PROTECTION_CANCEL_TIMEOUT_S = 15.0

# Reasons written to trade_events (cancel_reason / close_reason).
REASON_TARGET_BEFORE_FILL = "target_before_fill"   # target reached while the entry was still pending
REASON_SL_UPDATE_FAILED = "sl_update_failed_exit"  # the replacement SL of a manual SL update was refused -> exit at market
REASON_CANDLE_BELOW_SL = "candle_closed_below_sl"  # smart: a candle closed below the stop-loss while waiting
REASON_SMART_LONG_ONLY = "smart_long_only"         # smart: the strategy does not trade shorts (yet)
REASON_SMART_BAD_LEVELS = "smart_invalid_levels"   # smart: needs ep and sl with sl < ep
REASON_PROTECTION_FAILED = "protection_failed_exit"  # SL/TP rejected after the entry filled -> exit at market


def _env_bool(name: str, default: bool) -> bool:
    return os.getenv(name, "1" if default else "0").strip().lower() not in ("0", "false", "no", "off")


# Defaults for the cancel-on-target feature (override per process via env, or per trade via TradeStrategyConfig).
DEFAULT_CANCEL_ON_TARGET = _env_bool("EDGE_CANCEL_ON_TARGET", True)
# Manual SL update: the newest price seen must be at most this old (seconds), otherwise the update is refused.
SL_UPDATE_MAX_PRICE_AGE_S = float(os.getenv("EDGE_SL_UPDATE_MAX_PRICE_AGE_SECONDS", "120"))

# "Trade reached 2R / 3R / ..." Telegram alert (see r_multiple.py). 1R = |fill - initial SL|.
R_ALERTS = _env_bool("EDGE_R_ALERTS", True)                                              # master switch
R_ALERT_FIRST_LEVEL = int(os.getenv("EDGE_R_ALERT_FIRST", "2"))                          # first R level that alerts

STRATEGY_NAME = "smart"

# Smart entry (see "Smart entry" below).
SMART_WICK_RATIO = float(os.getenv("EDGE_SMART_WICK_RATIO", "0.30"))        # Case B: min lower wick / (high-low)
SMART_BAR_LAG_S = float(os.getenv("EDGE_SMART_BAR_LAG_SECONDS", "60"))      # a candle may have opened up to this long before the
                                                                            # trade started (SQS/start-up delay) and still be judged


# ----------------------------------------------------------------------
# State Machine
# ----------------------------------------------------------------------

class TradeState(Enum):
    """States of a single trade lifecycle.

    No IDLE state: an OrderManagementSM starts life already VALIDATING.
    CLOSING and CANCELING double as terminal states (there is no separate
    CLOSED/CANCELLED state) — once a trade reaches CLOSING or CANCELING it
    does not transition further.
    """
    VALIDATING = auto()
    AWAITING_SETUP = auto()     # smart only: no order yet, waiting for a qualifying candle close
    PLACING_ENTRY = auto()
    AWAITING_FILL = auto()
    PROTECTING = auto()
    IN_POSITION = auto()
    CLOSING = auto()
    CANCELING = auto()


class OrderManagementSM:
    """
    Pure state machine for one trade.
    No external dependencies – tested in isolation.
    """

    #: States that do not transition any further once entered.
    TERMINAL_STATES = (TradeState.CLOSING, TradeState.CANCELING)

    def __init__(self):
        self.state = TradeState.VALIDATING
        self.trade_id: Optional[str] = None
        self.entry_order_id: Optional[str] = None
        self.close_order_id: Optional[str] = None
        self.extra_data: Dict[str, Any] = {}

    # ---------- Transitions ----------

    def validate_passed(self, trade_id: str, entry_order_id: str) -> None:
        """Validation succeeded → ready to submit the entry order."""
        if self.state != TradeState.VALIDATING:
            raise ValueError(f"validate_passed only from VALIDATING, not {self.state}")
        self.trade_id = trade_id
        self.entry_order_id = entry_order_id
        self.state = TradeState.PLACING_ENTRY

    def validate_failed(self, reason: str = "") -> None:
        """Validation failed (e.g. bad size/price, risk limits) → cancel."""
        if self.state != TradeState.VALIDATING:
            raise ValueError(f"validate_failed only from VALIDATING, not {self.state}")
        self.state = TradeState.CANCELING
        self.extra_data["cancel_reason"] = reason or "validation_failed"

    def await_setup(self) -> None:
        """Smart: validation passed, no order is sent yet; wait for a qualifying candle."""
        if self.state != TradeState.PLACING_ENTRY:
            raise ValueError(f"await_setup only from PLACING_ENTRY, not {self.state}")
        self.state = TradeState.AWAITING_SETUP

    def setup_confirmed(self) -> None:
        """Smart: a candle qualified → the market entry is about to be sent."""
        if self.state != TradeState.AWAITING_SETUP:
            raise ValueError(f"setup_confirmed only from AWAITING_SETUP, not {self.state}")
        self.state = TradeState.PLACING_ENTRY

    def setup_cancelled(self, reason: str = "") -> None:
        """Smart: cancelled while waiting (candle closed below SL, user/scanner cancel, ...).
        Nothing was sent to the venue."""
        if self.state != TradeState.AWAITING_SETUP:
            raise ValueError(f"setup_cancelled only from AWAITING_SETUP, not {self.state}")
        self.state = TradeState.CANCELING
        self.extra_data["cancel_reason"] = reason or "entry_cancelled"

    def entry_accepted(self) -> None:
        """Entry order accepted by exchange → waiting for fill."""
        if self.state != TradeState.PLACING_ENTRY:
            raise ValueError(f"entry_accepted only from PLACING_ENTRY, not {self.state}")
        self.state = TradeState.AWAITING_FILL

    def entry_filled(self) -> None:
        """Entry order filled → position open → place protection orders."""
        if self.state != TradeState.AWAITING_FILL:
            raise ValueError(f"entry_filled only from AWAITING_FILL, not {self.state}")
        self.state = TradeState.PROTECTING

    def entry_rejected(self, reason: str = "") -> None:
        """Entry order rejected → trade cancelled."""
        if self.state not in (TradeState.PLACING_ENTRY, TradeState.AWAITING_FILL):
            raise ValueError(f"entry_rejected only from PLACING_ENTRY/AWAITING_FILL, not {self.state}")
        self.state = TradeState.CANCELING
        self.extra_data["cancel_reason"] = reason or "entry_rejected"

    def entry_cancelled(self, reason: Optional[str] = None) -> None:
        """Entry order cancelled (user request, scanner signal, ...) → cancelled.
        `reason` is what ends up in trade_events.cancel_reason; the legacy
        "entry_cancelled" is kept when the caller gives none."""
        if self.state != TradeState.AWAITING_FILL:
            raise ValueError(f"entry_cancelled only from AWAITING_FILL, not {self.state}")
        self.state = TradeState.CANCELING
        self.extra_data["cancel_reason"] = reason or "entry_cancelled"

    def protection_placed(self) -> None:
        """Stop‑loss and take‑profit orders placed → position active."""
        if self.state != TradeState.PROTECTING:
            raise ValueError(f"protection_placed only from PROTECTING, not {self.state}")
        self.state = TradeState.IN_POSITION

    def protection_failed(self) -> None:
        """An SL/TP order was rejected/denied after the entry filled. The position exists but is
        not (fully) protected: treat it as open so it can be exited at market."""
        if self.state != TradeState.PROTECTING:
            raise ValueError(f"protection_failed only from PROTECTING, not {self.state}")
        self.state = TradeState.IN_POSITION
        self.extra_data["protection_failed"] = True

    def protection_filled(self) -> None:
        """Protection order (SL/TP) filled → position closed."""
        if self.state != TradeState.IN_POSITION:
            raise ValueError(f"protection_filled only from IN_POSITION, not {self.state}")
        self.state = TradeState.CLOSING
        self.extra_data["close_reason"] = "protection_filled"

    def close_order_submitted(self, close_order_id: str, reason: str = "user_close") -> None:
        """Requested close (user, scanner signal, ...): submit market/limit order.
        `reason` is what ends up in trade_events.close_reason."""
        if self.state != TradeState.IN_POSITION:
            raise ValueError(f"close_order_submitted only from IN_POSITION, not {self.state}")
        self.close_order_id = close_order_id
        self.state = TradeState.CLOSING
        self.extra_data["close_reason"] = reason or "user_close"

    def close_filled(self) -> None:
        """Close order filled → trade fully closed (stays in CLOSING, terminal)."""
        if self.state != TradeState.CLOSING:
            raise ValueError(f"close_filled only from CLOSING, not {self.state}")
        self.extra_data["close_filled"] = True

    def close_rejected(self) -> None:
        """Close order rejected → trade still considered closed for now."""
        if self.state != TradeState.CLOSING:
            raise ValueError(f"close_rejected only from CLOSING, not {self.state}")
        self.extra_data["close_rejected"] = True

    def force_cancel(self, reason: str = "forced") -> None:
        """Emergency cancel from any non‑terminal state."""
        if self.state in self.TERMINAL_STATES:
            return
        self.state = TradeState.CANCELING
        self.extra_data["cancel_reason"] = reason

    # ---------- Query helpers ----------
    def is_active(self) -> bool:
        return self.state not in self.TERMINAL_STATES

    def is_open(self) -> bool:
        return self.state == TradeState.IN_POSITION

    def is_terminal(self) -> bool:
        return self.state in self.TERMINAL_STATES

    def needs_validation(self) -> bool:
        return self.state == TradeState.VALIDATING

    def needs_protection(self) -> bool:
        return self.state == TradeState.PROTECTING

    def needs_entry_fill(self) -> bool:
        return self.state == TradeState.AWAITING_FILL

    def is_waiting_setup(self) -> bool:
        return self.state == TradeState.AWAITING_SETUP

    def __repr__(self) -> str:
        return f"<OrderManagementSM state={self.state} trade={self.trade_id}>"


# ----------------------------------------------------------------------
# Strategy Config
# ----------------------------------------------------------------------

class TradeStrategyConfig(StrategyConfig, frozen=True, kw_only=True):
    instrument_id: InstrumentId
    bar_type: BarType
    trade_id: str
    side: str
    size: float = 0.001
    entry_price: Optional[float] = None
    sl_price: Optional[float] = None
    tp_price: Optional[float] = None
    strategy_id: Optional[str] = None
    # Which execution path this trade actually runs on — 'virtual' (sandbox
    # exec node) or 'real' (live Binance exec node). Required (no default)
    # so a trade can never be silently logged as the wrong one; this is what
    # gets written to trade_events.target for the audit trail, and it's also
    # how EDGETrader decides which of the two TradingNode instances to
    # attach this strategy to.
    target: str
    # Feature 1: cancel a still-unfilled entry once price has already reached tp_price.
    cancel_on_target_before_fill: bool = DEFAULT_CANCEL_ON_TARGET

# ----------------------------------------------------------------------
# Per‑Trade Strategy
# ----------------------------------------------------------------------

class TradeStrategy(Strategy):
    """
    One strategy instance per open trade.
    Owns an OrderManagementSM and reacts to order events.
    """

    def __init__(
        self,
        config: TradeStrategyConfig,
        close_callback: Optional[Callable[[str], None]] = None
    ):
        super().__init__(config)
        self.sm = OrderManagementSM()
        self._db = None  # will be lazily initialised
        self._close_callback = close_callback

        # Deterministic client_order_ids, one per purpose, all derived from
        # trade_id. Deterministic (not random) so that if the strategy
        # process crashes and restarts, it recomputes the same ids and
        # Binance's own dedup prevents double submission. The suffix
        # disambiguates entry vs. protection vs. close, since a single trade
        # now involves multiple orders over its lifetime, not just one.
        self._entry_client_order_id = f"edge-{config.trade_id}-entry"
        self._sl_client_order_id = f"edge-{config.trade_id}-sl"
        self._tp_client_order_id = f"edge-{config.trade_id}-tp"
        self._close_client_order_id = f"edge-{config.trade_id}-close"
        # Replacement stop-losses placed by manual SL updates (edge-<trade_id>-sl1, -sl2, ...).
        # The original SL cannot be amended on Binance spot, so it is cancelled and re-placed.
        self._sl_coids: set[str] = {self._sl_client_order_id}   # every SL order id this trade has used
        self._live_sl_coid = self._sl_client_order_id           # the SL that is (or will be) resting
        self._sl_seq = 0

        # Tracks SL/TP client_order_ids submitted-but-not-yet-accepted, so we
        # know when to fire protection_placed() (i.e. once ALL protection
        # orders the venue has confirmed, not just the first one).
        self._pending_protection_ids: set[str] = set()

        # Event-sourcing writes are fire-and-forget tasks. The lock (asyncio
        # locks are FIFO) makes them hit Postgres in the exact order they were
        # emitted, so previous_event_id links and occurred_at ordering are
        # correct. The set keeps task references alive until they finish.
        self._db_lock = asyncio.Lock()
        self._db_tasks: set[asyncio.Task] = set()

        # Externally requested cancel / exit (edge-api, scanner signal, ...).
        # Remembered until the trade can act on it, because a request can arrive
        # in any state (e.g. while the entry is still being accepted, or between
        # the entry fill and the SL/TP being live).
        self._exit_request: Optional[tuple[Optional[str], Optional[Dict[str, Any]]]] = None  # (reason, details)
        self._entry_cancel_sent = False
        self._close_reason: Optional[str] = None      # set once a market exit has been decided
        self._close_submitted = False
        self._awaiting_protection_cancel: set[str] = set()

        # Feature 1 state
        self._started_ns: int = 0
        self._target_cancel_fired = False

        # Smart entry state
        self._entry_submitted = False
        self._entry_check_meta: Dict[str, Any] = {}   # the qualifying candle, attached to EntrySubmitted
        self._opened_emitted = False                  # 'Opened' is written once (when the wait starts)

        # Set when an SL/TP order is rejected/denied while the position is being protected
        self._protection_failure: Optional[str] = None

        self._entry_fill_px: Optional[float] = None

        # Manual stop-loss update state
        self._current_sl: Optional[float] = config.sl_price      # the SL actually resting (config.sl_price stays the initial one)
        self._sl_move_in_flight = False          # old SL cancel sent / new SL not yet accepted
        self._sl_move_old_coid: Optional[str] = None
        self._sl_move_new_coid: Optional[str] = None
        self._sl_move_target: Optional[float] = None
        self._sl_move_request_id: Optional[int] = None
        self._last_px: Optional[float] = None    # latest price an exit would trade at (see _exit_price)
        self._last_px_ns: int = 0

        # R-multiple alert state: highest R level already announced (1 = nothing yet)
        self._last_r_notified: int = 1

    async def _get_db(self):
        """Lazy load the DB instance (avoids early import issues)."""
        if self._db is None:
            # Import here to avoid circular dependency
            from trades_db_async import TradeEventsDB
            self._db = await TradeEventsDB.get_instance()
        return self._db

    # ---------- DB helpers (event sourcing) ----------
    #
    # Every meaningful step of a trade is appended to trade_events as its own
    # immutable row. Event types written by this strategy (all <= 20 chars):
    #
    #   EntrySubmitted    entry order handed to the venue gateway
    #   Opened            venue accepted the entry order (trade is live)
    #   Filled            entry order filled
    #   SLPlaced          stop-loss order accepted by the venue
    #   TPPlaced          take-profit order accepted by the venue
    #   SLHit / TPHit     a protection order filled (position exited)
    #   SiblingCancelSent cancel sent for the other protection order (manual OCO)
    #   CancelRequested   cancel asked for (edge-api / cancel_requests table / target reached)
    #   SLMoveRequested   manual SL update accepted (old_sl, new_sl, request_id)
    #   SLMoveCancelSent  manual SL update: old SL cancel sent (new SL follows)
    #   SLMoved           manual SL update: the new SL is live
    #   CloseRequested    market exit order submitted (manual or signal-driven)
    #   CloseFilled       market exit order filled (carries qty / commission)
    #   ProtectionCancelSent  cancel sent for a resting SL/TP before a market exit
    #   OrderRejected     venue rejected an order (any role)
    #   OrderDenied       Nautilus risk engine denied an order (any role)
    #   CandleChecked     smart: one closed candle judged while waiting (OHLC, wick %, case, decision)
    #   Closed/Cancelled  terminal event, carries close_reason / cancel_reason
    #
    # Per-event details (order role, client/venue order ids, qty, commission,
    # exchange timestamp...) go in the `metadata` JSONB column.

    def _order_role(self, coid: str) -> str:
        if coid == self._entry_client_order_id:
            return "entry"
        if coid in self._sl_coids:
            return "sl"
        if coid == self._tp_client_order_id:
            return "tp"
        if coid == self._close_client_order_id:
            return "close"
        return "unknown"

    def _order_meta(self, event, role: str) -> Dict[str, Any]:
        meta: Dict[str, Any] = {
            "order_role": role,
            "client_order_id": str(event.client_order_id),
        }
        venue_oid = getattr(event, "venue_order_id", None)
        if venue_oid is not None:
            meta["venue_order_id"] = str(venue_oid)
        ts_event = getattr(event, "ts_event", None)
        if ts_event:
            meta["exchange_ts_ns"] = int(ts_event)
        return meta

    def _fill_meta(self, event: OrderFilled, role: str) -> Dict[str, Any]:
        meta = self._order_meta(event, role)
        meta["last_qty"] = float(event.last_qty)
        meta["last_px"] = float(event.last_px)
        meta["exchange_trade_id"] = str(event.trade_id)
        liq = getattr(event, "liquidity_side", None)
        if liq is not None:
            meta["liquidity_side"] = getattr(liq, "name", str(liq))
        commission = getattr(event, "commission", None)
        if commission is not None:
            meta["commission"] = str(commission)
        return meta

    def _emit(
        self,
        event_type: str,
        *,
        fill_price: Optional[float] = None,
        close_reason: Optional[str] = None,
        cancel_reason: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Queue one event for this trade (non-blocking, order-preserving)."""
        task = asyncio.create_task(
            self._append_event(event_type, fill_price, close_reason, cancel_reason, metadata or {})
        )
        self._db_tasks.add(task)
        task.add_done_callback(self._db_tasks.discard)

    async def _append_event(
        self,
        event_type: str,
        fill_price: Optional[float],
        close_reason: Optional[str],
        cancel_reason: Optional[str],
        metadata: Dict[str, Any],
    ) -> None:
        db_for_notify = None
        async with self._db_lock:
            try:
                db = await self._get_db()
                db_for_notify = db
                await db.insert_trade_event(
                    trade_id=self.config.trade_id,
                    event_type=event_type,
                    instrument=str(self.config.instrument_id),
                    side=self.config.side,
                    size=self.config.size,
                    occurred_at=None,  # DB now(); exchange time is kept in metadata
                    ep=self.config.entry_price,
                    sl=self.config.sl_price,
                    tp=self.config.tp_price,
                    fill_price=fill_price,
                    close_reason=close_reason,
                    cancel_reason=cancel_reason,
                    metadata={"strategy": STRATEGY_NAME, **metadata},
                    target=self.config.target,
                )
                self.log.info(
                    f"📝 Logged {event_type} event for {self.config.trade_id} (target={self.config.target})"
                )
            except Exception as e:
                self.log.error(f"❌ Failed to log {event_type} event for {self.config.trade_id}: {e}")


        # Telegram / Google Sheets: outside the DB lock and fully isolated, so a
        # slow or failing notification can never delay or break event logging.
        # Sent even if the DB write failed (that is when you most want to know).
        try:
            from trade_notifier import get_notifier
            get_notifier().submit(db_for_notify, {
                "trade_id": self.config.trade_id,
                "event_type": event_type,
                "instrument": str(self.config.instrument_id),
                "side": self.config.side,
                "size": self.config.size,
                "ep": self.config.entry_price,
                "sl": self.config.sl_price,
                "tp": self.config.tp_price,
                "fill_price": fill_price,
                "close_reason": close_reason,
                "cancel_reason": cancel_reason,
                "metadata": metadata,
                "target": self.config.target,
            })
        except Exception as e:
            self.log.error(f"❌ Failed to queue notification for {event_type}: {e}")

    def _log_terminal_event(self) -> None:
        """Emit the final 'Closed' or 'Cancelled' event from the SM's state."""
        if self.sm.state == TradeState.CLOSING:
            self._emit(
                "Closed",
                fill_price=self.sm.extra_data.get("fill_price"),
                close_reason=self.sm.extra_data.get("close_reason", "protection_filled"),
            )
        elif self.sm.state == TradeState.CANCELING:
            self._emit(
                "Cancelled",
                fill_price=self.sm.extra_data.get("fill_price"),  # may be None
                cancel_reason=self.sm.extra_data.get("cancel_reason", "forced"),
            )
        else:
            self.log.warning(f"Attempted to append closing event while in {self.sm.state}")

    # -------- Modified _finalize_and_stop --------
    def _finalize_and_stop(self) -> None:
        """Terminal state reached: log event, then either hand off to the
        listener (which deregisters us — and, per node.trader.remove_strategy,
        already stops us as part of that) or stop directly if there's no
        listener. Calling both would double-stop an already-STOPPED strategy
        and raise InvalidStateTrigger('STOPPED -> STOP')."""
        if self._sl_move_in_flight:
            self._finish_sl_move("failed", "the trade ended before the stop-loss move completed")
        # Fire‑and‑forget the DB insert (we don't wait for it)
        self._log_terminal_event()

        self.log.info(
            f"Trade {self.config.trade_id} reached terminal state {self.sm.state}; stopping"
        )

        if self._close_callback is not None:
            # The callback (EDGETrader's on_strategy_closed) deregisters this
            # strategy via node.trader.remove_strategy(), which already stops
            # it internally — don't stop it again here.
            self._close_callback(self.config.trade_id)
        else:
            # No listener wired up (e.g. standalone/unit-test usage) — we're
            # responsible for stopping ourselves.
            self.stop()

    # ---------- Lifecycle ----------
    def on_start(self) -> None:
        """Start the strategy: open the trade and submit the entry order."""
        self.log.info(
            f"🚀 TradeStrategy[{STRATEGY_NAME}] started for {self.config.trade_id} "
            f"(instrument={self.config.instrument_id})"
        )

        # TODO: Real validation logic (size/price sanity, risk limits, etc.)
        # goes here. For now we assume it always passes.
        self.sm.validate_passed(self.config.trade_id, self._entry_client_order_id)
        # On failure this would instead be:
        #     self.sm.validate_failed(reason="...")
        #     self.stop()
        #     return

        # Smart strategy: long only, and it needs a zone [SL, EP].
        if not self._is_long():
            self.log.warning(f"{self.config.trade_id}: smart strategy trades longs only; cancelling")
            self.sm.force_cancel(reason=REASON_SMART_LONG_ONLY)
            self._finalize_and_stop()
            return
        if self.config.entry_price is None or self.config.sl_price is None or not self.config.sl_price < self.config.entry_price:
            self.log.warning(
                f"{self.config.trade_id}: smart strategy needs ep and sl with sl < ep "
                f"(ep={self.config.entry_price}, sl={self.config.sl_price}); cancelling"
            )
            self.sm.force_cancel(reason=REASON_SMART_BAD_LEVELS)
            self._finalize_and_stop()
            return

        # Subscribe to bars: the closed candles drive the entry decision
        self.subscribe_bars(self.config.bar_type)

        self._started_ns = self.clock.timestamp_ns()

        # The sandbox exchange only receives topics matching data.*.BINANCE.*
        # (quotes/trades/book). Bar topics don't match, so bars alone can never fill orders.
        if self.config.target == "virtual":
            self.subscribe_trade_ticks(self.config.instrument_id)
            self.subscribe_quote_ticks(self.config.instrument_id)
        elif self._needs_ticks():
            # Real node: ticks are needed to spot (a) "target reached before fill" quickly (bars alone could be
            # up to one bar late), (b) the R-multiple alert and (c) the live price for manual SL updates.
            # Kept after the fill while the position is open (see _unwatch_ticks).
            self.subscribe_trade_ticks(self.config.instrument_id)

        instrument = self.cache.instrument(self.config.instrument_id)
        if instrument is None:
            # Can't size/price an order without instrument metadata (precision,
            # increments, etc). Treat like a failed validation.
            self.log.error(
                f"No instrument found in cache for {self.config.instrument_id}; "
                f"cannot submit entry order for {self.config.trade_id}"
            )
            self.sm.force_cancel(reason="instrument_not_found")
            # Use the normal terminal-state path (not a bare self.stop()) so this
            # failure gets: (1) a Cancelled event logged to trade_events for the
            # audit trail, and (2) the strategy properly deregistered from the
            # trader via the close_callback. Skipping this previously left a dead
            # strategy permanently registered with the trader, which then caused
            # InvalidStateTrigger errors the next time the trader tried to restart.
            self._finalize_and_stop()
            return

        # No order yet: wait for a candle that qualifies (see "Smart entry").
        self._start_setup_wait()

    # ---------- Smart entry: wait for a qualifying candle ----------
    #
    # Nothing is sent when the trade starts. The trade sits in AWAITING_SETUP and judges every
    # candle that closes (long only, zone = [SL, EP]; see candle_utils.evaluate_long_zone_candle):
    #   * close < SL                          -> cancel the trade (candle_closed_below_sl)
    #   * Case A  whole body inside the zone  -> market BUY right at the close
    #   * Case B  close inside the zone and the lower wick (towards the SL) is
    #             >= EDGE_SMART_WICK_RATIO of the high-low range -> market BUY right at the close
    #   * anything else (e.g. closed above EP) -> keep waiting
    # No timeout: the wait ends by an entry, a close below the SL, the target being reached first
    # (Feature 1), or an edge-api / scanner cancel (cancel_requests -> request_cancel()).
    # Every judged candle is logged as a CandleChecked event.
    #
    # Size comes from the node (EP/SL based). The fill price is the close-ish market price, which
    # is inside [SL, EP], so the real risk per unit is <= the planned EP-SL.

    def _start_setup_wait(self) -> None:
        self.sm.await_setup()          # PLACING_ENTRY -> AWAITING_SETUP
        # 'Opened' makes the trade discoverable (edge-api cancel, scanner exit, /active_trades) --
        # those queries only look for trades that have an Opened event.
        self._opened_emitted = True
        self._emit(
            "Opened",
            metadata={
                "strategy": STRATEGY_NAME,
                "phase": "awaiting_setup",
                "zone_low": self.config.sl_price,
                "zone_high": self.config.entry_price,
                "min_wick_ratio": SMART_WICK_RATIO,
                "bar_type": str(self.config.bar_type),
            },
        )
        self.log.info(
            f"⏳ {self.config.trade_id}: waiting for a candle closing in "
            f"[{self.config.sl_price}, {self.config.entry_price}] (bar={self.config.bar_type})"
        )

    def _evaluate_setup_bar(self, bar: Bar, bar_open_ns: int) -> None:
        """A candle closed while waiting: log it and enter / cancel / keep waiting."""
        if bar_open_ns < self._started_ns - int(SMART_BAR_LAG_S * 1_000_000_000):
            self.log.debug(f"{self.config.trade_id}: candle opened before the trade started; not judged")
            return

        verdict = evaluate_long_zone_candle(
            float(bar.open), float(bar.high), float(bar.low), float(bar.close),
            ep=self.config.entry_price, sl=self.config.sl_price, min_wick_ratio=SMART_WICK_RATIO,
        )
        meta: Dict[str, Any] = {
            **verdict.as_metadata(),
            "ep": self.config.entry_price,
            "sl": self.config.sl_price,
            "min_wick_ratio": SMART_WICK_RATIO,
            "bar_ts_event_ns": int(bar.ts_event),
        }
        self._emit("CandleChecked", metadata=meta)
        self.log.info(
            f"🕯️ {self.config.trade_id}: candle o={meta['open']} h={meta['high']} l={meta['low']} c={meta['close']} "
            f"lower_wick={meta['lower_wick_pct']}% -> {verdict.decision} ({verdict.reason})"
        )

        if verdict.decision == _CANDLE_CANCEL:
            self.sm.setup_cancelled(reason=REASON_CANDLE_BELOW_SL)
            self._finalize_and_stop()
        elif verdict.decision == _CANDLE_ENTER:
            self.sm.setup_confirmed()        # AWAITING_SETUP -> PLACING_ENTRY
            self._submit_entry(meta)

    def _submit_entry(self, candle_meta: Dict[str, Any]) -> None:
        """Send the market BUY at the close of the qualifying candle."""
        if self._entry_submitted:
            return
        instrument = self.cache.instrument(self.config.instrument_id)
        if instrument is None:
            self.log.error(f"No instrument found in cache for {self.config.instrument_id}; cannot enter")
            self.sm.force_cancel(reason="instrument_not_found")
            self._finalize_and_stop()
            return
        self._entry_submitted = True
        self._entry_check_meta = candle_meta

        entry_order = self.order_factory.market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=instrument.make_qty(self.config.size),
            client_order_id=ClientOrderId(self._entry_client_order_id),
        )
        self.submit_order(entry_order)
        self.log.info(
            f"📈 Market entry submitted for {self.config.trade_id} "
            f"client_order_id={self._entry_client_order_id}"
        )

    # ---------- Order event handlers ----------
    #
    # NOTE: on_order_submitted() and on_order_accepted() are DIFFERENT events
    # in Nautilus — submitted fires when we hand the order to the venue
    # gateway, accepted fires when the venue confirms it's live. Our SM's
    # entry_accepted() transition belongs on acceptance, not submission.

    def on_order_submitted(self, event: OrderSubmitted) -> None:
        """Order handed off to the venue gateway. Confirmation comes later
        via on_order_accepted(); this is just a log/telemetry hook."""
        self.log.debug(f"Order submitted: {event.client_order_id}")
        if self._is_entry_order(event):
            meta = self._order_meta(event, "entry")
            if self._entry_check_meta:
                meta["entry_check"] = self._entry_check_meta   # bid/ask seen right before the entry was sent
            self._emit("EntrySubmitted", metadata=meta)

    def on_order_accepted(self, event: OrderAccepted) -> None:
        """Venue confirmed the order is live."""
        coid = str(event.client_order_id)

        if self._is_entry_order(event) and self.sm.state == TradeState.PLACING_ENTRY:
            self.sm.entry_accepted()
            self.log.info(f"✅ Entry order accepted, awaiting fill (trade={self.config.trade_id})")
            # Smart: 'Opened' was already written when the wait started; a second one would
            # list the trade twice in /active_trades.
            if not self._opened_emitted:
                self._opened_emitted = True
                self._emit("Opened", metadata=self._order_meta(event, "entry"))
            self._apply_exit_request()      # a cancel may have arrived while the entry was being accepted

        elif coid == self._sl_move_new_coid and self._sl_move_in_flight:
            old_sl, new_sl, request_id = self._current_sl, self._sl_move_target, self._sl_move_request_id
            self._live_sl_coid = coid
            self._current_sl = new_sl
            self._emit(
                "SLMoved",
                metadata={**self._order_meta(event, "sl"), "old_sl": old_sl, "new_sl": new_sl, "request_id": request_id},
            )
            self.log.info(f"🔧 SL moved {old_sl} -> {new_sl} for {self.config.trade_id}")
            self._finish_sl_move("applied", f"stop-loss moved {old_sl} -> {new_sl}", applied_sl=new_sl)
            self._resume_pending_exit()

        elif coid in self._pending_protection_ids:
            self._pending_protection_ids.discard(coid)
            role = self._order_role(coid)
            self._emit(
                "SLPlaced" if role == "sl" else "TPPlaced",
                metadata=self._order_meta(event, role),
            )
            if not self._pending_protection_ids and self.sm.needs_protection():
                if self._protection_failure is not None:
                    self._exit_after_protection_failure()   # the other protection order was rejected
                else:
                    self.sm.protection_placed()
                    self.log.info(f"🛡️ Protection orders live for {self.config.trade_id}")
                    self._apply_exit_request()  # an exit may have arrived while SL/TP were being placed

    def on_order_filled(self, event: OrderFilled) -> None:
        """Called when any order fills."""
        self.log.info(f"📊 Order filled: {event.client_order_id} @ {event.last_px}")

        # Store fill price for the closing event
        self.sm.extra_data["fill_price"] = float(event.last_px)

        if self._is_entry_order(event) and self.sm.state == TradeState.PLACING_ENTRY:
            # A market entry can fill before the "accepted" event is processed.
            self.sm.entry_accepted()

        if self._is_entry_order(event) and self.sm.state == TradeState.AWAITING_FILL:
            self.sm.entry_filled()
            self._entry_fill_px = float(event.last_px)
            self._unwatch_ticks()
            # Record the Filled event → SM is moving into PROTECTING
            self._emit(
                "Filled",
                fill_price=float(event.last_px),
                metadata=self._fill_meta(event, "entry"),
            )
            self._submit_protection_orders()

        elif self._is_protection_order(event) and self.sm.state == TradeState.IN_POSITION:
            self.sm.protection_filled()
            role = self._order_role(str(event.client_order_id))
            hit = "sl_hit" if role == "sl" else "tp_hit"
            self.sm.extra_data["close_reason"] = hit  # was a generic "protection_filled"
            self._emit(
                "SLHit" if role == "sl" else "TPHit",
                fill_price=float(event.last_px),
                metadata=self._fill_meta(event, role),
            )
            self._cancel_sibling_protection_order(event)
            self._finalize_and_stop()

        elif self._is_close_order(event) and self.sm.state == TradeState.CLOSING:
            self.sm.close_filled()
            # Without this event the exit fill's qty / commission were never stored,
            # so trade_metrics could not price the exit fee.
            self._emit(
                "CloseFilled",
                fill_price=float(event.last_px),
                metadata=self._fill_meta(event, "close"),
            )
            self._finalize_and_stop()

        else:
            self.log.warning(
                f"Unexpected fill for {event.client_order_id} while "
                f"trade={self.config.trade_id} is in state {self.sm.state}"
            )

    def on_order_rejected(self, event: OrderRejected) -> None:
        """Called when an order is rejected."""
        self.log.warning(f"❌ Order rejected: {event.client_order_id} ({event.reason})")
        self._emit(
            "OrderRejected",
            metadata={**self._order_meta(event, self._order_role(str(event.client_order_id))),
                      "reason": str(event.reason)},
        )

        if self._is_sl_move_order(event):
            self._sl_move_failed(str(event.reason))
        elif self._is_entry_order(event):
            self.sm.entry_rejected(reason=event.reason)
            self._finalize_and_stop()
        elif self._on_protection_order_failed(event, "rejected", str(event.reason)):
            pass    # SL/TP refused after the fill: the position is exited at market (see there)
        else:
            # A close (or unknown) order got rejected mid-flight. Rather
            # than leave the trade stuck, treat it as an emergency cancel —
            # a human/ops process should reconcile the resulting position
            # manually (this SM has no automatic retry logic yet).
            self.sm.force_cancel(reason=f"order_rejected:{event.client_order_id}")
            self._finalize_and_stop()

    def on_order_denied(self, event: OrderDenied) -> None:
        """Called when an order is denied by Nautilus's own risk engine
        before ever reaching the venue (e.g. NOTIONAL_LESS_THAN_MIN_FOR_INSTRUMENT).

        This is distinct from on_order_rejected, which fires for a
        venue-side rejection — OrderDenied never even leaves the client.
        Without this handler the strategy was left running forever (never
        reaching a terminal state, never removed from active_strategies),
        and no Opened/Cancelled event ever got logged for the trade, which
        left downstream Cancel messages for that ticker unable to find an
        active trade and retrying indefinitely. Treat it the same as a
        rejected entry order: cancel and finalize.
        """
        self.log.warning(f"🚫 Order denied: {event.client_order_id} ({event.reason})")
        self._emit(
            "OrderDenied",
            metadata={**self._order_meta(event, self._order_role(str(event.client_order_id))),
                      "reason": str(event.reason)},
        )

        if self._is_sl_move_order(event):
            self._sl_move_failed(str(event.reason))
        elif self._is_entry_order(event):
            self.sm.entry_rejected(reason=event.reason)
            self._finalize_and_stop()
        elif self._on_protection_order_failed(event, "denied", str(event.reason)):
            pass    # SL/TP denied after the fill: the position is exited at market (see there)
        else:
            # A close (or unknown) order got denied mid-flight — same
            # reasoning as the equivalent branch in on_order_rejected: treat
            # it as an emergency cancel rather than leaving the trade stuck.
            self.sm.force_cancel(reason=f"order_denied:{event.client_order_id}")
            self._finalize_and_stop()

    def on_order_canceled(self, event: OrderCanceled) -> None:
        """Called when an order is canceled."""
        self.log.warning(f"🚫 Order canceled: {event.client_order_id}")
        coid = str(event.client_order_id)

        if self._is_entry_order(event) and self.sm.state == TradeState.AWAITING_FILL:
            self._unwatch_ticks()
            # If we asked for this cancel (manual / scanner signal) record WHY;
            # an exchange-side cancel keeps the legacy "entry_cancelled".
            reason = self._exit_request[0] if self._exit_request is not None else None
            self.sm.entry_cancelled(reason=reason)
            self._finalize_and_stop()

        if coid == self._sl_move_old_coid and self._sl_move_in_flight:
            self._sl_move_old_canceled()

        if coid in self._awaiting_protection_cancel:
            self._protection_cancel_done(coid)

    def on_order_cancel_rejected(self, event: OrderCancelRejected) -> None:
        """The venue refused a cancel. For a resting SL/TP this usually means it
        just filled (the fill event settles the trade); we deliberately do NOT
        send the market exit here, that could double-close. If nothing settles
        it, the timeout in request_close() takes over."""
        coid = str(event.client_order_id)
        self.log.warning(f"❌ Cancel rejected: {coid} ({event.reason})")
        if coid == self._sl_move_old_coid and self._sl_move_in_flight:
            # Usually the SL just filled (that fill settles the trade). Otherwise keep
            # the current SL; the update is not retried.
            self._emit(
                "OrderRejected",
                metadata={**self._order_meta(event, "sl"), "reason": f"SL update cancel rejected: {event.reason}"},
            )
            self._finish_sl_move("failed", f"the venue refused to cancel the old stop-loss ({event.reason}); it was kept")
            self._resume_pending_exit()
        if coid in self._awaiting_protection_cancel:
            self._emit(
                "OrderRejected",
                metadata={**self._order_meta(event, self._order_role(coid)),
                          "reason": f"cancel rejected: {event.reason}"},
            )

    # ---------- Order construction helpers ----------

    def _submit_protection_orders(self) -> None:
        """Called once the entry order fills. Submits SL (stop-market) and/or
        TP (limit) as reduce-only orders, then waits for both to be accepted
        before driving the SM to IN_POSITION (see protection_placed())."""
        instrument = self.cache.instrument(self.config.instrument_id)
        exit_side = OrderSide.SELL if self.config.side.upper() == "BUY" else OrderSide.BUY
        quantity = instrument.make_qty(self.config.size)

        pending = {}
        if self.config.sl_price is not None:
            sl_order = self.order_factory.stop_market(
                instrument_id=self.config.instrument_id,
                order_side=exit_side,
                quantity=quantity,
                trigger_price=instrument.make_price(self.config.sl_price),
                reduce_only=True,
                client_order_id=ClientOrderId(self._sl_client_order_id),
            )
            pending[str(sl_order.client_order_id)] = sl_order

        if self.config.tp_price is not None:
            tp_order = self.order_factory.limit(
                instrument_id=self.config.instrument_id,
                order_side=exit_side,
                quantity=quantity,
                price=instrument.make_price(self.config.tp_price),
                reduce_only=True,
                client_order_id=ClientOrderId(self._tp_client_order_id),
            )
            pending[str(tp_order.client_order_id)] = tp_order

        if not pending:
            # No SL/TP configured for this trade — nothing to wait on.
            self.log.warning(
                f"No sl_price/tp_price set for {self.config.trade_id}; "
                f"skipping protection and moving straight to IN_POSITION"
            )
            self.sm.protection_placed()
            self._apply_exit_request()
            return

        self._pending_protection_ids = set(pending.keys())
        for order in pending.values():
            self.submit_order(order)

    def _on_protection_order_failed(self, event, kind: str, reason: str) -> bool:
        """An SL/TP order was rejected/denied while the position is being protected (state PROTECTING).

        The entry is already filled, so force-cancelling would leave an unprotected position behind.
        Instead: wait until the other protection order (if any) is settled too, then cancel whatever
        is resting and exit at market. Returns False if this is not that situation."""
        if not (self._is_protection_order(event) and self.sm.needs_protection()):
            return False
        coid = str(event.client_order_id)
        self._pending_protection_ids.discard(coid)
        self._protection_failure = f"{self._order_role(coid)} {kind}: {reason}"
        self.log.error(f"❌ Protection failed for {self.config.trade_id}: {self._protection_failure}")
        if not self._pending_protection_ids:
            self._exit_after_protection_failure()
        return True

    def _exit_after_protection_failure(self) -> None:
        """All protection orders are settled and at least one failed: leave the position at market."""
        self.log.error(
            f"🚨 {self.config.trade_id}: protection failed ({self._protection_failure}); exiting at market"
        )
        self.sm.protection_failed()          # PROTECTING -> IN_POSITION
        if self._exit_request is not None:
            self._apply_exit_request()       # an exit was already requested: it carries its own reason
        else:
            self.request_close(reason=REASON_PROTECTION_FAILED)

    def _cancel_sibling_protection_order(self, filled_event: OrderFilled) -> None:
        """Cancel whichever SL/TP order did NOT just fill.

        Binance's execution client denies any Nautilus order list containing
        linked orders (UNSUPPORTED_OCO_CONDITIONAL_ORDERS) — true exchange-side
        OCO isn't reachable through the standard submit path in this adapter
        version. SL and TP are therefore two independent orders, and we have
        to emulate one-cancels-other by hand here rather than relying on the
        venue to do it.
        """
        filled_coid = str(filled_event.client_order_id)
        if filled_coid in self._sl_coids:
            sibling_coids = [self._tp_client_order_id]
        else:
            sibling_coids = list(self._sl_coids)   # only the live one (original or moved SL) is open
        for sibling_coid in sibling_coids:
            self._cancel_one_sibling(sibling_coid, filled_coid)

    def _cancel_one_sibling(self, sibling_coid: str, filled_coid: str) -> None:
        sibling_order = self.cache.order(ClientOrderId(sibling_coid))
        if sibling_order is None:
            # Sibling was never placed — e.g. only sl_price OR tp_price was
            # configured for this trade, not both.
            return

        if sibling_order.is_open:
            self.log.info(
                f"Cancelling sibling protection order {sibling_coid} "
                f"(filled: {filled_coid})"
            )
            self.cancel_order(sibling_order)
            self._emit(
                "SiblingCancelSent",
                metadata={
                    "order_role": self._order_role(sibling_coid),
                    "client_order_id": sibling_coid,
                },
            )
        else:
            self.log.debug(
                f"Sibling protection order {sibling_coid} already inactive "
                f"(status={sibling_order.status})"
            )

    # ---------- Exit / cancel requests ----------

    def request_close(self, reason: str = "user_close") -> None:
        """Exit an open position at market; `reason` becomes close_reason.

        Order matters (on spot, resting SL/TP sell orders lock the coins, and a
        protection order could fill at the same moment as the exit):
          1. cancel whichever SL/TP orders are still resting;
          2. only after the venue confirmed those cancels, submit the reduce-only
             market order (see _protection_cancel_done).
        If an SL/TP fills in between, the normal SLHit/TPHit path wins and no
        market order is ever sent.
        """
        if not self.sm.is_open():
            self.log.warning(
                f"Cannot close {self.config.trade_id}: SM not IN_POSITION "
                f"(state={self.sm.state})"
            )
            return
        if self._close_reason is not None:
            self.log.info(f"Exit already in progress for {self.config.trade_id}")
            return
        self._close_reason = reason

        if self._sl_move_in_flight:
            # SL is being swapped right now; cancelling mid-swap could leave a stray
            # SL behind. Resumed by _resume_pending_exit() when the swap settles.
            self.log.info(f"Exit for {self.config.trade_id} deferred until the SL swap settles")
            return
        self._begin_close_sequence(reason)

    def _begin_close_sequence(self, reason: str) -> None:
        resting = []
        for coid in (*sorted(self._sl_coids), self._tp_client_order_id):
            order = self.cache.order(ClientOrderId(coid))
            if order is not None and order.is_open:
                resting.append(order)

        if not resting:
            self._submit_close_order()
            return

        self._awaiting_protection_cancel = {str(o.client_order_id) for o in resting}
        for order in resting:
            coid = str(order.client_order_id)
            self.log.info(f"Cancelling {coid} before market exit of {self.config.trade_id} ({reason})")
            self.cancel_order(order)
            self._emit(
                "ProtectionCancelSent",
                metadata={"order_role": self._order_role(coid), "client_order_id": coid, "reason": reason},
            )
        asyncio.get_running_loop().call_later(PROTECTION_CANCEL_TIMEOUT_S, self._on_protection_cancel_timeout)

    def _protection_cancel_done(self, coid: str) -> None:
        """One resting SL/TP is gone; when all are, send the market exit — unless
        the position was already closed by an SL/TP fill in the meantime."""
        self._awaiting_protection_cancel.discard(coid)
        if self._awaiting_protection_cancel:
            return
        if self.sm.is_open() and not self._close_submitted:
            self._submit_close_order()

    def _on_protection_cancel_timeout(self) -> None:
        if self._awaiting_protection_cancel and self.sm.is_open() and not self._close_submitted:
            self.log.warning(
                f"Protection cancel not confirmed after {PROTECTION_CANCEL_TIMEOUT_S:.0f}s for "
                f"{self.config.trade_id} ({sorted(self._awaiting_protection_cancel)}); sending the exit anyway"
            )
            self._awaiting_protection_cancel.clear()
            try:
                self._submit_close_order()
            except Exception as e:
                self.log.error(f"❌ Could not submit the exit for {self.config.trade_id}: {e}")

    def _submit_close_order(self) -> None:
        """Submit the reduce-only market exit and move the SM to CLOSING."""
        if self._close_submitted or not self.sm.is_open():
            return
        self._close_submitted = True
        reason = self._close_reason or "user_close"

        instrument = self.cache.instrument(self.config.instrument_id)
        exit_side = OrderSide.SELL if self.config.side.upper() == "BUY" else OrderSide.BUY
        quantity = instrument.make_qty(self.config.size)

        close_order = self.order_factory.market(
            instrument_id=self.config.instrument_id,
            order_side=exit_side,
            quantity=quantity,
            reduce_only=True,
            client_order_id=ClientOrderId(self._close_client_order_id),
        )
        self._emit(
            "CloseRequested",
            metadata={
                "order_role": "close",
                "client_order_id": self._close_client_order_id,
                "close_reason": reason,
            },
        )
        self.sm.close_order_submitted(str(close_order.client_order_id), reason=reason)
        self.submit_order(close_order)

    def request_cancel(self, reason: Optional[str] = None, details: Optional[Dict[str, Any]] = None) -> None:
        """
        Cancel the trade: entry still pending -> cancel the entry order;
        position open -> exit at market. The request is remembered and applied as
        soon as the trade can act on it, so it is not lost if it arrives while the
        entry is being accepted or the SL/TP are being placed.

        reason  -> trade_events.cancel_reason / close_reason of the final event
                   (None keeps the legacy values: "entry_cancelled" / "user_close").
        details -> free-form JSON stored with the CancelRequested event (e.g. the
                   scanner signal that triggered this).
        """
        if self.sm.is_terminal():
            self.log.warning(f"Cannot cancel trade in state {self.sm.state}")
            return
        if self._exit_request is not None:
            self.log.info(f"Cancel/exit already requested for {self.config.trade_id}")
            return

        self._exit_request = (reason, details)
        meta: Dict[str, Any] = {"state": self.sm.state.name, "reason": reason or "user_cancel"}
        if details:
            meta["details"] = details
        self._emit("CancelRequested", metadata=meta)
        self._apply_exit_request()

    def _apply_exit_request(self) -> None:
        """Act on a pending request if the trade is in a state where it can be
        executed. Called when a request arrives and again whenever the SM reaches
        AWAITING_FILL or IN_POSITION; in any other state it just waits."""
        if self._exit_request is None:
            return
        reason, _details = self._exit_request

        if self.sm.state == TradeState.AWAITING_SETUP:
            # Smart: no order exists yet, so there is nothing to cancel at the venue.
            self.log.info(f"Cancelling {self.config.trade_id} before entry" + (f" ({reason})" if reason else ""))
            self.sm.setup_cancelled(reason=reason or "entry_cancelled")
            self._finalize_and_stop()

        elif self.sm.state == TradeState.AWAITING_FILL:
            if self._entry_cancel_sent:
                return
            entry_order = self.cache.order(ClientOrderId(self._entry_client_order_id))
            if entry_order is not None and entry_order.is_open:
                self._entry_cancel_sent = True
                self.cancel_order(entry_order)
                self.log.info(f"Cancelling entry order for {self.config.trade_id}" + (f" ({reason})" if reason else ""))
            else:
                self.log.warning(f"Entry order not open; state {self.sm.state}")

        elif self.sm.state == TradeState.IN_POSITION:
            self.request_close(reason=reason or "user_close")

    def _is_entry_order(self, event) -> bool:
        return str(event.client_order_id) == self._entry_client_order_id

    def _is_protection_order(self, event) -> bool:
        coid = str(event.client_order_id)
        return coid in self._sl_coids or coid == self._tp_client_order_id

    def _is_sl_move_order(self, event) -> bool:
        """The replacement SL of a manual SL update (not the original SL)."""
        return self._sl_move_in_flight and str(event.client_order_id) == self._sl_move_new_coid

    def _is_close_order(self, event) -> bool:
        return str(event.client_order_id) == self._close_client_order_id

    # ---------- Feature 1: cancel a pending entry once the target was reached ----------
    #
    # LevelsBot (Pine) cancels a waiting entry on an exit token or a broken level.
    # Here, additionally: if price already traded through the take-profit while the
    # entry order is still unfilled, the setup is spent (the move happened without
    # us), so the entry is cancelled instead of chasing it later.

    def _watch_target_before_fill(self) -> bool:
        return bool(self.config.cancel_on_target_before_fill and self.config.tp_price is not None)

    def _needs_ticks(self) -> bool:
        """Real node: is a trade-tick feed needed at all (target watch, R alerts, SL updates)?"""
        return self._watch_target_before_fill() or self.config.sl_price is not None

    def _unwatch_ticks(self) -> None:
        """Real target only: stop the tick feed that was started for the target watch.
        Kept running after the entry fill: the R-multiple alert and manual SL updates need the price."""
        keep_after_fill = self.config.sl_price is not None and self._entry_fill_px is not None
        if (
            self.config.target != "virtual"
            and self._needs_ticks()
            and not keep_after_fill
        ):
            try:
                self.unsubscribe_trade_ticks(self.config.instrument_id)
            except Exception:
                pass

    def _target_reached(self, price_high: float, price_low: float) -> bool:
        tp = self.config.tp_price
        if tp is None:
            return False
        if self.config.side.upper() == "BUY":
            return price_high >= tp
        return price_low <= tp

    def _maybe_cancel_on_target(self, high: float, low: float, source: str) -> None:
        if (
            not self._watch_target_before_fill()
            or self._target_cancel_fired
            or self._exit_request is not None
            or self.sm.state not in (TradeState.AWAITING_SETUP, TradeState.PLACING_ENTRY, TradeState.AWAITING_FILL)
        ):
            return
        if not self._target_reached(high, low):
            return
        self._target_cancel_fired = True
        self.log.info(
            f"🎯 Target {self.config.tp_price} reached before the entry filled "
            f"({source}); cancelling {self.config.trade_id}"
        )
        self.request_cancel(
            reason=REASON_TARGET_BEFORE_FILL,
            details={"source": source, "tp": self.config.tp_price, "high": high, "low": low},
        )

    def on_trade_tick(self, tick: TradeTick) -> None:
        px = float(tick.price)
        self._last_px, self._last_px_ns = px, self.clock.timestamp_ns()
        self._maybe_cancel_on_target(px, px, "trade_tick")
        self._check_r_multiple(px)

    def on_quote_tick(self, tick: QuoteTick) -> None:
        # BUY target is hit by the bid reaching it, SELL target by the ask.
        if self.config.side.upper() == "BUY":
            px = float(tick.bid_price)
        else:
            px = float(tick.ask_price)
        self._last_px, self._last_px_ns = px, self.clock.timestamp_ns()
        self._maybe_cancel_on_target(px, px, "quote_tick")
        self._check_r_multiple(px)   # bid for a long / ask for a short = the price you could exit at

    # ---------- R-multiple alert (Telegram ping at 2R, 3R, 4R, ...) ----------
    #
    # After the entry fills, every tick is compared with the INITIAL stop-loss distance
    # (config.sl_price is never changed by a manual SL update, which uses a separate order).
    # Each whole R level fires once; a spike straight to 5R sends a single "5R" message.
    # Only informational: nothing is cancelled or closed here, the decision is yours.

    def _r_alerts_on(self) -> bool:
        return bool(
            R_ALERTS
            and self.config.sl_price is not None
        )

    def _check_r_multiple(self, price: float) -> None:
        if (
            not self._r_alerts_on()
            or self._entry_fill_px is None
            or not (self.sm.is_open() or self.sm.state == TradeState.PROTECTING)
        ):
            return
        r = r_multiple(self.config.side, self._entry_fill_px, self.config.sl_price, price)
        lvl = new_r_level(r, self._last_r_notified, R_ALERT_FIRST_LEVEL)
        if lvl is None:
            return
        self._last_r_notified = lvl
        direction = 1.0 if self._is_long() else -1.0
        self.log.info(f"🚀 {self.config.trade_id} reached {lvl}R (now {r:.2f}R @ {price})")
        self._emit(
            "RMultipleReached",
            metadata={
                "r_multiple": lvl,
                "r_now": round(r, 3),
                "price": price,
                "unrealised_pnl": direction * (price - self._entry_fill_px) * float(self.config.size),
            },
        )

    # ---------- Manual stop-loss update (edge-api  POST /update_sl) ----------
    #
    # There is no automatic break-even any more: the stop-loss only moves when somebody asks.
    # The request travels edge-api -> sl_update_requests table -> common_tasks.sl_update_requests_loop
    # -> request_sl_update() below. Rules (written for a long; a short mirrors them):
    #   * initial SL <= new SL < current price. "Initial SL" is config.sl_price, the stop the size was
    #     calculated from; it never changes, so the size and the R-multiple alerts keep working as before.
    #   * the new SL is not the one that is already resting.
    #   * the position is open with its SL live, no exit is requested/in progress, and no other
    #     SL move is in progress.
    # Binance spot cannot amend a stop order: the resting SL is cancelled and the replacement
    # (client order id edge-<trade_id>-sl<N>) is placed once the cancel is confirmed. If the
    # replacement is refused the position would have NO stop, so it is exited at market.

    def _is_long(self) -> bool:
        return self.config.side.upper() == "BUY"

    def _exit_price(self) -> Optional[float]:
        """Freshest price known (bid for a long / ask for a short from quotes, or the last trade),
        or None if there is none or it is older than SL_UPDATE_MAX_PRICE_AGE_S."""
        if self._last_px is None:
            return None
        age_s = (self.clock.timestamp_ns() - self._last_px_ns) / 1e9
        return self._last_px if age_s <= SL_UPDATE_MAX_PRICE_AGE_S else None

    def request_sl_update(
        self,
        new_sl: float,
        request_id: Optional[int] = None,
        source: str = "api",
    ) -> tuple[bool, str]:
        """Validate a stop-loss move and, if allowed, start it.

        Returns (accepted, message). accepted=False means nothing was changed (message says why).
        accepted=True means the swap has started; the final outcome (applied / failed) is reported
        later to sl_update_requests[request_id] and written as an SLMoved event.
        """
        def reject(msg: str) -> tuple[bool, str]:
            self.log.warning(f"SL update rejected for {self.config.trade_id}: {msg}")
            return False, msg

        if self.sm.needs_protection():
            return reject("stop-loss orders are not live yet (entry just filled); retry in a few seconds")
        if not self.sm.is_open():
            return reject(f"position is not open (state: {self.sm.state.name})")
        initial_sl = self.config.sl_price
        if initial_sl is None:
            return reject("this trade has no stop-loss")
        if self._close_reason is not None or self._exit_request is not None:
            return reject("an exit is already requested or in progress")
        if self._sl_move_in_flight:
            return reject("a previous stop-loss update is still in progress")

        try:
            new_sl = float(new_sl)
        except (TypeError, ValueError):
            return reject(f"new_sl is not a number: {new_sl!r}")
        if not math.isfinite(new_sl) or new_sl <= 0:
            return reject(f"new_sl must be a positive number, got {new_sl}")

        instrument = self.cache.instrument(self.config.instrument_id)
        if instrument is None:
            return reject("instrument not found in cache")
        new_sl = float(instrument.make_price(new_sl))                 # what the venue will actually get
        floor = float(instrument.make_price(initial_sl))
        long = self._is_long()

        if (new_sl < floor) if long else (new_sl > floor):
            return reject(
                f"new SL {new_sl} is {'below' if long else 'above'} the initial SL {floor} "
                f"the position was sized from"
            )
        if self._current_sl is not None and new_sl == float(instrument.make_price(self._current_sl)):
            return reject(f"the stop-loss is already at {new_sl}")

        price = self._exit_price()
        if price is None:
            return reject("no fresh market price yet; retry in a few seconds")
        if (new_sl >= price) if long else (new_sl <= price):
            return reject(
                f"new SL {new_sl} must be {'below' if long else 'above'} the current price {price}"
            )

        old = self.cache.order(ClientOrderId(self._live_sl_coid))
        if old is None or not old.is_open:
            return reject("the resting stop-loss order is not open (it may be filling right now)")

        # ---- accepted: swap the order ----
        previous_sl = self._current_sl
        self._sl_seq += 1
        new_coid = f"edge-{self.config.trade_id}-sl{self._sl_seq}"
        self._sl_coids.add(new_coid)
        self._sl_move_in_flight = True
        self._sl_move_old_coid = self._live_sl_coid
        self._sl_move_new_coid = new_coid
        self._sl_move_target = new_sl
        self._sl_move_request_id = request_id

        self._emit(
            "SLMoveRequested",
            metadata={
                "request_id": request_id, "source": source,
                "old_sl": previous_sl, "new_sl": new_sl, "initial_sl": initial_sl, "price": price,
            },
        )
        self.cancel_order(old)
        self._emit(
            "SLMoveCancelSent",
            metadata={
                "order_role": "sl", "client_order_id": self._sl_move_old_coid,
                "old_sl": previous_sl, "new_sl": new_sl, "request_id": request_id,
            },
        )
        self.log.info(f"🔧 Moving SL {previous_sl} -> {new_sl} for {self.config.trade_id} ({source})")
        asyncio.get_running_loop().call_later(PROTECTION_CANCEL_TIMEOUT_S, self._on_sl_move_cancel_timeout)
        return True, f"stop-loss move {previous_sl} -> {new_sl} started"

    def _finish_sl_move(self, status: str, message: str, applied_sl: Optional[float] = None) -> None:
        """End the current SL move and report the outcome to sl_update_requests (fire-and-forget)."""
        request_id = self._sl_move_request_id
        self._sl_move_in_flight = False
        self._sl_move_old_coid = None
        self._sl_move_target = None
        self._sl_move_request_id = None
        if request_id is None:
            return
        task = asyncio.create_task(self._report_sl_move(request_id, status, message, applied_sl))
        self._db_tasks.add(task)
        task.add_done_callback(self._db_tasks.discard)

    async def _report_sl_move(self, request_id: int, status: str, message: str, applied_sl: Optional[float]) -> None:
        try:
            db = await self._get_db()
            await db.mark_sl_update_request(request_id, status, message, applied_sl)
        except Exception as e:
            self.log.error(f"❌ Could not report SL update #{request_id} ({status}): {e}")

    def _on_sl_move_cancel_timeout(self) -> None:
        if self._sl_move_in_flight and self._sl_move_old_coid is not None:
            self.log.warning(
                f"SL move: cancel not confirmed after {PROTECTION_CANCEL_TIMEOUT_S:.0f}s for "
                f"{self.config.trade_id}; keeping the current SL"
            )
            self._finish_sl_move("failed", "the venue did not confirm the cancel of the old stop-loss; it was kept")
            self._resume_pending_exit()

    def _sl_move_old_canceled(self) -> None:
        """Old SL is gone -> place the replacement (unless the trade ended / an exit is pending)."""
        self._sl_move_old_coid = None
        if not self.sm.is_open() or self._close_reason is not None:
            self._finish_sl_move("failed", "the position is being closed; the stop-loss was not moved")
            self._resume_pending_exit()
            return
        instrument = self.cache.instrument(self.config.instrument_id)
        exit_side = OrderSide.SELL if self._is_long() else OrderSide.BUY
        sl_order = self.order_factory.stop_market(
            instrument_id=self.config.instrument_id,
            order_side=exit_side,
            quantity=instrument.make_qty(self.config.size),
            trigger_price=instrument.make_price(self._sl_move_target),
            reduce_only=True,
            client_order_id=ClientOrderId(self._sl_move_new_coid),
        )
        self.submit_order(sl_order)

    def _sl_move_failed(self, reason: str) -> None:
        """The replacement SL was rejected/denied. The old SL is already cancelled, so the
        position has NO stop: leave it via a market exit rather than staying unprotected."""
        self.log.error(f"❌ New SL failed for {self.config.trade_id}: {reason}; exiting at market")
        self._finish_sl_move("failed", f"the venue refused the new stop-loss ({reason}); position exited at market")
        if self._close_reason is not None:
            self._resume_pending_exit()
        else:
            self.request_close(reason=REASON_SL_UPDATE_FAILED)

    def _resume_pending_exit(self) -> None:
        """An exit was requested while the SL swap was running: carry it out now."""
        if self._close_reason is not None and self.sm.is_open() and not self._close_submitted:
            self._begin_close_sequence(self._close_reason)
        else:
            self._apply_exit_request()

    # ---------- Bar handler ----------
    def on_bar(self, bar: Bar) -> None:
        """Bar close: smart entry decision and the target-before-fill fallback."""
        # Waiting for the setup / entry order in flight.
        if self.sm.state in (TradeState.AWAITING_SETUP, TradeState.PLACING_ENTRY, TradeState.AWAITING_FILL):
            bar_open_ns = int(bar.ts_event) - int(self.config.bar_type.spec.timedelta.total_seconds() * 1_000_000_000)
            # Feature 1 (fallback to the tick watch). Only bars that opened after this trade
            # started are trusted, otherwise a high printed before the trade existed would count.
            if bar_open_ns >= self._started_ns:
                self._maybe_cancel_on_target(float(bar.high), float(bar.low), "bar")
            # Smart entry decision (skipped if the target check just cancelled the trade).
            if self.sm.state == TradeState.AWAITING_SETUP:
                self._evaluate_setup_bar(bar, bar_open_ns)
            return

    def on_stop(self) -> None:
        """Stop the strategy: clean up resources."""
        self.log.info(f"🛑 TradeStrategy stopped for {self.config.trade_id}")
        # Optionally append a final event if not already done
