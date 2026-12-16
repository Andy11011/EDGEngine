"""
trade_events_db.py — Postgres connectivity for the event‑sourced trade log.

Updated to match the final ER:
- trade_events (immutable event log, self‑referencing)
- order_fills (fill details)
- claimed_events (dedup ledger keyed by ticker+event_type+occurred_at)

All methods are async and use asyncpg.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from datetime import datetime
from typing import Optional, List, Dict, Any

import asyncpg


class TradeEventsDB:
    """Async singleton wrapper around an asyncpg connection pool."""

    _instance: Optional["TradeEventsDB"] = None
    _init_lock = asyncio.Lock()

    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    @classmethod
    async def get_instance(cls) -> "TradeEventsDB":
        if cls._instance is not None:
            return cls._instance
        async with cls._init_lock:
            if cls._instance is None:
                print("Connecting to Postgres (trade_events)...", file=sys.stderr)
                pool = await asyncpg.create_pool(
                    database=os.getenv("DB_NAME", "postgres"),
                    user=os.getenv("DB_USER", "user"),
                    password=os.getenv("DB_PASSWORD", "pass"),
                    host=os.getenv("DB_HOST", "productiondb"),
                    port=int(os.getenv("DB_PORT", "5432")),
                    min_size=1,
                    max_size=int(os.getenv("DB_POOL_MAX_SIZE", "5")),
                )
                instance = cls(pool)
                await instance._init_schema()
                cls._instance = instance
        return cls._instance

    async def _init_schema(self) -> None:
        """Create tables according to the final ER diagram."""
        async with self.pool.acquire() as conn:
            # 1. trade_events – immutable event log with self‑reference
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS trade_events (
                    event_id BIGSERIAL PRIMARY KEY,
                    trade_id VARCHAR(64) NOT NULL,
                    previous_event_id BIGINT REFERENCES trade_events(event_id),
                    event_type VARCHAR(20) NOT NULL,
                    instrument VARCHAR(64) NOT NULL,
                    side VARCHAR(8) NOT NULL,
                    size NUMERIC NOT NULL,
                    ep NUMERIC,
                    sl NUMERIC,
                    tp NUMERIC,
                    market_buy_order_id VARCHAR,
                    market_sell_order_id VARCHAR,
                    limit_buy_order_id VARCHAR,
                    limit_sell_order_id VARCHAR,
                    stop_limit_buy_order_id VARCHAR,
                    stop_limit_sell_order_id VARCHAR,
                    oco_order_id VARCHAR,
                    fill_price NUMERIC,
                    close_reason VARCHAR,
                    cancel_reason VARCHAR,
                    metadata JSONB,
                    occurred_at TIMESTAMP NOT NULL,
                    target VARCHAR(10) NOT NULL DEFAULT 'virtual'
                )
            """)
            # Migration for pre-existing tables created before `target` existed
            # (CREATE TABLE IF NOT EXISTS won't add columns to an existing
            # table, so this ALTER makes the upgrade idempotent either way).
            await conn.execute("""
                ALTER TABLE trade_events
                ADD COLUMN IF NOT EXISTS target VARCHAR(10) NOT NULL DEFAULT 'virtual'
            """)

            # 2. order_fills – linked by trade_id
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS order_fills (
                    fill_id BIGINT PRIMARY KEY,
                    trade_id VARCHAR(64) NOT NULL,
                    order_id VARCHAR NOT NULL,
                    price NUMERIC NOT NULL,
                    qty NUMERIC NOT NULL,
                    quote_qty NUMERIC NOT NULL,
                    commission NUMERIC,
                    commission_asset VARCHAR,
                    is_maker BOOLEAN NOT NULL,
                    filled_at TIMESTAMP NOT NULL
                )
            """)

            # 3. claimed_events – infrastructure for idempotent consumption
            #    Keyed by the exact trade identity: ticker + event_type +
            #    occurred_at + target. `target` is part of the key (not just
            #    a column) because a single SQS event can now legitimately
            #    open both a virtual AND a real trade — those are two
            #    separate claims, not duplicates of each other.
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS claimed_events (
                    ticker VARCHAR(64) NOT NULL,
                    event_type VARCHAR(20) NOT NULL,   -- 'open' or 'cancel'
                    occurred_at TIMESTAMP NOT NULL,
                    target VARCHAR(10) NOT NULL DEFAULT 'virtual',
                    processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (ticker, event_type, occurred_at, target)
                )
            """)
            # Migration for pre-existing installs: add the column, then widen
            # the primary key to include it. Dropping/re-adding the PK is
            # only safe because claimed_events is a pure dedup ledger (no
            # foreign keys reference it) — existing rows get 'virtual' as a
            # reasonable default via DEFAULT, since every trade was
            # virtual-or-real-but-singular before this change.
            await conn.execute("""
                ALTER TABLE claimed_events
                ADD COLUMN IF NOT EXISTS target VARCHAR(10) NOT NULL DEFAULT 'virtual'
            """)
            await conn.execute("""
                DO $$
                BEGIN
                    IF EXISTS (
                        SELECT 1 FROM pg_constraint
                        WHERE conname = 'claimed_events_pkey'
                        AND conrelid = 'claimed_events'::regclass
                        AND array_length(conkey, 1) = 3
                    ) THEN
                        ALTER TABLE claimed_events DROP CONSTRAINT claimed_events_pkey;
                        ALTER TABLE claimed_events ADD PRIMARY KEY (ticker, event_type, occurred_at, target);
                    END IF;
                END $$;
            """)

            # 4. trades_config – singleton row of tunable sizing config.
            #    risk_ratio matches LevelsBot's "Risk Ratio (%)" input (stored
            #    here as a fraction, e.g. 0.001 = 0.1%, not a percentage).
            #    virtual_balance_usdt is the equity used for sizing in
            #    virtual/simulated modes (TEST1/TEST2); real modes (TEST3/LIVE)
            #    size off the live account balance instead and ignore this.
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS trades_config (
                    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
                    risk_ratio NUMERIC NOT NULL DEFAULT 0.001,
                    virtual_balance_usdt NUMERIC NOT NULL DEFAULT 500,
                    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
            """)
            # Seed the single config row on first run only — never overwrite
            # an existing row (that's what update_trades_config is for).
            # Which entry strategy new trades use ('smart' | 'classic'); see strategy_registry.py.
            await conn.execute("""
                ALTER TABLE trades_config
                ADD COLUMN IF NOT EXISTS entry_strategy VARCHAR(10) NOT NULL DEFAULT 'smart'
            """)
            await conn.execute("""
                INSERT INTO trades_config (id, risk_ratio, virtual_balance_usdt)
                VALUES (1, 0.001, 500)
                ON CONFLICT (id) DO NOTHING
            """)

            # 5. node_heartbeats — one row per (venue, target). Written
            #    periodically by each headless node process (binance_real_node.py,
            #    binance_virtual_mainnet_node.py) since those no longer expose an
            #    HTTP /health endpoint of their own (per MultiVenueTOD.md: exec-based
            #    health only). edge-api.py reads this table to answer /health and
            #    /balance/mainnet — it has no direct reference to the node processes.
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS node_heartbeats (
                    venue VARCHAR(20) NOT NULL,
                    target VARCHAR(10) NOT NULL,
                    is_running BOOLEAN NOT NULL,
                    balance_usdt NUMERIC,
                    detail VARCHAR,
                    sqs_ok BOOLEAN,
                    sqs_detail VARCHAR,
                    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (venue, target)
                )
            """)
            # Backfill for pre-existing tables created before sqs_ok/sqs_detail
            # existed — CREATE TABLE IF NOT EXISTS above is a no-op on an
            # already-deployed table, so add the columns here if missing.
            await conn.execute("""
                ALTER TABLE node_heartbeats ADD COLUMN IF NOT EXISTS sqs_ok BOOLEAN
            """)
            await conn.execute("""
                ALTER TABLE node_heartbeats ADD COLUMN IF NOT EXISTS sqs_detail VARCHAR
            """)

            # 6. cancel_requests — how edge-api.py (DB-pool-only, no AWS
            #    creds, no reference to the node processes) asks a node
            #    process to cancel a trade. The node processes poll this
            #    table alongside their SQS queue and mark rows processed
            #    once handled. This keeps edge-api a pure read/DB service
            #    per MultiVenueTOD.md instead of giving it SQS send access.
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS cancel_requests (
                    id BIGSERIAL PRIMARY KEY,
                    trade_id VARCHAR(64) NOT NULL,
                    target VARCHAR(10) NOT NULL,
                    requested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    processed BOOLEAN NOT NULL DEFAULT FALSE,
                    processed_at TIMESTAMP
                )
            """)

            # 7. scanner_results_l1 — the scanner watch list, POSTed by TravisScanner
            #    via edge-api's POST /tickers (it used to write PSM directly). One row
            #    per scan; newest row = current watch list.
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS scanner_results_l1 (
                    id BIGSERIAL PRIMARY KEY,
                    result JSONB NOT NULL,
                    timestamp TIMESTAMP NOT NULL
                )
            """)
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_cancel_requests_pending ON cancel_requests(target, processed)")
            # Why the cancel was asked for (e.g. 'scanner_ob_crossover') and the
            # context (the scanner signal). NULL for requests made without them.
            await conn.execute("ALTER TABLE cancel_requests ADD COLUMN IF NOT EXISTS reason VARCHAR")
            await conn.execute("ALTER TABLE cancel_requests ADD COLUMN IF NOT EXISTS details JSONB")

            # 8. sl_update_requests — manual stop-loss moves asked for through edge-api
            #    (POST /update_sl). Same hand-off idea as cancel_requests, but the row
            #    also carries the OUTCOME so the API can answer the caller:
            #      pending     written by edge-api, not seen by the node yet
            #      processing  the node accepted it and is swapping the SL order
            #      applied     the new SL is live on the venue            (final)
            #      rejected    the node refused it, `message` says why     (final)
            #      failed      accepted, but the swap did not complete     (final)
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS sl_update_requests (
                    id BIGSERIAL PRIMARY KEY,
                    trade_id VARCHAR(64) NOT NULL,
                    target VARCHAR(10) NOT NULL,
                    new_sl DOUBLE PRECISION NOT NULL,
                    source VARCHAR(32),
                    requested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    status VARCHAR(12) NOT NULL DEFAULT 'pending',
                    message TEXT,
                    applied_sl DOUBLE PRECISION,
                    processed_at TIMESTAMP
                )
            """)
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_sl_update_requests_pending ON sl_update_requests(target, status)")
            # One unfinished request per trade at a time.
            await conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_sl_update_requests_inflight "
                "ON sl_update_requests(trade_id) WHERE status IN ('pending', 'processing')"
            )

            # Indexes
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_trade_events_trade_id ON trade_events(trade_id)")
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_trade_events_trade_chain ON trade_events(trade_id, occurred_at, event_id)")
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_trade_events_occurred_at ON trade_events(occurred_at)")
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_order_fills_trade_id ON order_fills(trade_id)")

        print("✅ Event‑sourcing tables ready", file=sys.stderr)

    # ------------------------------------------------------------------
    # Claim an SQS message (dedup)
    # ------------------------------------------------------------------
    async def claim_event(self, ticker: str, event_type: str, occurred_at: str, target: str = "virtual") -> bool:
        """
        Claim (ticker, event_type, occurred_at, target). `target` is part of
        the dedup key so one SQS event that fans out to both a virtual and a
        real trade produces two independent claims, not a duplicate.
        """
        # Parse ISO string with Z (UTC) and then discard timezone info
        dt = datetime.fromisoformat(occurred_at.replace('Z', '+00:00')).replace(tzinfo=None)
        async with self.pool.acquire() as conn:
            result = await conn.fetchrow(
                """INSERT INTO claimed_events (ticker, event_type, occurred_at, target)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT DO NOTHING
                RETURNING ticker""",
                ticker, event_type, dt, target
            )
            return result is not None

    # ------------------------------------------------------------------
    # Undo a claim (used when processing fails after claiming, so the same
    # SQS message can be legitimately retried instead of being silently
    # treated as a duplicate on redelivery)
    # ------------------------------------------------------------------
    async def unclaim_event(self, ticker: str, event_type: str, occurred_at: str, target: str = "virtual") -> bool:
        """
        Delete a previously-inserted claim row for (ticker, event_type, occurred_at, target).
        Returns True if a row was actually deleted, False if there was nothing to delete.
        """
        dt = datetime.fromisoformat(occurred_at.replace('Z', '+00:00')).replace(tzinfo=None)
        async with self.pool.acquire() as conn:
            result = await conn.execute(
                """DELETE FROM claimed_events
                   WHERE ticker = $1 AND event_type = $2 AND occurred_at = $3 AND target = $4""",
                ticker, event_type, dt, target
            )
            # asyncpg's execute() returns a status string like "DELETE 1"
            deleted_count = int(result.split()[-1])
            return deleted_count > 0

    # ------------------------------------------------------------------
    # Insert a new trade event (used by the strategy)
    # ------------------------------------------------------------------
    async def insert_trade_event(
        self,
        trade_id: str,
        event_type: str,
        instrument: str,
        side: str,
        size: float,
        occurred_at: Optional[str] = None,  # ISO timestamp, default now()
        ep: Optional[float] = None,
        sl: Optional[float] = None,
        tp: Optional[float] = None,
        market_buy_order_id: Optional[str] = None,
        market_sell_order_id: Optional[str] = None,
        limit_buy_order_id: Optional[str] = None,
        limit_sell_order_id: Optional[str] = None,
        stop_limit_buy_order_id: Optional[str] = None,
        stop_limit_sell_order_id: Optional[str] = None,
        oco_order_id: Optional[str] = None,
        fill_price: Optional[float] = None,
        close_reason: Optional[str] = None,
        cancel_reason: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        previous_event_id: Optional[int] = None,
        target: str = "virtual",
    ) -> Dict[str, Any]:
        """
        Insert a new event into trade_events. `target` ('virtual' or 'real')
        records which execution path this trade actually ran on — this is
        the event-sourced audit trail for virtual-vs-real, so no separate
        "mode" table is needed elsewhere.
        If previous_event_id is omitted, it automatically links to the latest
        existing event for the same trade_id. A brand-new trade_id naturally
        has no prior rows (trade_id already encodes the unique open
        timestamp), so this correctly starts a new chain without needing to
        special-case any particular event_type.
        Returns the inserted row as a dict (including the generated event_id).
        """
        if metadata is None:
            metadata = {}
        if occurred_at is None:
            occurred_at = "CURRENT_TIMESTAMP"

        async with self.pool.acquire() as conn:
            # Auto‑link to whatever the latest event for this trade_id is (if any)
            if previous_event_id is None:
                prev = await conn.fetchval(
                    """SELECT event_id FROM trade_events
                       WHERE trade_id = $1
                       ORDER BY occurred_at DESC, event_id DESC LIMIT 1""",
                    trade_id,
                )
                previous_event_id = prev

            row = await conn.fetchrow(
                f"""
                INSERT INTO trade_events (
                    trade_id, previous_event_id, event_type, instrument, side, size,
                    ep, sl, tp,
                    market_buy_order_id, market_sell_order_id,
                    limit_buy_order_id, limit_sell_order_id,
                    stop_limit_buy_order_id, stop_limit_sell_order_id,
                    oco_order_id,
                    fill_price, close_reason, cancel_reason,
                    metadata, occurred_at, target
                ) VALUES (
                    $1, $2, $3, $4, $5, $6,
                    $7, $8, $9,
                    $10, $11, $12, $13, $14, $15,
                    $16, $17, $18, $19,
                    $20::jsonb, {occurred_at}, $21
                )
                RETURNING *
                """,
                trade_id,
                previous_event_id,
                event_type,
                instrument,
                side,
                size,
                ep,
                sl,
                tp,
                market_buy_order_id,
                market_sell_order_id,
                limit_buy_order_id,
                limit_sell_order_id,
                stop_limit_buy_order_id,
                stop_limit_sell_order_id,
                oco_order_id,
                fill_price,
                close_reason,
                cancel_reason,
                json.dumps(metadata),
                target,
            )
            return dict(row)

    # ------------------------------------------------------------------
    # Insert an order fill
    # ------------------------------------------------------------------
    async def insert_order_fill(
        self,
        fill_id: int,
        trade_id: str,
        order_id: str,
        price: float,
        qty: float,
        quote_qty: float,
        is_maker: bool,
        filled_at: Optional[str] = None,
        commission: Optional[float] = None,
        commission_asset: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Insert a fill record. Returns the inserted row, or None if fill_id already exists.
        """
        if filled_at is None:
            filled_at = "CURRENT_TIMESTAMP"

        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                INSERT INTO order_fills (
                    fill_id, trade_id, order_id, price, qty, quote_qty,
                    commission, commission_asset, is_maker, filled_at
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9, {filled_at}
                )
                ON CONFLICT (fill_id) DO NOTHING
                RETURNING *
                """,
                fill_id, trade_id, order_id, price, qty, quote_qty,
                commission, commission_asset, is_maker,
            )
            return dict(row) if row else None

    # ------------------------------------------------------------------
    # Sizing config (trades_config) — singleton row
    # ------------------------------------------------------------------
    async def get_trades_config(self) -> Dict[str, Any]:
        """
        Returns the current sizing config: {'risk_ratio': float,
        'virtual_balance_usdt': float, 'updated_at': datetime}.

        Falls back to the same defaults as the schema seed if the row is
        somehow missing (it shouldn't be, since _init_schema seeds it), so
        sizing never hard-fails purely because of a missing config row.
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT risk_ratio, virtual_balance_usdt, entry_strategy, updated_at FROM trades_config WHERE id = 1"
            )
            if row is None:
                return {"risk_ratio": 0.001, "virtual_balance_usdt": 500.0, "entry_strategy": "smart", "updated_at": None}
            return {
                "risk_ratio": float(row["risk_ratio"]),
                "virtual_balance_usdt": float(row["virtual_balance_usdt"]),
                "entry_strategy": row["entry_strategy"],
                "updated_at": row["updated_at"],
            }

    async def update_trades_config(
        self,
        risk_ratio: Optional[float] = None,
        virtual_balance_usdt: Optional[float] = None,
        entry_strategy: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Partial update — only overwrites the fields explicitly passed
        (COALESCE keeps the existing value for anything left as None).
        Returns the resulting row.
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE trades_config
                SET risk_ratio = COALESCE($1, risk_ratio),
                    virtual_balance_usdt = COALESCE($2, virtual_balance_usdt),
                    entry_strategy = COALESCE($3, entry_strategy),
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = 1
                RETURNING risk_ratio, virtual_balance_usdt, entry_strategy, updated_at
                """,
                risk_ratio,
                virtual_balance_usdt,
                entry_strategy,
            )
            return {
                "risk_ratio": float(row["risk_ratio"]),
                "virtual_balance_usdt": float(row["virtual_balance_usdt"]),
                "entry_strategy": row["entry_strategy"],
                "updated_at": row["updated_at"],
            }

    # ------------------------------------------------------------------
    # Query: find the active (open) trade for a given ticker
    # ------------------------------------------------------------------
    async def get_active_trade_for_ticker(self, ticker: str, target: str) -> Optional[str]:
        """
        Returns the trade_id of the most recent 'Opened' event for this
        (ticker, target) that does not have a subsequent terminal event
        (Closed or Cancelled) for the same trade_id.

        `target` is required (not optional) because a ticker can now have
        both an open virtual trade and an open real trade at the same time
        — without filtering by target, a 'cancel' event for one would
        ambiguously match whichever happened to be "most recent" and could
        cancel the wrong one. 'Opened' is written as soon as the entry order
        is accepted (AWAITING_FILL) — it is the start-of-chain event, not a
        post-fill one — so trades still awaiting fill are already
        discoverable here.
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                WITH latest_open AS (
                    SELECT trade_id, occurred_at
                    FROM trade_events
                    WHERE instrument = $1 AND event_type = 'Opened' AND target = $2
                    ORDER BY occurred_at DESC, event_id DESC
                    LIMIT 1
                )
                SELECT lo.trade_id
                FROM latest_open lo
                LEFT JOIN trade_events terminal
                    ON terminal.trade_id = lo.trade_id
                    AND terminal.event_type IN ('Closed', 'Cancelled')
                    AND terminal.occurred_at > lo.occurred_at
                WHERE terminal.event_id IS NULL
                """,
                ticker, target
            )
            return row["trade_id"] if row else None

    # ------------------------------------------------------------------
    # Convenience queries
    # ------------------------------------------------------------------
    async def get_latest_event_for_trade(self, trade_id: str) -> Optional[Dict[str, Any]]:
        """Return the most recent event for a given trade."""
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT *
                FROM trade_events
                WHERE trade_id = $1
                ORDER BY occurred_at DESC, event_id DESC
                LIMIT 1
                """,
                trade_id,
            )
            return dict(row) if row else None

    async def get_all_events_for_trade(self, trade_id: str) -> List[Dict[str, Any]]:
        """Return all events for a trade in chronological order."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT *
                FROM trade_events
                WHERE trade_id = $1
                ORDER BY occurred_at ASC, event_id ASC
                """,
                trade_id,
            )
            return [dict(r) for r in rows]

    async def get_fills_for_trade(self, trade_id: str) -> List[Dict[str, Any]]:
        """Return all order fills for a trade."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM order_fills WHERE trade_id = $1 ORDER BY filled_at ASC",
                trade_id,
            )
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Node heartbeats — written by the headless node processes, read by
    # edge-api.py. Each row is fully replaced (upsert), never mutated
    # field-by-field, so a concurrent read never sees a torn write.
    # ------------------------------------------------------------------
    async def write_heartbeat(
        self,
        venue: str,
        target: str,
        is_running: bool,
        balance_usdt: Optional[float] = None,
        detail: Optional[str] = None,
        sqs_ok: Optional[bool] = None,
        sqs_detail: Optional[str] = None,
    ) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO node_heartbeats
                    (venue, target, is_running, balance_usdt, detail, sqs_ok, sqs_detail, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, CURRENT_TIMESTAMP)
                ON CONFLICT (venue, target) DO UPDATE
                SET is_running = EXCLUDED.is_running,
                    balance_usdt = EXCLUDED.balance_usdt,
                    detail = EXCLUDED.detail,
                    sqs_ok = EXCLUDED.sqs_ok,
                    sqs_detail = EXCLUDED.sqs_detail,
                    updated_at = EXCLUDED.updated_at
                """,
                venue, target, is_running, balance_usdt, detail, sqs_ok, sqs_detail,
            )

    async def get_heartbeat(self, venue: str, target: str) -> Optional[Dict[str, Any]]:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM node_heartbeats WHERE venue = $1 AND target = $2",
                venue, target,
            )
            return dict(row) if row else None

    async def get_all_heartbeats(self) -> List[Dict[str, Any]]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM node_heartbeats")
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Active trades (for edge-api's /active_trades) — derived from the
    # event log rather than in-memory process state, per MultiVenueTOD.md:
    # "Refactor /active_trades to query trade_events (deriving open trades
    # from Opened vs Closed/Cancelled) instead of reading in-memory state."
    # ------------------------------------------------------------------
    async def get_active_trades(self) -> List[Dict[str, Any]]:
        """
        Returns the latest 'Opened' event for every trade_id that has no
        subsequent terminal ('Closed' or 'Cancelled') event — i.e. every
        trade currently considered open, across both targets/venues.
        """
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT o.*
                FROM trade_events o
                WHERE o.event_type = 'Opened'
                AND NOT EXISTS (
                    SELECT 1 FROM trade_events terminal
                    WHERE terminal.trade_id = o.trade_id
                    AND terminal.event_type IN ('Closed', 'Cancelled')
                    AND terminal.occurred_at > o.occurred_at
                )
                ORDER BY o.occurred_at DESC
                """
            )
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Trades history (for edge-api's /trades_history) — one row per trade
    # (open, closed or cancelled) plus, optionally, its full event chain
    # (EntrySubmitted -> Opened -> Filled -> SLPlaced/TPPlaced -> SLHit/TPHit
    # -> Closed, or whatever subset actually happened).
    #
    # Trades are discovered from the FIRST event of each trade_id (not from
    # 'Opened'), so trades that never got that far — e.g. an entry order
    # denied before the venue accepted it — still show up in the history.
    # ------------------------------------------------------------------
    async def get_trades_history(
        self,
        limit: int = 50,
        offset: int = 0,
        target: Optional[str] = None,
        status: Optional[str] = None,        # 'Open' | 'Closed' | 'Cancelled'
        instrument: Optional[str] = None,
        trade_id: Optional[str] = None,
        include_events: bool = True,
        finished_from: Optional[datetime] = None,   # naive UTC, inclusive: terminal event at/after
        finished_to: Optional[datetime] = None,     # naive UTC, exclusive: terminal event before
        filled_only: bool = False,                  # only trades whose entry filled (applied BEFORE limit/offset)
    ) -> List[Dict[str, Any]]:
        """
        Returns trades newest-started first. Each row carries the trade's
        definition (side/size/ep/sl/tp), entry fill price + time, exit price,
        terminal reason, and `terminal_type` (None while still open). With
        include_events=True each row also has `events`: the whole chain in
        chronological order, including the `metadata` JSON of every event.
        """
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                WITH first_events AS (
                    SELECT DISTINCT ON (trade_id)
                        trade_id, target, instrument, side, size, ep, sl, tp,
                        occurred_at AS started_at
                    FROM trade_events
                    ORDER BY trade_id, occurred_at ASC, event_id ASC
                )
                SELECT
                    s.*,
                    f.fill_price AS entry_fill_price,
                    f.occurred_at AS filled_at,
                    t.event_type AS terminal_type,
                    t.close_reason, t.cancel_reason,
                    t.fill_price AS exit_price,
                    t.occurred_at AS finished_at
                FROM first_events s
                LEFT JOIN LATERAL (
                    SELECT fe.fill_price, fe.occurred_at
                    FROM trade_events fe
                    WHERE fe.trade_id = s.trade_id AND fe.event_type = 'Filled'
                    ORDER BY fe.occurred_at ASC, fe.event_id ASC
                    LIMIT 1
                ) f ON TRUE
                LEFT JOIN LATERAL (
                    SELECT te.event_type, te.close_reason, te.cancel_reason,
                           te.fill_price, te.occurred_at
                    FROM trade_events te
                    WHERE te.trade_id = s.trade_id
                    AND te.event_type IN ('Closed', 'Cancelled')
                    ORDER BY te.occurred_at ASC, te.event_id ASC
                    LIMIT 1
                ) t ON TRUE
                WHERE ($1::text IS NULL OR s.target = $1)
                AND ($2::text IS NULL OR COALESCE(t.event_type, 'Open') = $2)
                AND ($3::text IS NULL OR s.instrument = $3)
                AND ($4::text IS NULL OR s.trade_id = $4)
                AND ($7::timestamp IS NULL OR t.occurred_at >= $7)
                AND ($8::timestamp IS NULL OR t.occurred_at < $8)
                AND ($9::boolean IS NOT TRUE OR f.occurred_at IS NOT NULL)
                ORDER BY s.started_at DESC, s.trade_id DESC
                LIMIT $5 OFFSET $6
                """,
                target, status, instrument, trade_id, limit, offset,
                finished_from, finished_to, filled_only,
            )
            trades = [dict(r) for r in rows]

            if include_events and trades:
                event_rows = await conn.fetch(
                    """
                    SELECT event_id, trade_id, previous_event_id, event_type,
                           size, ep, sl, tp, fill_price, close_reason,
                           cancel_reason, metadata, occurred_at
                    FROM trade_events
                    WHERE trade_id = ANY($1::varchar[])
                    ORDER BY occurred_at ASC, event_id ASC
                    """,
                    [t["trade_id"] for t in trades],
                )
                by_trade: Dict[str, List[Dict[str, Any]]] = {}
                for er in event_rows:
                    ev = dict(er)
                    # asyncpg returns jsonb as a str unless a codec is registered
                    if isinstance(ev.get("metadata"), str):
                        ev["metadata"] = json.loads(ev["metadata"])
                    by_trade.setdefault(ev["trade_id"], []).append(ev)
                for t in trades:
                    t["events"] = by_trade.get(t["trade_id"], [])

            return trades

    # ------------------------------------------------------------------
    # Cancel requests — DB-based hand-off from edge-api.py (no AWS access)
    # to the node processes (which poll this table for their own target).
    # ------------------------------------------------------------------
    async def enqueue_cancel_request(
        self,
        trade_id: str,
        target: str,
        reason: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> int:
        async with self.pool.acquire() as conn:
            row_id = await conn.fetchval(
                """INSERT INTO cancel_requests (trade_id, target, reason, details)
                   VALUES ($1, $2, $3, $4::jsonb) RETURNING id""",
                trade_id, target, reason, json.dumps(details) if details else None,
            )
            return row_id

    async def get_active_trade_details(self, ticker: str, target: str) -> Optional[Dict[str, Any]]:
        """
        Same trade as get_active_trade_for_ticker (latest 'Opened' with no
        Closed/Cancelled after it) but with what a signal router needs to decide:
        {'trade_id', 'opened_at' (naive UTC), 'filled' (entry already filled?)}.
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                WITH latest_open AS (
                    SELECT trade_id, occurred_at
                    FROM trade_events
                    WHERE instrument = $1 AND event_type = 'Opened' AND target = $2
                    ORDER BY occurred_at DESC, event_id DESC
                    LIMIT 1
                )
                SELECT lo.trade_id,
                       lo.occurred_at AS opened_at,
                       EXISTS (
                           SELECT 1 FROM trade_events f
                           WHERE f.trade_id = lo.trade_id AND f.event_type = 'Filled'
                       ) AS filled
                FROM latest_open lo
                LEFT JOIN trade_events terminal
                    ON terminal.trade_id = lo.trade_id
                    AND terminal.event_type IN ('Closed', 'Cancelled')
                    AND terminal.occurred_at > lo.occurred_at
                WHERE terminal.event_id IS NULL
                """,
                ticker, target,
            )
            return dict(row) if row else None

    async def enqueue_signal_cancel(
        self,
        *,
        ticker: str,
        event_type: str,
        occurred_at: str,
        trade_id: str,
        target: str,
        reason: str,
        details: Optional[Dict[str, Any]] = None,
    ) -> Optional[int]:
        """
        Claim (ticker, event_type, occurred_at, target) AND enqueue the cancel
        request in ONE transaction, so a signal is acted on exactly once even if
        SQS delivers it twice or several consumers run, and a crash can never leave
        a claim without its request. Returns the request id, or None if this
        signal was already claimed for this target.
        """
        dt = datetime.fromisoformat(occurred_at.replace('Z', '+00:00')).replace(tzinfo=None)
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                claimed = await conn.fetchrow(
                    """INSERT INTO claimed_events (ticker, event_type, occurred_at, target)
                       VALUES ($1, $2, $3, $4)
                       ON CONFLICT DO NOTHING
                       RETURNING ticker""",
                    ticker, event_type, dt, target,
                )
                if claimed is None:
                    return None
                return await conn.fetchval(
                    """INSERT INTO cancel_requests (trade_id, target, reason, details)
                       VALUES ($1, $2, $3, $4::jsonb) RETURNING id""",
                    trade_id, target, reason, json.dumps(details or {}),
                )

    async def fetch_pending_cancel_requests(self, target: str) -> List[Dict[str, Any]]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT * FROM cancel_requests
                   WHERE target = $1 AND processed = FALSE
                   ORDER BY requested_at ASC""",
                target,
            )
            return [dict(r) for r in rows]

    async def mark_cancel_request_processed(self, request_id: int) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE cancel_requests
                   SET processed = TRUE, processed_at = CURRENT_TIMESTAMP
                   WHERE id = $1""",
                request_id,
            )

    # ------------------------------------------------------------------
    # Manual stop-loss updates — edge-api (POST /update_sl) -> sl_update_requests
    # -> the node of that target (common_tasks.sl_update_requests_loop).
    # ------------------------------------------------------------------
    async def get_sl_context(self, trade_id: str) -> Optional[Dict[str, Any]]:
        """What edge-api needs to validate a stop-loss update for one trade, or None if the
        trade_id is unknown: {trade_id, target, instrument, side, size, initial_sl, tp,
        entry_fill_price, filled, terminal_type (None while open), current_sl}.
        initial_sl is the SL the position was sized from (first event of the trade);
        current_sl is the SL now resting (the last SLMoved event, else initial_sl)."""
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                WITH first_event AS (
                    SELECT target, instrument, side, size, sl, tp
                    FROM trade_events WHERE trade_id = $1
                    ORDER BY occurred_at ASC, event_id ASC LIMIT 1
                )
                SELECT
                    fe.target, fe.instrument, fe.side, fe.size,
                    fe.sl AS initial_sl, fe.tp,
                    (SELECT f.fill_price FROM trade_events f
                      WHERE f.trade_id = $1 AND f.event_type = 'Filled'
                      ORDER BY f.occurred_at ASC, f.event_id ASC LIMIT 1) AS entry_fill_price,
                    EXISTS (SELECT 1 FROM trade_events f
                             WHERE f.trade_id = $1 AND f.event_type = 'Filled') AS filled,
                    (SELECT t.event_type FROM trade_events t
                      WHERE t.trade_id = $1 AND t.event_type IN ('Closed', 'Cancelled')
                      ORDER BY t.occurred_at ASC, t.event_id ASC LIMIT 1) AS terminal_type,
                    (SELECT (m.metadata->>'new_sl')::double precision FROM trade_events m
                      WHERE m.trade_id = $1 AND m.event_type = 'SLMoved'
                      ORDER BY m.occurred_at DESC, m.event_id DESC LIMIT 1) AS current_sl
                FROM first_event fe
                """,
                trade_id,
            )
        if row is None:
            return None
        d = dict(row)
        d["trade_id"] = trade_id
        if d["current_sl"] is None:
            d["current_sl"] = d["initial_sl"]
        return d

    async def enqueue_sl_update_request(
        self, trade_id: str, target: str, new_sl: float, source: str = "api"
    ) -> Optional[int]:
        """Queue a stop-loss move. Returns the request id, or None if this trade already has an
        unfinished request (pending/processing). An unfinished request older than 2 minutes is
        treated as dead (e.g. the node restarted mid-swap) and closed as 'failed' first."""
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE sl_update_requests
                   SET status = 'failed', message = 'expired without an answer from the node',
                       processed_at = CURRENT_TIMESTAMP
                   WHERE trade_id = $1 AND status IN ('pending', 'processing')
                     AND requested_at < CURRENT_TIMESTAMP - INTERVAL '2 minutes'""",
                trade_id,
            )
            try:
                return await conn.fetchval(
                    """INSERT INTO sl_update_requests (trade_id, target, new_sl, source)
                       VALUES ($1, $2, $3, $4) RETURNING id""",
                    trade_id, target, float(new_sl), source,
                )
            except asyncpg.UniqueViolationError:
                return None

    async def fetch_pending_sl_update_requests(self, target: str) -> List[Dict[str, Any]]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT * FROM sl_update_requests
                   WHERE target = $1 AND status = 'pending'
                   ORDER BY requested_at ASC""",
                target,
            )
            return [dict(r) for r in rows]

    async def mark_sl_update_request(
        self, request_id: int, status: str, message: Optional[str] = None,
        applied_sl: Optional[float] = None,
    ) -> None:
        """Record the node's answer. 'processing' only moves a still-'pending' row (so a fast
        final answer is never overwritten); final statuses stamp processed_at."""
        async with self.pool.acquire() as conn:
            if status == "processing":
                await conn.execute(
                    """UPDATE sl_update_requests SET status = 'processing', message = $2
                       WHERE id = $1 AND status = 'pending'""",
                    request_id, message,
                )
            else:
                await conn.execute(
                    """UPDATE sl_update_requests
                       SET status = $2, message = $3, applied_sl = $4, processed_at = CURRENT_TIMESTAMP
                       WHERE id = $1""",
                    request_id, status, message, applied_sl,
                )

    async def get_sl_update_request(self, request_id: int) -> Optional[Dict[str, Any]]:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM sl_update_requests WHERE id = $1", request_id)
            return dict(row) if row else None

    # ------------------------------------------------------------------
    # Tickers to scan — scanner_results_l1 (table owned by travis-scanner).
    # One row per scan (newest = highest id); `result` is a JSON array of
    # {"pair_name": "BTCUSDT", "pair_type": "filtered"|"newcomer"|...}.
    # edge-scanner (signals_db_async.get_target_pairs) watches the pairs of the
    # LATEST row, so POSTing a new row replaces the watched set.
    # ------------------------------------------------------------------
    async def get_scan_tickers(self) -> Optional[Dict[str, Any]]:
        """Latest scan as {scan_id, scanned_at, tickers:[{symbol, pair_type}]}, or None if none yet."""
        async with self.pool.acquire() as conn:
            try:
                row = await conn.fetchrow(
                    "SELECT id, result, timestamp FROM scanner_results_l1 ORDER BY id DESC LIMIT 1"
                )
            except asyncpg.UndefinedTableError:
                return None
        if row is None:
            return None
        result = row["result"]
        if isinstance(result, (str, bytes)):
            result = json.loads(result)
        tickers: List[Dict[str, str]] = []
        seen: set = set()
        for item in result or []:
            if not isinstance(item, dict):
                continue
            name = str(item.get("pair_name", "")).strip().upper()
            if name and name not in seen:
                seen.add(name)
                tickers.append({
                    "symbol": name,
                    "pair_type": str(item.get("pair_type", "")).lower(),
                    "color": item.get("color"),
                })
        return {"scan_id": row["id"], "scanned_at": row["timestamp"], "tickers": tickers}

    async def insert_scan_tickers(self, tickers: List[Dict[str, str]]) -> Dict[str, Any]:
        """Append a new scan row (becomes the latest one => the new watch list)."""
        payload = json.dumps([
            {"pair_name": t["symbol"], "pair_type": t["pair_type"], **({"color": t["color"]} if t.get("color") else {})}
            for t in tickers
        ])
        now = datetime.now()   # naive local time, same convention as travis' Scanner.py
        async with self.pool.acquire() as conn:
            row_id = await conn.fetchval(
                "INSERT INTO scanner_results_l1 (result, timestamp) VALUES ($1::jsonb, $2) RETURNING id",
                payload, now,
            )
        return {"scan_id": row_id, "scanned_at": now}

    # ------------------------------------------------------------------
    # Shutdown
    # ------------------------------------------------------------------
    async def close(self) -> None:
        await self.pool.close()
