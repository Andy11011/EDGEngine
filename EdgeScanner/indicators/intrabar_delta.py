"""Per-bar volume delta from 1-minute Binance candles (what Pine's ta.requestVolumeDelta("1", ...) gives a bar).

Shared by EdgeDesk (edge_feed.py) and the scanner (EDGEScanner.py) so the Z-Score Volume indicator is
computed from exactly the same numbers in both. Standard library only.

Each 1-minute candle's whole volume counts as buying when it closed above its open and as selling when it
closed below. A doji follows its close vs the previous 1m close, and if that is equal too, the previous
direction. One extra candle before the first bar seeds that tie rule. The bar's delta is the sum over the
1-minute candles that open inside it. Minutes without any trade have no candle on Binance and count as 0.
"""

from __future__ import annotations

import json
import urllib.parse
import urllib.request
from typing import Callable, Optional

HOSTS = ("https://api.binance.com", "https://data-api.binance.vision")
PAGE = 1000                         # Binance max klines per request
MINUTE_MS = 60_000


def supports(bar_ms: int) -> bool:
    """True if bars of this length start on a multiple of their length (epoch aligned), so that 1-minute
    candles can be bucketed into them. Covers 3m ... 12h and 1d; 1w and 3d are not aligned."""
    minutes, rest = divmod(bar_ms, MINUTE_MS)
    return rest == 0 and minutes > 1 and (1440 % minutes == 0 or minutes == 1440)


def _http_get(path: str, params: dict) -> list:
    qs = urllib.parse.urlencode(params)
    last: Optional[Exception] = None
    for host in HOSTS:
        try:
            with urllib.request.urlopen(f"{host}{path}?{qs}", timeout=15) as r:
                return json.loads(r.read())
        except Exception as e:                      # try the next host
            last = e
    raise RuntimeError(f"Binance request failed ({last})")


def fetch_1m(symbol: str, start_ms: int, end_ms: int, get: Optional[Callable] = None) -> list:
    """1-minute klines whose open time is in [start_ms, end_ms], oldest first (blocking)."""
    get = get or _http_get
    rows: list = []
    while True:
        page = get("/api/v3/klines", {"symbol": symbol, "interval": "1m", "startTime": start_ms,
                                      "endTime": end_ms, "limit": PAGE})
        rows += page
        if len(page) < PAGE:
            return rows
        start_ms = int(page[-1][0]) + 1


def sum_deltas(rows: list, first_open_ms: int, bar_ms: int) -> dict[int, float]:
    """{bar_open_ms: delta} from 1m klines (oldest first). Candles opening before first_open_ms are only
    used to seed the doji rule and are not counted."""
    out: dict[int, float] = {}
    prev_close: Optional[float] = None
    prev_dir = 0
    for r in rows:
        t, o, c, v = int(r[0]), float(r[1]), float(r[4]), float(r[5])
        if c > o:
            d = 1
        elif c < o:
            d = -1
        elif prev_close is not None and c > prev_close:
            d = 1
        elif prev_close is not None and c < prev_close:
            d = -1
        else:
            d = prev_dir
        prev_close, prev_dir = c, d
        if t < first_open_ms:
            continue
        bucket = t // bar_ms * bar_ms
        out[bucket] = out.get(bucket, 0.0) + d * v
    return out


def intrabar_deltas(symbol: str, first_open_ms: int, last_open_ms: int, bar_ms: int,
                    get: Optional[Callable] = None) -> dict[int, float]:
    """Delta of every bar opening in [first_open_ms, last_open_ms] (both bar-aligned). Bars with no 1m data
    are missing from the result. Blocking: call it from a thread inside async code."""
    rows = fetch_1m(symbol, first_open_ms - MINUTE_MS, last_open_ms + bar_ms - 1, get)
    return sum_deltas(rows, first_open_ms, bar_ms)
