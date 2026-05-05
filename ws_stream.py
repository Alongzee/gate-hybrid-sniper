"""
ws_stream.py — Gate.io Hybrid Sniper
WebSocket stream using official gate-ws SDK.
Duke, 2025 — Accra, Ghana.

Key facts:
  - Gate.io SDK callback fails silently with 100+ pairs
  - Max 50 pairs per subscription batch
  - Symbol format: BTC_USDT (underscore) — converted to BTCUSDT downstream
  - SDK sends result as dict (small sub) or list (larger sub) — both handled
  - Fields: currency_pair, highest_bid, lowest_ask
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Callable, List, Optional

from gate_ws import Configuration, Connection, WebSocketResponse
from gate_ws.spot import SpotOrderBookTickerChannel

from symbol_mapper import gate_to_binance_format

log = logging.getLogger("ws_stream")

PriceCallback = Callable[[str, float, float], None]  # (symbol_no_underscore, bid, ask)

BATCH_SIZE = 50   # Gate.io SDK safe batch limit


class GateStreamManager:
    """
    Manages Gate.io WebSocket price stream.
    Subscribes to USDT pairs in batches of 50.
    Converts Gate.io BTC_USDT format → BTCUSDT before calling back.
    """

    def __init__(self, symbols: List[str], callback: PriceCallback) -> None:
        """
        symbols:  Gate.io format list e.g. ["BTC_USDT", "ETH_USDT"]
        callback: fn(symbol: str, bid: float, ask: float)
                  symbol is Binance-compatible (no underscore): "BTCUSDT"
        """
        self.symbols  = symbols
        self.callback = callback
        self._tasks: List[asyncio.Task] = []
        self._conns:  List[Connection]  = []

    def _on_ticker(self, conn: Connection, response: WebSocketResponse) -> None:
        """
        SDK callback. Handles both dict and list result formats.
        Extracts highest_bid / lowest_ask and fires price callback.
        """
        try:
            result = response.result
            if result is None:
                return

            # SDK returns list for larger subscriptions, dict for small
            items = result if isinstance(result, list) else [result]

            for item in items:
                if not isinstance(item, dict):
                    continue
                gate_sym = item.get("s", item.get("currency_pair", ""))
                bid_str  = item.get("b", item.get("highest_bid", "0"))
                ask_str  = item.get("a", item.get("lowest_ask", "0"))

                if not gate_sym:
                    continue

                bid = float(bid_str) if bid_str else 0.0
                ask = float(ask_str) if ask_str else 0.0

                if bid > 0 and ask > 0:
                    # Convert BTC_USDT → BTCUSDT before callback
                    symbol = gate_to_binance_format(gate_sym)
                    self.callback(symbol, bid, ask)

        except (KeyError, ValueError, TypeError, AttributeError) as e:
            log.debug(f"Ticker parse error: {e}")

    async def start(self) -> None:
        """
        Starts WebSocket streams in batches of BATCH_SIZE.
        Each batch gets its own Connection to avoid SDK callback failure.
        """
        batches = [
            self.symbols[i:i + BATCH_SIZE]
            for i in range(0, len(self.symbols), BATCH_SIZE)
        ]

        log.info(
            f"[GateStream] Starting {len(batches)} batch(es) | "
            f"{len(self.symbols)} total symbols"
        )

        for i, batch in enumerate(batches):
            conn = Connection(Configuration())
            channel = SpotOrderBookTickerChannel(conn, self._on_ticker)
            channel.subscribe(batch)
            task = asyncio.create_task(conn.run(), name=f"gate_ws_batch_{i}")
            self._tasks.append(task)
            self._conns.append(conn)
            log.info(f"[GateStream] Batch {i+1}/{len(batches)} | {len(batch)} pairs subscribed")

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._conns.clear()
        log.info("[GateStream] Stopped.")

    @property
    def pair_count(self) -> int:
        return len(self.symbols)

    @property
    def is_running(self) -> bool:
        return any(not t.done() for t in self._tasks)
