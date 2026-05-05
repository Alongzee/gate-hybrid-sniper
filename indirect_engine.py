"""
indirect_engine.py — Gate.io Hybrid Sniper
Two-leg indirect conversion engine.
Exchange-agnostic — reads from PriceBook, doesn't know it's Gate.io.
Duke, 2025 — Accra, Ghana.

Math (same as Binance version):
  Direct USDT→target:   (1/ask_target_usdt) * (1-fee)
  Indirect via X:       (1/ask_x_usdt) * (1-fee) * bid_x_target * (1-fee)
  net_spread_pct = ((indirect / direct) - 1.0) * 100
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

from symbol_mapper import TAKER_FEE, STABLECOINS

log = logging.getLogger("indirect_engine")

PRICE_STALE_SEC = 3.0

# ── PRICE BOOK ────────────────────────────────────────────────────────────────

class PriceBook:
    """
    Stores best bid/ask keyed by Binance-format symbol (no underscore).
    e.g. book["BTCUSDT"] = (bid, ask, timestamp)
    """

    def __init__(self) -> None:
        self._book: Dict[str, Tuple[float, float, float]] = {}

    def update(self, symbol: str, bid: float, ask: float, ts: float) -> None:
        if bid > 0 and ask > 0:
            self._book[symbol] = (bid, ask, ts)

    def _get(self, symbol: str) -> Optional[Tuple[float, float, float]]:
        entry = self._book.get(symbol)
        if entry is None:
            return None
        if time.time() - entry[2] > PRICE_STALE_SEC:
            return None
        return entry

    def bid(self, symbol: str) -> Optional[float]:
        e = self._get(symbol)
        return e[0] if e else None

    def ask(self, symbol: str) -> Optional[float]:
        e = self._get(symbol)
        return e[1] if e else None

    def coverage(self) -> int:
        return len(self._book)

    def get_all_symbols(self) -> List[str]:
        return list(self._book.keys())

# ── DATA STRUCTURES ───────────────────────────────────────────────────────────

@dataclass
class RouteResult:
    intermediary:   str     # "" = direct
    target:         str     # e.g. "BTC"
    direction:      str     # "usdt_to_target" | "target_to_usdt"
    net_spread_pct: float   # positive = indirect beats direct
    direct_rate:    float
    indirect_rate:  float
    would_execute:  bool
    depth_score:    str     # "high" / "medium" / "low"
    spread_per_leg: float
    timestamp:      float

    @property
    def profit_usdt(self) -> float:
        return 5.0 * self.net_spread_pct / 100

@dataclass
class ScanResult:
    target:         str
    direction:      str
    best_indirect:  Optional[RouteResult]
    all_routes:     List[RouteResult]
    timestamp:      float

    @property
    def has_opportunity(self) -> bool:
        return self.best_indirect is not None and self.best_indirect.would_execute

# ── INDIRECT ENGINE ───────────────────────────────────────────────────────────

class IndirectEngine:
    """
    Every scan:
      1. Builds route matrix from live PriceBook symbols
      2. For each target (BTC), evaluates direct vs all indirect routes
      3. Fires callbacks with every ScanResult
    """

    def __init__(self, book: PriceBook, capital_usdt: float = 10.0) -> None:
        self.book          = book
        self.capital_usdt  = capital_usdt
        self._callbacks:   List[Callable] = []

    def on_opportunity(self, cb: Callable) -> None:
        self._callbacks.append(cb)

    def _build_matrix(self) -> Dict[str, List[str]]:
        """
        Scans PriceBook for all symbols ending in USDT.
        Builds: {target: [intermediary, ...]} where target/intermediary
        pairs both have USDT and cross pairs available.
        Primary target is BTC. Intermediaries are any non-stablecoin USDT coin.
        """
        symbols = self.book.get_all_symbols()
        usdt_coins = set()
        for sym in symbols:
            if sym.endswith("USDT"):
                base = sym[:-4]
                if base not in STABLECOINS and base:
                    usdt_coins.add(base)

        # Primary target: BTC
        targets = ["BTC"] if "BTC" in usdt_coins else []

        matrix: Dict[str, List[str]] = {}
        for target in targets:
            intermediaries = []
            for coin in usdt_coins:
                if coin == target:
                    continue
                # Check if cross pair exists: coin/target or target/coin
                cross1 = f"{coin}{target}"   # e.g. ETHBTC
                cross2 = f"{target}{coin}"   # e.g. BTCETH (rare)
                if self.book.bid(cross1) or self.book.bid(cross2):
                    intermediaries.append(coin)
            matrix[target] = intermediaries

        return matrix

    def _eval_usdt_to_target(
        self, target: str, intermediary: str, ts: float
    ) -> Optional[RouteResult]:
        """
        Direct:   USDT → target  via target/USDT ask
        Indirect: USDT → X → target via X/USDT ask then X/target bid
        """
        # Direct rate
        ask_direct = self.book.ask(f"{target}USDT")
        if ask_direct is None:
            return None
        direct_rate = (1.0 / ask_direct) * (1.0 - TAKER_FEE)

        # Indirect rate
        ask_xusdt = self.book.ask(f"{intermediary}USDT")
        # Try coin/target then target/coin
        bid_cross = self.book.bid(f"{intermediary}{target}")
        if ask_xusdt is None or bid_cross is None:
            return None

        indirect_rate = (
            (1.0 / ask_xusdt) * (1.0 - TAKER_FEE) *
            bid_cross * (1.0 - TAKER_FEE)
        )

        net_spread_pct = ((indirect_rate / direct_rate) - 1.0) * 100

        # Spread per leg
        bid_xusdt  = self.book.bid(f"{intermediary}USDT") or ask_xusdt
        ask_cross  = self.book.ask(f"{intermediary}{target}") or bid_cross
        spread1 = (ask_xusdt - bid_xusdt) / ask_xusdt * 100 if ask_xusdt > 0 else 0
        spread2 = (ask_cross - bid_cross)  / ask_cross  * 100 if ask_cross  > 0 else 0

        from symbol_mapper import get_intermediary_tier
        tier = get_intermediary_tier(intermediary)
        depth = "high" if tier == 1 else "medium" if tier == 2 else "low"

        return RouteResult(
            intermediary=intermediary,
            target=target,
            direction="usdt_to_target",
            net_spread_pct=round(net_spread_pct, 6),
            direct_rate=direct_rate,
            indirect_rate=indirect_rate,
            would_execute=net_spread_pct > 0,
            depth_score=depth,
            spread_per_leg=round((spread1 + spread2) / 2, 6),
            timestamp=ts,
        )

    def _eval_target_to_usdt(
        self, target: str, intermediary: str, ts: float
    ) -> Optional[RouteResult]:
        """
        Direct:   target → USDT  via target/USDT bid
        Indirect: target → X → USDT via target/X ask then X/USDT bid
        """
        # Direct rate
        bid_direct = self.book.bid(f"{target}USDT")
        if bid_direct is None:
            return None
        direct_rate = bid_direct * (1.0 - TAKER_FEE)

        # Indirect: sell target for X, then sell X for USDT
        ask_cross = self.book.ask(f"{intermediary}{target}")
        bid_xusdt = self.book.bid(f"{intermediary}USDT")
        if ask_cross is None or bid_xusdt is None:
            return None

        indirect_rate = (
            (1.0 / ask_cross) * (1.0 - TAKER_FEE) *
            bid_xusdt * (1.0 - TAKER_FEE)
        )

        net_spread_pct = ((indirect_rate / direct_rate) - 1.0) * 100

        bid_cross  = self.book.bid(f"{intermediary}{target}") or ask_cross
        ask_xusdt  = self.book.ask(f"{intermediary}USDT") or bid_xusdt
        spread1 = (ask_cross  - bid_cross)  / ask_cross  * 100 if ask_cross  > 0 else 0
        spread2 = (ask_xusdt  - bid_xusdt)  / ask_xusdt  * 100 if ask_xusdt  > 0 else 0

        from symbol_mapper import get_intermediary_tier
        tier = get_intermediary_tier(intermediary)
        depth = "high" if tier == 1 else "medium" if tier == 2 else "low"

        return RouteResult(
            intermediary=intermediary,
            target=target,
            direction="target_to_usdt",
            net_spread_pct=round(net_spread_pct, 6),
            direct_rate=direct_rate,
            indirect_rate=indirect_rate,
            would_execute=net_spread_pct > 0,
            depth_score=depth,
            spread_per_leg=round((spread1 + spread2) / 2, 6),
            timestamp=ts,
        )

    def scan(self, ts: float) -> List[ScanResult]:
        """Full scan. Fires callbacks for every result."""
        matrix = self._build_matrix()
        results: List[ScanResult] = []

        for target, intermediaries in matrix.items():
            for direction in ("usdt_to_target", "target_to_usdt"):
                all_routes: List[RouteResult] = []

                for x in intermediaries:
                    if direction == "usdt_to_target":
                        r = self._eval_usdt_to_target(target, x, ts)
                    else:
                        r = self._eval_target_to_usdt(target, x, ts)
                    if r is not None:
                        all_routes.append(r)

                if not all_routes:
                    continue

                best = max(all_routes, key=lambda r: r.net_spread_pct)

                scan = ScanResult(
                    target=target,
                    direction=direction,
                    best_indirect=best,
                    all_routes=all_routes,
                    timestamp=ts,
                )
                results.append(scan)

                for cb in self._callbacks:
                    cb(scan)

        return results

    def stats(self) -> dict:
        matrix = self._build_matrix()
        return {
            "coverage": self.book.coverage(),
            "targets": list(matrix.keys()),
            "intermediaries": {t: len(v) for t, v in matrix.items()},
        }
