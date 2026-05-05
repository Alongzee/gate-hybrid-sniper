"""
symbol_mapper.py — Gate.io Hybrid Sniper
Fetches USDT pairs dynamically from Gate.io REST API.
Falls back to hardcoded list if REST is unavailable.
Duke, 2025 — Accra, Ghana.

Gate.io taker fee: 0.09% per leg = 0.18% cycle cost
(vs Binance 0.10% x 2 = 0.20%)
"""

from __future__ import annotations
import logging
from typing import List, Set

log = logging.getLogger("symbol_mapper")

# ── FEE CONFIG ────────────────────────────────────────────────────────────────
TAKER_FEE  = 0.0009   # 0.09% Gate.io taker
EXCHANGE   = "gateio"

# ── STABLECOINS (excluded from intermediary routes) ───────────────────────────
STABLECOINS: Set[str] = {
    "USDT", "USDC", "BUSD", "DAI", "TUSD", "USDP",
    "USDD", "FRAX", "LUSD", "GUSD", "UST",
}

# ── TIERED INTERMEDIARIES (fallback if REST is down) ─────────────────────────
INTERMEDIARIES_T1 = ["ETH", "BNB"]
INTERMEDIARIES_T2 = ["SOL", "XRP"]
INTERMEDIARIES_T3 = ["LTC", "ADA", "DOGE", "LINK"]
INTERMEDIARIES: List[str] = INTERMEDIARIES_T1 + INTERMEDIARIES_T2 + INTERMEDIARIES_T3

# ── CACHED PAIR LIST (filled by fetch_pairs()) ───────────────────────────────
_usdt_pairs: List[str] = []   # Gate.io format: "BTC_USDT"

# ── REST FETCH ────────────────────────────────────────────────────────────────
async def fetch_pairs() -> List[str]:
    """
    Fetches all spot USDT pairs from Gate.io REST API.
    Filters out stablecoin-to-stablecoin pairs.
    Returns list in Gate.io format: ["BTC_USDT", "ETH_USDT", ...]
    Caps at 50 pairs (WebSocket batch limit).
    """
    global _usdt_pairs
    import httpx
    url = "https://api.gateio.ws/api/v4/spot/currency_pairs"
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(url)
            resp.raise_for_status()
            data = resp.json()

        pairs = []
        for item in data:
            pair_id = item.get("id", "")
            if not pair_id.endswith("_USDT"):
                continue
            base = pair_id.replace("_USDT", "")
            if base in STABLECOINS:
                continue
            if item.get("trade_status") != "tradable":
                continue
            pairs.append(pair_id)

        # Sort by volume/rank — Gate.io returns pairs in rough volume order
        # Cap at 50 for WebSocket batch limit
        _usdt_pairs = pairs[:50]
        log.info(f"Fetched {len(_usdt_pairs)} USDT pairs from Gate.io REST")
        return _usdt_pairs

    except Exception as e:
        log.warning(f"REST fetch failed: {e} — using fallback list")
        _usdt_pairs = _build_fallback_pairs()
        return _usdt_pairs

def _build_fallback_pairs() -> List[str]:
    """Hardcoded fallback if REST API is down."""
    bases = [
        "BTC", "ETH", "BNB", "SOL", "XRP", "ADA", "DOGE",
        "AVAX", "MATIC", "DOT", "LINK", "LTC", "ATOM", "NEAR",
        "APT", "ARB", "OP", "INJ", "SUI",
    ]
    return [f"{b}_USDT" for b in bases]

def get_usdt_pairs() -> List[str]:
    """Returns cached pair list (Gate.io format)."""
    return _usdt_pairs if _usdt_pairs else _build_fallback_pairs()

def get_intermediary_tier(coin: str) -> int:
    if coin in INTERMEDIARIES_T1: return 1
    if coin in INTERMEDIARIES_T2: return 2
    if coin in INTERMEDIARIES_T3: return 3
    return 0

def gate_to_binance_format(gate_symbol: str) -> str:
    """Convert Gate.io BTC_USDT → BTCUSDT (Binance-compatible, no underscore)."""
    return gate_symbol.replace("_", "")

def binance_to_gate_format(symbol: str) -> str:
    """
    Convert BTCUSDT → BTC_USDT.
    Tries all known quote currencies.
    """
    for quote in ["USDT", "BTC", "ETH", "BNB"]:
        if symbol.endswith(quote):
            base = symbol[:-len(quote)]
            return f"{base}_{quote}"
    return symbol
