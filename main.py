"""
main.py — Gate.io Hybrid Sniper
Entry point. Runs two-leg indirect conversion observation.
Duke, 2025 — Accra, Ghana.

Run: python3 main.py
Screen: screen -dmS gate python3 main.py

After 7 days compare:
  ~/gate-hybrid-sniper/gate_gaps.db  (this bot)
  ~/hybrid-sniper-phase1/hybrid_sniper.db  (Binance bot)
"""

import asyncio
import logging
import os
import signal
import time

from symbol_mapper  import fetch_pairs, get_usdt_pairs, TAKER_FEE
from ws_stream      import GateStreamManager
from indirect_engine import IndirectEngine, PriceBook
from observation    import init_db, log_scan, get_stats

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("main")

CAPITAL_USDT  = float(os.environ.get("CAPITAL_USDT", "10.0"))
SCAN_INTERVAL = 0.05   # 50ms

# ── SHUTDOWN ──────────────────────────────────────────────────────────────────
shutdown_event = asyncio.Event()

def _handle_shutdown(signum, frame):
    logger.info("Shutdown signal received.")
    shutdown_event.set()

signal.signal(signal.SIGTERM, _handle_shutdown)
signal.signal(signal.SIGINT,  _handle_shutdown)

# ── SCAN HANDLER ──────────────────────────────────────────────────────────────
def make_handler(db_conn):
    scan_count  = [0]
    gap_count   = [0]
    last_log    = [time.time()]

    def on_scan(scan):
        scan_count[0] += 1
        if scan.best_indirect and scan.best_indirect.would_execute:
            gap_count[0] += 1
            r = scan.best_indirect
            logger.info(
                f"💰 GAP #{gap_count[0]} | {scan.direction} via {r.intermediary} | "
                f"spread={r.net_spread_pct:+.4f}% | "
                f"profit=${r.profit_usdt:.4f}"
            )
        log_scan(db_conn, scan)

        # Heartbeat every 60s
        if time.time() - last_log[0] > 60:
            stats = get_stats(db_conn)
            logger.info(
                f"💓 Heartbeat | coverage={scan.timestamp:.0f} | "
                f"scans={scan_count[0]} | gaps={gap_count[0]} | "
                f"db_total={stats.get('total_scans', 0)}"
            )
            last_log[0] = time.time()

    return on_scan

# ── SCANNER LOOP ──────────────────────────────────────────────────────────────
async def run_scanner(engine: IndirectEngine, on_scan) -> None:
    engine.on_opportunity(on_scan)
    while True:
        try:
            engine.scan(time.time())
        except Exception as e:
            logger.error(f"[Scanner] Error: {e}")
        await asyncio.sleep(SCAN_INTERVAL)

# ── CONNECTIVITY CHECK ────────────────────────────────────────────────────────
async def check_connectivity() -> bool:
    import httpx
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            r = await client.get("https://api.gateio.ws/api/v4/spot/currency_pairs?limit=1")
            if r.status_code == 200:
                logger.info("✅ Gate.io REST API reachable")
                return True
    except Exception as e:
        logger.error(f"Gate.io unreachable: {e}")
    return False

# ── MAIN ──────────────────────────────────────────────────────────────────────
async def main() -> None:
    logger.info("=" * 55)
    logger.info("  GATE.IO HYBRID SNIPER — Phase 1 Observer")
    logger.info(f"  Fee per leg : {TAKER_FEE*100:.2f}% (cycle: {TAKER_FEE*2*100:.2f}%)")
    logger.info(f"  Capital     : ${CAPITAL_USDT} USDT")
    logger.info(f"  Scan rate   : {SCAN_INTERVAL*1000:.0f}ms")
    logger.info(f"  Mode        : Observation only (no execution)")
    logger.info("=" * 55)

    # Check connectivity
    if not await check_connectivity():
        logger.error("Cannot reach Gate.io. Exiting.")
        return

    # Fetch pairs dynamically
    logger.info("Fetching USDT pairs from Gate.io REST API...")
    pairs = await fetch_pairs()
    logger.info(f"Pairs to stream: {len(pairs)}")

    # Init database
    db_conn = init_db()

    # Init engine
    book   = PriceBook()
    engine = IndirectEngine(book, capital_usdt=CAPITAL_USDT)

    # Price callback
    def on_price(symbol: str, bid: float, ask: float) -> None:
        book.update(symbol, bid, ask, time.time())

    # Start WebSocket
    stream = GateStreamManager(pairs, on_price)
    await stream.start()
    logger.info(f"WebSocket started | {stream.pair_count} pairs | {len(pairs)//50 + 1} batch(es)")

    # Wait for PriceBook to fill
    logger.info("Waiting 5s for PriceBook to fill...")
    await asyncio.sleep(5)
    logger.info(f"PriceBook coverage: {book.coverage()} symbols")

    # Start scanner
    handler = make_handler(db_conn)
    tasks = [
        asyncio.create_task(run_scanner(engine, handler), name="scanner"),
        asyncio.create_task(shutdown_event.wait(),        name="shutdown"),
    ]

    logger.info("168h observation window started. Watching for indirect gaps...")

    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)

    for task in done:
        if task.get_name() != "shutdown":
            exc = task.exception() if not task.cancelled() else None
            if exc:
                logger.error(f"Task '{task.get_name()}' crashed: {exc}")

    await stream.stop()
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)

    if db_conn:
        final = get_stats(db_conn)
        logger.info(f"Final stats: {final}")
        db_conn.close()

    logger.info("Gate.io observer stopped.")

if __name__ == "__main__":
    asyncio.run(main())
