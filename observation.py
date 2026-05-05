"""
observation.py — Gate.io Hybrid Sniper
SQLite logging and observation tracking.
Duke, 2025 — Accra, Ghana.

Logs to ~/gate-hybrid-sniper/gate_gaps.db
Table: indirect_scans
After 168h: compare with hybrid_sniper.db from Binance bot.
"""

import sqlite3
import time
import logging
import os
from typing import Optional

from indirect_engine import ScanResult

log = logging.getLogger("observation")

DB_PATH = os.path.expanduser("~/gate-hybrid-sniper/gate_gaps.db")

# ── DATABASE ──────────────────────────────────────────────────────────────────

def init_db() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS indirect_scans (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp       INTEGER,
            exchange        TEXT DEFAULT 'gateio',
            direction       TEXT,
            target          TEXT,
            intermediary    TEXT,
            net_spread_pct  REAL,
            direct_rate     REAL,
            indirect_rate   REAL,
            spread_per_leg  REAL,
            depth_score     TEXT,
            would_execute   INTEGER,
            taker_fee_pct   REAL
        )
    """)
    conn.commit()
    log.info(f"Database ready: {DB_PATH}")
    return conn

def log_scan(conn: sqlite3.Connection, scan: ScanResult) -> None:
    """Logs every scan result to SQLite."""
    if conn is None or scan.best_indirect is None:
        return
    try:
        r = scan.best_indirect
        conn.execute(
            "INSERT INTO indirect_scans VALUES (NULL,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                int(time.time() * 1000),
                "gateio",
                r.direction,
                r.target,
                r.intermediary,
                r.net_spread_pct,
                r.direct_rate,
                r.indirect_rate,
                r.spread_per_leg,
                r.depth_score,
                1 if r.would_execute else 0,
                0.09,  # Gate.io taker fee %
            )
        )
        conn.commit()
    except Exception as e:
        log.error(f"DB write error: {e}")

# ── STATS ─────────────────────────────────────────────────────────────────────

def get_stats(conn: sqlite3.Connection) -> dict:
    """Returns summary statistics from the database."""
    try:
        total = conn.execute("SELECT COUNT(*) FROM indirect_scans").fetchone()[0]
        profitable = conn.execute(
            "SELECT COUNT(*) FROM indirect_scans WHERE would_execute=1"
        ).fetchone()[0]
        best = conn.execute(
            "SELECT MAX(net_spread_pct), intermediary FROM indirect_scans"
        ).fetchone()
        return {
            "total_scans":   total,
            "profitable":    profitable,
            "best_spread":   best[0] if best else 0,
            "best_via":      best[1] if best else "none",
        }
    except Exception as e:
        log.error(f"Stats error: {e}")
        return {}
