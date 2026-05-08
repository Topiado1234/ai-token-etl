"""
AI Token Market Tracker — End-to-End ETL Pipeline
 
Extracts AI-category cryptocurrency market data from the CoinGecko API,
transforms it with pandas, and loads it into a local SQLite database
where each run appends a new timestamped snapshot.
 
Run:    python pipeline.py
Output: data/ai_tokens.db (SQLite database, grows over time)
"""
 
from __future__ import annotations
 
import logging
import os
from datetime import datetime, timezone
 
import pandas as pd
import requests
from sqlalchemy import create_engine, text
 
# ============================================================
# CONFIGURATION
# ============================================================
 
COINGECKO_URL = "https://api.coingecko.com/api/v3/coins/markets"
CATEGORY = "artificial-intelligence"
DB_PATH = "data/ai_tokens.db"
TABLE_NAME = "ai_token_snapshots"
 
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)
 
 
# ============================================================
# 1. EXTRACT
# ============================================================
 
def extract() -> list[dict]:
    """Fetch AI-category tokens from CoinGecko's /coins/markets endpoint.
 
    Returns a list of dicts — one per token — with prices, market caps,
    volumes, and 24h-change metrics.
    """
    params = {
        "vs_currency": "usd",
        "category": CATEGORY,
        "order": "market_cap_desc",
        "per_page": 100,
        "page": 1,
        "sparkline": "false",
        "price_change_percentage": "24h",
    }
    headers = {"accept": "application/json", "user-agent": "ai-token-etl/1.0"}
 
    log.info("EXTRACT  | calling CoinGecko (category=%s)", CATEGORY)
    response = requests.get(COINGECKO_URL, params=params, headers=headers, timeout=30)
    response.raise_for_status()
    data = response.json()
    log.info("EXTRACT  | received %d tokens", len(data))
    return data
 
 
# ============================================================
# 2. TRANSFORM
# ============================================================
 
def transform(raw_data: list[dict]) -> pd.DataFrame:
    """Clean, type-cast, and enrich the raw API payload."""
    if not raw_data:
        raise ValueError("No data returned from API — cannot transform empty payload.")
 
    df = pd.DataFrame(raw_data)
 
    # 2a — keep only the columns we care about
    keep = [
        "id", "symbol", "name",
        "current_price", "market_cap", "market_cap_rank",
        "total_volume", "high_24h", "low_24h",
        "price_change_24h", "price_change_percentage_24h",
        "market_cap_change_percentage_24h",
        "circulating_supply", "total_supply", "max_supply",
        "ath", "ath_change_percentage",
        "atl", "atl_change_percentage",
        "last_updated",
    ]
    df = df[[c for c in keep if c in df.columns]].copy()
 
    # 2b — type fixes
    df["last_updated"] = pd.to_datetime(df["last_updated"], errors="coerce", utc=True)
    numeric_cols = [c for c in df.columns if c not in ("id", "symbol", "name", "last_updated")]
    df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors="coerce")
 
    # 2c — derived metrics (these are *insights*, not raw API fields)
    df["volatility_24h_pct"] = (
        (df["high_24h"] - df["low_24h"]) / df["low_24h"] * 100
    ).round(2)
    df["supply_utilization_pct"] = (
        df["circulating_supply"] / df["max_supply"] * 100
    ).round(2)
    df["pct_off_ath"] = df["ath_change_percentage"].round(2)
 
    # 2d — symbol uppercase (industry standard)
    df["symbol"] = df["symbol"].str.upper()
 
    # 2e — append the snapshot timestamp (this is what makes it a time series)
    df["snapshot_at"] = datetime.now(tz=timezone.utc)
 
    log.info("TRANSFORM| cleaned + enriched: %d rows × %d cols", df.shape[0], df.shape[1])
    return df
 
 
# ============================================================
# 3. LOAD
# ============================================================
 
def load(df: pd.DataFrame):
    """Append the snapshot to SQLite. Creates the DB and table on first run."""
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    engine = create_engine(f"sqlite:///{DB_PATH}")
 
    df.to_sql(TABLE_NAME, engine, if_exists="append", index=False)
 
    with engine.connect() as conn:
        total_rows = conn.execute(text(f"SELECT COUNT(*) FROM {TABLE_NAME}")).scalar()
        snapshots = conn.execute(
            text(f"SELECT COUNT(DISTINCT snapshot_at) FROM {TABLE_NAME}")
        ).scalar()
    log.info(
        "LOAD     | wrote %d rows -> %s::%s (total: %s rows, %s snapshots)",
        len(df), DB_PATH, TABLE_NAME, total_rows, snapshots,
    )
    return engine
 
 
# ============================================================
# 4. ANALYZE — sample queries to prove the pipeline produced useful data
# ============================================================
 
def analyze(engine):
    """Run sample SQL queries against the latest snapshot."""
    latest_snapshot_sql = (
        f"SELECT MAX(snapshot_at) FROM {TABLE_NAME}"
    )
    with engine.connect() as conn:
        latest = conn.execute(text(latest_snapshot_sql)).scalar()
    log.info("ANALYZE  | querying snapshot @ %s", latest)
 
    queries = {
        "Top 10 AI tokens by market cap": f"""
            SELECT name, symbol,
                   printf('$%.2f', current_price)        AS price,
                   printf('$%.0fM', market_cap / 1e6)    AS market_cap,
                   printf('%+.2f%%', price_change_percentage_24h) AS change_24h
            FROM {TABLE_NAME}
            WHERE snapshot_at = (SELECT MAX(snapshot_at) FROM {TABLE_NAME})
            ORDER BY market_cap DESC
            LIMIT 10
        """,
        "Top 5 24-hour gainers": f"""
            SELECT name, symbol,
                   printf('%+.2f%%', price_change_percentage_24h) AS change_24h,
                   printf('$%.4f', current_price)                 AS price
            FROM {TABLE_NAME}
            WHERE snapshot_at = (SELECT MAX(snapshot_at) FROM {TABLE_NAME})
              AND price_change_percentage_24h IS NOT NULL
            ORDER BY price_change_percentage_24h DESC
            LIMIT 5
        """,
        "Top 5 24-hour losers": f"""
            SELECT name, symbol,
                   printf('%+.2f%%', price_change_percentage_24h) AS change_24h,
                   printf('$%.4f', current_price)                 AS price
            FROM {TABLE_NAME}
            WHERE snapshot_at = (SELECT MAX(snapshot_at) FROM {TABLE_NAME})
              AND price_change_percentage_24h IS NOT NULL
            ORDER BY price_change_percentage_24h ASC
            LIMIT 5
        """,
        "Top 5 most volatile (24h high/low spread)": f"""
            SELECT name, symbol,
                   printf('%.2f%%', volatility_24h_pct) AS vol_24h
            FROM {TABLE_NAME}
            WHERE snapshot_at = (SELECT MAX(snapshot_at) FROM {TABLE_NAME})
              AND volatility_24h_pct IS NOT NULL
            ORDER BY volatility_24h_pct DESC
            LIMIT 5
        """,
    }
 
    for title, sql in queries.items():
        print(f"\n=== {title} ===")
        print(pd.read_sql(sql, engine).to_string(index=False))
 
 
# ============================================================
# ORCHESTRATOR
# ============================================================
 
def main():
    log.info("==== AI Token Market Tracker | pipeline starting ====")
    raw = extract()
    df = transform(raw)
    engine = load(df)
    analyze(engine)
    log.info("==== pipeline complete ====")
 
 
if __name__ == "__main__":
    main()