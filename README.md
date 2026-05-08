# AI Token Market Tracker — End-to-End ETL Pipeline

A production-style **Extract → Transform → Load** pipeline written in Python that pulls live market data for ~100 AI-themed cryptocurrencies from the public **CoinGecko API**, enriches it with derived metrics in **pandas**, and persists each run as a timestamped snapshot in a **SQLite** database.

Each run appends a new snapshot, so over time the database becomes a time-series of the AI cryptocurrency market — ready for analysis, dashboards, or downstream forecasting models.

---

## Why this project

The AI token category is one of the fastest-growing segments of the cryptocurrency market in 2026. This pipeline demonstrates the full data engineering lifecycle on a real, evolving dataset:

- **Extract** — REST API consumption with `requests`, JSON parsing, error handling
- **Transform** — pandas: schema selection, type coercion, derived metrics, time-series enrichment
- **Load** — SQLite via SQLAlchemy with append-only schema for historical tracking
- **Analyze** — sample SQL queries demonstrating the pipeline's output

---

## Architecture

```
                    ┌─────────────┐
                    │  CoinGecko  │   1. EXTRACT
                    │     API     │      GET /coins/markets
                    └──────┬──────┘         category=artificial-intelligence
                           ↓ JSON
                    ┌─────────────┐
                    │   Python    │   2. TRANSFORM
                    │  (pandas)   │      • drop unused columns
                    │             │      • parse timestamps
                    │             │      • compute volatility & supply metrics
                    │             │      • add UTC snapshot timestamp
                    └──────┬──────┘
                           ↓ DataFrame
                    ┌─────────────┐
                    │   SQLite    │   3. LOAD
                    │  Database   │      append snapshot to ai_token_snapshots
                    └──────┬──────┘
                           ↓
                    ┌─────────────┐
                    │  Analyze /  │   4. ANALYZE
                    │   Report    │      top gainers, volatility ranking, etc.
                    └─────────────┘
```

---

## Quickstart

```bash
# 1. Clone
git clone https://github.com/<your-username>/ai-token-etl.git
cd ai-token-etl

# 2. Create a virtual environment
python -m venv .venv
source .venv/bin/activate          # macOS / Linux
.venv\Scripts\activate             # Windows

# 3. Install dependencies
pip install -r requirements.txt

# 4. Run the pipeline
python pipeline.py
```

That's it. After the first run, you'll see logging output ending with sample analytics tables, and a SQLite database will appear at `data/ai_tokens.db`.

Each subsequent run **appends** a new snapshot — so running the pipeline daily builds a time-series.

---

## Sample output

```
21:09:49 | INFO | ==== AI Token Market Tracker | pipeline starting ====
21:09:49 | INFO | EXTRACT  | calling CoinGecko (category=artificial-intelligence)
21:09:50 | INFO | EXTRACT  | received 100 tokens
21:09:50 | INFO | TRANSFORM| cleaned + enriched: 100 rows × 24 cols
21:09:50 | INFO | LOAD     | wrote 100 rows -> data/ai_tokens.db (total: 100 rows, 1 snapshots)
21:09:50 | INFO | ANALYZE  | querying snapshot @ 2026-05-08 21:09:50

=== Top 10 AI tokens by market cap ===
         name symbol  price market_cap change_24h
    Sahara AI SAHARA  $0.03       $99M    +18.17%
 AIOZ Network   AIOZ  $0.07       $90M     +2.45%
       Arkham   ARKM  $0.14       $90M    +11.36%
   ...

=== Top 5 24-hour gainers ===
             name symbol change_24h   price
Internet Computer    ICP    +18.65% $3.4800
        Sahara AI SAHARA    +18.17% $0.0303
    Akash Network    AKT    +15.96% $0.7190
   ...
```

---

## Data model

Each row in `ai_token_snapshots` is one token at one point in time.

| Column | Type | Notes |
|---|---|---|
| `id` | TEXT | CoinGecko unique ID (e.g. `chainlink`) |
| `symbol` | TEXT | Trading symbol, uppercased (`LINK`) |
| `name` | TEXT | Display name |
| `current_price` | REAL | USD |
| `market_cap` | INT | USD |
| `market_cap_rank` | INT | Rank within the category at snapshot time |
| `total_volume` | REAL | 24h trading volume USD |
| `high_24h`, `low_24h` | REAL | 24h price range |
| `price_change_24h` | REAL | Absolute USD change |
| `price_change_percentage_24h` | REAL | % change |
| `market_cap_change_percentage_24h` | REAL | % change in market cap |
| `circulating_supply`, `total_supply`, `max_supply` | REAL | Token supply metrics |
| `ath`, `ath_change_percentage` | REAL | All-time-high price + % off ATH |
| `atl`, `atl_change_percentage` | REAL | All-time-low |
| `last_updated` | TIMESTAMP | When CoinGecko last refreshed this row |
| **`volatility_24h_pct`** | REAL | *Derived:* `(high - low) / low * 100` |
| **`supply_utilization_pct`** | REAL | *Derived:* `circulating / max_supply * 100` |
| **`pct_off_ath`** | REAL | *Derived:* alias for `ath_change_percentage` |
| **`snapshot_at`** | TIMESTAMP | UTC timestamp when this snapshot was taken |

Bold columns are computed during the Transform step and don't exist in the raw API response.

---

## Project structure

```
ai-token-etl/
├── pipeline.py           # main ETL orchestrator (extract, transform, load, analyze)
├── requirements.txt      # pinned dependencies
├── README.md             # this file
├── .gitignore            # excludes .venv/, data/, __pycache__/
└── data/                 # created on first run; SQLite DB lives here (gitignored)
    └── ai_tokens.db
```

---

## Scheduling daily runs

Once the pipeline is stable, schedule it to run automatically.

**Linux / macOS (cron — daily at 8:00 AM):**
```cron
0 8 * * * cd /path/to/ai-token-etl && /path/to/.venv/bin/python pipeline.py >> logs/pipeline.log 2>&1
```

**Windows (Task Scheduler):**
Create a task that runs `python.exe pipeline.py` from the project directory daily.

**GitHub Actions (`.github/workflows/daily.yml`):**
```yaml
name: Daily ETL
on:
  schedule:
    - cron: "0 8 * * *"
  workflow_dispatch:
jobs:
  etl:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.11" }
      - run: pip install -r requirements.txt
      - run: python pipeline.py
```

---

## Roadmap — production upgrades

This project is intentionally simple as a learning artifact. To make it production-grade:

- **Database** — swap SQLite for **PostgreSQL** (`postgresql+psycopg2://...`)
- **Idempotency** — replace `if_exists='append'` with an upsert keyed on `(id, snapshot_at)` to make reruns safe
- **Configuration** — move `COINGECKO_URL`, `CATEGORY`, and `DB_PATH` into a `.env` file (`python-dotenv`)
- **Tests** — add `pytest` unit tests for `transform()` against a frozen fixture
- **Monitoring** — push run metadata (rows fetched, runtime, errors) to a `pipeline_runs` table
- **Dashboard** — build a Streamlit, Power BI, or Tableau view on top of the SQLite/Postgres database
- **Forecasting** — once you have ~30 days of snapshots, train a simple ARIMA or Prophet model on the time series

---

## Tech stack

- **Python 3.10+**
- **pandas** — transformation and analysis
- **requests** — HTTP client
- **SQLAlchemy** — database abstraction
- **SQLite** — embedded database (zero-setup; swap for Postgres in production)

---

## License

MIT