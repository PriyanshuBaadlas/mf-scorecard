# Mutual Fund Scorecard: AMFI → Airflow → PostgreSQL → Metabase

**The question it answers:** *Which Indian equity mutual funds actually beat their category and
their index after adjusting for risk, and how consistently?*

Every weekday morning the pipeline takes the official NAVs published by AMFI, keeps five
years of history for about 225 equity funds, and ranks each fund within its SEBI category on
return, risk-adjusted return, downside and consistency against a matching index fund. Metabase
shows the result as a scorecard a manager can read.

```
AMFI NAVAll.txt (daily, 1 download) ─┐
                                      ├─► Airflow DAG `mf_scorecard` ─► PostgreSQL (mf_db) ─► Metabase
mfapi.in (history, only when needed) ─┘          │
                                                 └─► data/ (CSV copy of each run)
```

Both data sources are free and need no API key.

## The DAG

`mf_scorecard` runs at **06:00 IST, Tuesday to Saturday** (`30 0 * * 2-6` UTC), after AMFI has
published the previous trading day's NAVs.

| # | Task | What it does | Writes |
|---|---|---|---|
| 1 | `refresh_universe` | Downloads AMFI's daily file (every scheme in India). Keeps open-ended **Direct-plan, Growth-option** funds in 6 equity categories, plus 4 benchmark index funds. Stores today's NAVs. Marks closed or merged funds inactive. | `mf_schemes`, `mf_nav`, `data/universe/` |
| 2 | `backfill_history` | Fetches NAV history from mfapi.in **only** for new funds (5 years) and for gaps (if the pipeline was off). On a normal day it makes no requests. | `mf_nav` |
| 3 | `check_quality` | Checks universe size, benchmarks present, data freshness, valid NAVs, history loaded, suspicious one-day moves. A **fail** stops the run, so the dashboard never shows scores built on bad data; a **warn** is logged. | `mf_quality_log` |
| 4 | `compute_scorecard` | Calculates the metrics, compares each fund with its index fund and category, scores and ranks it, and writes a one-line verdict. | `mf_metrics`, `mf_category_summary`, `mf_scorecard_latest`, `data/scores/` |

Every step can be re-run safely: rows are keyed by scheme and date, so a re-run updates
instead of duplicating. Scores are kept for every day (`mf_metrics`), so you can chart how a
fund's rank changes over time.

### Funds and benchmarks

| Category | Funds (Dec 2026) | Benchmark (Direct-Growth index fund) |
|---|---|---|
| Large Cap | 34 | Nifty 50 (UTI, 120716) |
| Mid Cap | 33 | Nifty Midcap 150 (Motilal Oswal, 147622) |
| Small Cap | 37 | Nifty Smallcap 250 (Motilal Oswal, 147623) |
| Flexi Cap | 46 | Nifty 500 (Motilal Oswal, 147625) |
| ELSS | 38 | Nifty 500 |
| Large & Mid Cap | 37 | Nifty 500 (no LargeMidcap 250 index fund has 4 years of history yet) |

Only Direct plans are compared, so distributor commission does not distort the ranking.
Categories and benchmarks are set in [dags/mfscore/config.py](dags/mfscore/config.py).

### Metrics (3 years unless stated)

| Metric | Meaning |
|---|---|
| `ret_1y`, `cagr_3y`, `cagr_5y` | Return over 1 year; compound annual return over 3 and 5 years |
| `vol_3y` | Annualised volatility of daily returns |
| `sharpe_3y` | Return above the risk-free rate (6.5%) per unit of volatility |
| `sortino_3y` | Like Sharpe, but only falls count as risk |
| `max_drawdown_3y` | Worst fall from a previous peak (e.g. -0.18 = -18%) |
| `beta_3y` | How much the fund moves when its index moves 1% |
| `alpha_3y` | Annual return not explained by beta (Jensen's alpha) |
| `consistency_3y` | Share of rolling 1-year periods (checked monthly) in which the fund beat its index |

**Score (0–100):** within each category, each fund gets a percentile rank on four measures,
weighted **3-yr return 30%, Sharpe 30%, max drawdown 20%, consistency 20%**. The score is the
weighted average × 100; rank 1 is the best. Quartile 1 is the top 25%. Funds with less than 3
years of history are listed but not scored. The weights are in `config.SCORE_WEIGHTS`.

Example verdict: *Top quartile (1 of 37 ELSS funds). 3-yr return 16.1% a year vs Nifty 500
11.0%; beat the index in 88% of rolling 1-yr periods.*

## Run it with Docker (Airflow + PostgreSQL + Metabase)

Needs Docker Desktop (4 GB memory or more) and internet access.

```bash
cp .env.example .env            # then change POSTGRES_PASSWORD and AIRFLOW_SECRET_KEY
# Linux / Codespaces only: let Airflow write to logs/ and data/
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env
docker compose up -d
docker compose ps               # mf_airflow_init should show "exited (0)"
```

1. Open Airflow at http://localhost:8080 (login from `.env`, default `admin` / `admin`).
2. Unpause `mf_scorecard` and press **Trigger DAG**. The first run loads 5 years of history for
   ~230 funds (about 240,000 rows) and takes a few minutes; later runs take seconds.
3. Check the results:

```bash
docker compose exec postgres psql -U mf_user -d mf_db -c \
  "SELECT category, rank_in_category, scheme_name, round(score::numeric,1) FROM mf_scorecard_latest WHERE rank_in_category <= 3 ORDER BY 1,2;"
ls data/scores
```

Ports 8080 and 3000 are also used by the banking project; stop one project
(`docker compose down`) before starting the other.

To stop: `docker compose down` (keeps data) or `docker compose down -v` (deletes the database).

## Run it without Docker (laptop, SQLite)

The same pipeline code runs as a plain script, which is handy for trying changes quickly:

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
python scripts/run_local.py                 # all four steps -> data/local.db and data/scores/*.csv
python scripts/run_local.py --limit 20      # quick trial: history for 20 funds only
python scripts/run_local.py --steps score   # re-score from stored data
```

## Tests

```bash
pytest
```

The tests build a synthetic market (index funds, plus funds that beat or trail them by a known
margin) and run all four steps on SQLite with a fake download function. They check the metric
formulas against hand calculations, the ranking, incremental daily loads, gap re-filling,
re-runs, the quality checks and download failures. One test parses a saved copy of the real
AMFI file (`tests/data/NAVAll_sample.txt`). The DAG-loading test is skipped where Airflow is
not installed (e.g. Windows).

## Build the dashboard in Metabase

1. Open http://localhost:3000 and create the Metabase admin account.
2. **Add your data → PostgreSQL**: host `postgres` (not localhost), port `5432`, database
   `mf_db`, user and password from `.env`.
3. Create these questions with **New → SQL query** and add them to one dashboard:

**Top 5 per category** (table)
```sql
SELECT category, rank_in_category AS rank, scheme_name, amc, round(score::numeric, 1) AS score,
       round((cagr_3y * 100)::numeric, 1) AS cagr_3y_pct,
       round((benchmark_cagr_3y * 100)::numeric, 1) AS index_cagr_3y_pct,
       round((consistency_3y * 100)::numeric) AS beat_index_pct_of_years, verdict
FROM mf_scorecard_latest
WHERE rank_in_category <= 5
ORDER BY category, rank_in_category;
```

**Risk vs return** (scatter: x = `vol_3y`, y = `cagr_3y`, series = `category`)
```sql
SELECT scheme_name, category, vol_3y, cagr_3y, sharpe_3y
FROM mf_scorecard_latest WHERE score IS NOT NULL;
```

**Do funds beat their index?** (bar: category vs share)
```sql
SELECT category, benchmark_name, funds_scored,
       round((share_beating_benchmark_3y * 100)::numeric) AS pct_of_funds_beating_index,
       round((median_cagr_3y * 100)::numeric, 1) AS median_fund_cagr_pct,
       round((benchmark_cagr_3y * 100)::numeric, 1) AS index_cagr_pct
FROM mf_category_summary
WHERE as_of_date = (SELECT max(as_of_date) FROM mf_category_summary)
ORDER BY category;
```

**Rank over time for one fund** (line; add a `{{fund}}` text variable)
```sql
SELECT m.as_of_date, m.rank_in_category, m.score
FROM mf_metrics m JOIN mf_schemes s USING (scheme_code)
WHERE s.scheme_name ILIKE '%' || {{fund}} || '%'
ORDER BY m.as_of_date;
```

**Data quality, latest run** (table)
```sql
SELECT check_name, status, detail FROM mf_quality_log
WHERE checked_at = (SELECT max(checked_at) FROM mf_quality_log);
```

## Tables (database `mf_db`)

| Table | One row per | Notes |
|---|---|---|
| `mf_schemes` | scheme | name, AMC, category, active flag, `history_to` (history stored without gaps up to this date) |
| `mf_nav` | scheme × date | NAV and its source (`amfi` daily file or `mfapi` history) |
| `mf_metrics` | date × scheme | all metrics, score, rank, quartile, verdict; kept for every run |
| `mf_category_summary` | date × category | category medians, index figures, share of funds beating the index |
| `mf_scorecard_latest` | scheme | the newest scorecard in readable form, for Metabase |
| `mf_quality_log` | check × run | results of the data-quality checks |

## Project structure

```text
mf-scorecard/
├── dags/
│   ├── mf_scorecard_dag.py     the Airflow DAG (thin: calls mfscore.pipeline)
│   ├── .airflowignore          stops Airflow scanning mfscore/ for DAGs
│   └── mfscore/
│       ├── config.py           categories, benchmarks, weights, thresholds (env-overridable)
│       ├── amfi.py             parses AMFI's NAVAll.txt (old and new layouts)
│       ├── mfapi.py            NAV history from mfapi.in
│       ├── web.py              HTTP with retries for timeouts, 429 and 5xx
│       ├── db.py               tables and upsert (PostgreSQL and SQLite)
│       ├── quality.py          data-quality checks
│       ├── metrics.py          returns, risk, benchmark comparison, scoring (pure pandas)
│       └── pipeline.py         the four steps
├── scripts/run_local.py        run without Docker or Airflow
├── tests/                      pytest suite and a saved real AMFI sample
├── initdb/                     creates mf_db and the Metabase database
├── docker-compose.yml, .env.example, requirements-dev.txt
└── data/                       CSV copies (not in git)
```

## Limitations (read before drawing conclusions)

- **Past performance only.** The data is NAVs; there is no expense ratio, AUM, portfolio or
  manager data. Not investment advice.
- **Survivorship bias.** Closed and merged funds drop out of AMFI's file, so category medians
  look better than the average investor's experience.
- **Benchmark = index fund, not the index.** The index fund's small expense ratio and tracking
  error make it a realistic "do it cheaply instead" alternative, but slightly easier to beat
  than the Total Return Index.
- **Category rules allow drift.** Large Cap funds may hold up to 20% in mid and small caps, so
  in a period when mid caps did well, most Large Cap funds beat the Nifty 50 (as in Dec 2026,
  when all 30 did). Beta and the category ranking help separate skill from this effect.
- **Large & Mid Cap** is compared with the Nifty 500 until a LargeMidcap 250 index fund has
  enough history.
- **Three years is short** for judging a manager; check `cagr_5y` and the rank history too.

## What was verified

- `pytest`: 45 passed, 1 skipped (the Airflow DAG load), with the library versions in the
  Airflow 2.11.2 image (Python 3.12, pandas 2.1.4, SQLAlchemy 1.4.54) and with current versions.
- A full live run with `scripts/run_local.py` on 2 Dec 2026: 229 schemes, 240,500 NAV rows,
  all quality checks passed, 184 of 225 funds scored; a second run made no history requests.
- Not yet run in Docker against PostgreSQL. The same SQLAlchemy code runs on both databases,
  but run the Docker steps above once before relying on it.
