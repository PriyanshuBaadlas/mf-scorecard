"""Settings for the mutual fund scorecard.

Every setting can be overridden with an environment variable, so the same code
runs in the Airflow containers, on a laptop (scripts/run_local.py) and in tests.
"""
import os


def _env_list(name, default):
    value = os.getenv(name)
    if not value:
        return list(default)
    return [item.strip() for item in value.split(",") if item.strip()]


# ---------------------------------------------------------------------------
# Data sources (both free, no API key)
# ---------------------------------------------------------------------------
# AMFI publishes the latest NAV of every Indian mutual fund scheme each evening.
AMFI_NAV_URL = os.getenv("AMFI_NAV_URL", "https://portal.amfiindia.com/spages/NAVAll.txt")
# mfapi.in serves the NAV history of one scheme (used for back-filling).
MFAPI_URL = os.getenv("MFAPI_URL", "https://api.mfapi.in/mf")

HTTP_TIMEOUT_SECONDS = int(os.getenv("MF_HTTP_TIMEOUT", "60"))
HTTP_RETRIES = int(os.getenv("MF_HTTP_RETRIES", "3"))
HTTP_BACKOFF_SECONDS = float(os.getenv("MF_HTTP_BACKOFF", "2"))
# Pause between history requests, to be polite to the free mfapi.in service.
MFAPI_PAUSE_SECONDS = float(os.getenv("MF_MFAPI_PAUSE", "0.2"))

# ---------------------------------------------------------------------------
# Which funds
# ---------------------------------------------------------------------------
# SEBI equity categories to score (names after normalisation, see amfi.py).
CATEGORIES = _env_list(
    "MF_CATEGORIES",
    ["Large Cap", "Large & Mid Cap", "Mid Cap", "Small Cap", "Flexi Cap", "ELSS"],
)

# Each category is compared with an index fund that tracks its market segment.
# Direct-plan growth index funds, chosen for long history (since 2013 / 2019).
BENCHMARKS = {
    "Large Cap": 120716,        # UTI Nifty 50 Index Fund
    "Mid Cap": 147622,          # Motilal Oswal Nifty Midcap 150 Index Fund
    "Small Cap": 147623,        # Motilal Oswal Nifty Smallcap 250 Index Fund
    "Flexi Cap": 147625,        # Motilal Oswal Nifty 500 Index Fund
    "ELSS": 147625,             # Nifty 500 (ELSS funds can hold any size)
    "Large & Mid Cap": 147625,  # Nifty 500 (no LargeMidcap 250 index fund has 4 years of history yet)
}
BENCHMARK_NAMES = {
    120716: "Nifty 50",
    147622: "Nifty Midcap 150",
    147623: "Nifty Smallcap 250",
    147625: "Nifty 500",
}

# A scheme whose newest NAV in the AMFI file is this much older than the file's
# newest date is treated as closed or merged and left out.
MAX_NAV_AGE_DAYS = int(os.getenv("MF_MAX_NAV_AGE_DAYS", "7"))

# ---------------------------------------------------------------------------
# History and metrics
# ---------------------------------------------------------------------------
# Years of NAV history to load. Scores use 3 years; 5 years also gives the 5-year return.
HISTORY_YEARS = int(os.getenv("MF_HISTORY_YEARS", "5"))
# A gap longer than this between stored NAVs (pipeline was off) is re-filled from mfapi.in.
GAP_DAYS = int(os.getenv("MF_GAP_DAYS", "5"))
# At most this many schemes are back-filled per run (first run fills ~400).
MAX_BACKFILL_PER_RUN = int(os.getenv("MF_MAX_BACKFILL_PER_RUN", "600"))

RISK_FREE_RATE = float(os.getenv("MF_RISK_FREE_RATE", "0.065"))  # annual, roughly the 91-day T-bill
TRADING_DAYS = 252

# Composite score weights (percentile ranks within the category).
SCORE_WEIGHTS = {
    "cagr_3y": 0.30,             # what the investor earned
    "sharpe_3y": 0.30,           # return per unit of risk
    "max_drawdown_3y": 0.20,     # worst fall from a peak (smaller is better)
    "consistency_3y": 0.20,      # share of rolling years that beat the benchmark
}

# ---------------------------------------------------------------------------
# Data quality
# ---------------------------------------------------------------------------
MIN_UNIVERSE = int(os.getenv("MF_MIN_UNIVERSE", "50"))
MAX_STALE_DAYS = int(os.getenv("MF_MAX_STALE_DAYS", "6"))  # covers weekends and most holidays
DAILY_MOVE_WARN = float(os.getenv("MF_DAILY_MOVE_WARN", "0.15"))  # a 15% one-day move is suspicious

# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------
DATA_DIR = os.getenv("MF_DATA_DIR", "/opt/airflow/data")
