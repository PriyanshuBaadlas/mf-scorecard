"""Shared test fixtures: a synthetic fund market, an AMFI file built from it, and SQLite."""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))

from mfscore import config, db  # noqa: E402

HISTORY_START = "2019-06-03"
NIFTY50, MIDCAP150, SMALLCAP250, NIFTY500 = 120716, 147622, 147623, 147625

# code: (name, AMC, AMFI category, extra annual return vs benchmark, launch date)
FUNDS = {
    900001: ("Alpha Large Cap Fund", "Alpha Mutual Fund", "Equity Scheme - Large Cap Fund", 0.05, HISTORY_START),
    900002: ("Beta Large Cap Fund", "Beta Mutual Fund", "Equity Scheme - Large Cap Fund", 0.00, HISTORY_START),
    900003: ("Gamma Large Cap Fund", "Gamma Mutual Fund", "Equity Schemes - Large Cap Fund", -0.05, HISTORY_START),
    900004: ("Delta Large Cap Fund", "Delta Mutual Fund", "Equity Scheme - Large Cap Fund", 0.10, "2025-06-02"),
    900011: ("Alpha Mid Cap Fund", "Alpha Mutual Fund", "Equity Scheme - Mid Cap Fund", 0.04, HISTORY_START),
    900012: ("Beta Mid Cap Fund", "Beta Mutual Fund", "Equity Schemes - Mid Cap Fund", -0.03, HISTORY_START),
}
BENCHMARK_FUNDS = {
    NIFTY50: ("UTI Nifty 50 Index Fund", "UTI Mutual Fund", 0.12),
    MIDCAP150: ("Motilal Oswal Nifty Midcap 150 Index Fund", "Motilal Oswal Mutual Fund", 0.15),
    SMALLCAP250: ("Motilal Oswal Nifty Smallcap 250 Index Fund", "Motilal Oswal Mutual Fund", 0.16),
    NIFTY500: ("Motilal Oswal Nifty 500 Index Fund", "Motilal Oswal Mutual Fund", 0.13),
}
FUND_BENCHMARK = {"Large Cap": NIFTY50, "Mid Cap": MIDCAP150}


def make_market(end="2026-02-27", seed=7):
    """NAV series (Timestamp index) for the benchmarks and the funds, business days only."""
    dates = pd.bdate_range(HISTORY_START, end)
    rng = np.random.default_rng(seed)
    series, bench_returns = {}, {}
    for code, (_, _, drift) in BENCHMARK_FUNDS.items():
        returns = drift / 252 + rng.normal(0, 0.009, len(dates))
        bench_returns[code] = returns
        series[code] = pd.Series(100 * np.cumprod(1 + returns), index=dates)
    for code, (_, _, category, extra, launch) in FUNDS.items():
        bench_code = FUND_BENCHMARK["Large Cap" if "Large Cap" in category else "Mid Cap"]
        returns = bench_returns[bench_code] + extra / 252 + rng.normal(0, 0.0015, len(dates))
        nav = pd.Series(10 * np.cumprod(1 + returns), index=dates)
        series[code] = nav[nav.index >= pd.Timestamp(launch)]
    return series


def amfi_text(series, on_date, six_columns=False, extra_lines=True):
    """An AMFI NAVAll.txt with the NAVs on ``on_date`` (latest NAV on or before it)."""
    on_date = pd.Timestamp(on_date)
    header = ("Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Net Asset Value;Date"
              if six_columns else
              "Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Plan;Option;Net Asset Value;Date")

    def row(code, name, nav, date, plan="Direct Plan", option="Growth"):
        stamp = pd.Timestamp(date).strftime("%d-%b-%Y")
        if six_columns:
            return f"{code};INF000{code};-;{name} - {plan} - {option};{nav:.4f};{stamp}"
        return f"{code};INF000{code};-;{name};{plan};{option};{nav:.4f};{stamp}"

    def latest(code):
        s = series[code]
        s = s[s.index <= on_date]
        return float(s.iloc[-1]), s.index[-1]

    lines = [header, ""]
    by_category = {}
    for code, (name, amc, category, _, _) in FUNDS.items():
        by_category.setdefault(category, []).append((code, name, amc))
    for category, funds in by_category.items():
        lines += [f"Open Ended Schemes({category})", ""]
        for code, name, amc in funds:
            if code not in series or series[code].index[0] > on_date:
                continue
            nav, date = latest(code)
            lines += [amc, "", row(code, name, nav, date)]
            if extra_lines:
                lines.append(row(code + 50000, name, nav * 0.9, date, option="IDCW"))
                lines.append(row(code + 60000, name, nav * 0.95, date, plan="Regular Plan"))
            lines.append("")
    lines += ["Open Ended Schemes(Other Scheme - Index Funds)", ""]
    for code, (name, amc, _) in BENCHMARK_FUNDS.items():
        nav, date = latest(code)
        lines += [amc, "", row(code, name, nav, date), ""]
    if extra_lines:
        lines += [
            "Open Ended Schemes(Equity Scheme - Large Cap Fund)", "", "Old Mutual Fund", "",
            row(800001, "Closed Large Cap Fund", 12.0, "2019-01-02"), "",
            "Close Ended Schemes(ELSS)", "", "Some Mutual Fund", "",
            row(800002, "Some Close Ended ELSS", 15.0, on_date), "",
            "Open Ended Schemes(Hybrid Scheme - Arbitrage Fund)", "", "Some Mutual Fund", "",
            row(800003, "Some Arbitrage Fund", 25.0, on_date), "",
        ]
    return "\r\n".join(lines) + "\r\n"


def fake_fetch(series, fail_codes=()):
    """Stand-in for mfapi.fetch_history, serving the synthetic market."""
    calls = []

    def fetch(scheme_code, start_date=None, end_date=None):
        calls.append((scheme_code, start_date))
        if scheme_code in fail_codes:
            raise requests.ConnectionError(f"simulated failure for {scheme_code}")
        s = series.get(scheme_code, pd.Series(dtype=float, index=pd.DatetimeIndex([])))
        if start_date is not None:
            s = s[s.index >= pd.Timestamp(start_date)]
        if end_date is not None:
            s = s[s.index <= pd.Timestamp(end_date)]
        return pd.DataFrame({"nav_date": [d.date() for d in s.index], "nav": s.values})

    fetch.calls = calls
    return fetch


@pytest.fixture
def market():
    return make_market()


@pytest.fixture
def engine(tmp_path):
    engine = db.get_engine(f"sqlite:///{(tmp_path / 'test.db').as_posix()}")
    db.create_tables(engine)
    return engine


@pytest.fixture(autouse=True)
def small_universe(monkeypatch, tmp_path):
    """The synthetic market is small; relax the universe-size check and write CSVs to tmp."""
    monkeypatch.setattr(config, "MIN_UNIVERSE", 3)
    monkeypatch.setattr(config, "DATA_DIR", str(tmp_path / "data"))
