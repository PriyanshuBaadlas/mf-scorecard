import datetime as dt
from pathlib import Path

import pytest

from conftest import BENCHMARK_FUNDS, FUNDS, amfi_text
from mfscore import amfi, mfapi


@pytest.mark.parametrize("raw, expected", [
    ("Equity Scheme - Large Cap Fund", "Large Cap"),
    ("Equity Schemes - Large Cap Fund", "Large Cap"),
    ("Equity Scheme - Large & Mid Cap Fund", "Large & Mid Cap"),
    ("Equity Scheme - ELSS", "ELSS"),
    ("Equity Schemes - ELSS- Tax Saver Fund", "ELSS"),
    ("Equity Scheme - Sectoral/ Thematic", "Sectoral/ Thematic"),
    ("Hybrid Scheme - Arbitrage Fund", None),
    ("Other Scheme - Index Funds", None),
    ("Growth", None),
    (None, None),
])
def test_normalize_category(raw, expected):
    assert amfi.normalize_category(raw) == expected


@pytest.mark.parametrize("plan, option, name, expected", [
    ("Direct Plan", "Growth Option", "Axis Large Cap Fund", True),
    ("Direct Plan", "GROWTH", "X Fund", True),
    ("Direct Plan", "Cumulative", "ICICI Prudential Nifty 50 Index Fund", True),
    ("Direct Plan", "IDCW Option", "X Fund", False),
    ("Direct Plan", "Income Distribution cum capital withdrawal", "X Fund", False),
    ("Regular Plan", "Growth", "X Fund", False),
    ("", "", "X Fund - Direct Plan - Growth", True),
    ("", "", "X Fund - Direct Plan - IDCW", False),
    ("", "", "X Fund - Regular Plan - Growth", False),
    ("Direct Plan", "", "X Fund - Growth", True),
    ("Direct Plan", "", "Tata Nifty 50 Index Fund", False),
    ("Direct Plan", "Growth", "X Fund (Segregated Portfolio 1)", False),
])
def test_is_direct_growth(plan, option, name, expected):
    assert amfi.is_direct_growth(plan, option, name) is expected


@pytest.mark.parametrize("six_columns", [False, True])
def test_parse_and_select(market, six_columns):
    text = amfi_text(market, "2026-02-27", six_columns=six_columns)
    parsed = amfi.parse(text)
    universe = amfi.select_universe(parsed)

    funds = universe[~universe["is_benchmark"]]
    assert set(funds["scheme_code"]) == set(FUNDS)            # no IDCW, Regular, closed, close-ended or hybrid
    assert set(universe.loc[universe["is_benchmark"], "scheme_code"]) == set(BENCHMARK_FUNDS)
    assert set(universe.loc[universe["is_benchmark"], "category"]) == {"Benchmark"}
    assert set(funds["category"]) == {"Large Cap", "Mid Cap"}
    alpha = universe.set_index("scheme_code").loc[900001]
    assert alpha["amc"] == "Alpha Mutual Fund"
    assert alpha["nav_date"] == dt.date(2026, 2, 27)
    assert alpha["nav"] == pytest.approx(market[900001].iloc[-1], rel=1e-4)


def test_unreadable_values_are_dropped():
    text = "\n".join([
        "Open Ended Schemes(Equity Scheme - Large Cap Fund)",
        "Some Mutual Fund",
        "1;INF1;-;A Fund;Direct Plan;Growth;N.A.;27-Feb-2026",
        "2;INF2;-;B Fund;Direct Plan;Growth;12.5;not a date",
        "3;INF3;-;C Fund;Direct Plan;Growth;-4;27-Feb-2026",
        "4;INF4;-;D Fund;Direct Plan;Growth;20.1;27-Feb-2026",
        "garbage;line;here",
    ])
    universe = amfi.select_universe(amfi.parse(text), benchmark_codes=[])
    assert list(universe["scheme_code"]) == [4]


LIVE_FILE = Path(__file__).resolve().parent / "data" / "NAVAll_sample.txt"


@pytest.mark.skipif(not LIVE_FILE.exists(), reason="no saved copy of a real AMFI file")
def test_real_amfi_file():
    universe = amfi.select_universe(amfi.parse(LIVE_FILE.read_text(encoding="utf-8", errors="replace")))
    counts = universe["category"].value_counts()
    for category in ["Large Cap", "Mid Cap", "Small Cap", "Flexi Cap", "ELSS", "Large & Mid Cap"]:
        assert counts.get(category, 0) >= 15, category
    assert counts["Benchmark"] == 4
    assert universe["scheme_code"].is_unique


def test_mfapi_history_frame():
    payload = {"data": [
        {"date": "03-03-2026", "nav": "11.0"},
        {"date": "02-03-2026", "nav": "10.5"},
        {"date": "02-03-2026", "nav": "10.5"},
        {"date": "27-02-2026", "nav": "10.0"},
        {"date": "bad", "nav": "9"},
        {"date": "26-02-2026", "nav": "0"},
    ]}
    frame = mfapi.history_frame(payload, start_date="2026-02-27")
    assert list(frame["nav_date"]) == [dt.date(2026, 2, 27), dt.date(2026, 3, 2), dt.date(2026, 3, 3)]
    assert list(frame["nav"]) == [10.0, 10.5, 11.0]
    assert mfapi.history_frame({"status": "SUCCESS", "data": []}).empty
