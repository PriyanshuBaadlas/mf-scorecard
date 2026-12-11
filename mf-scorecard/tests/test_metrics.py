import math

import numpy as np
import pandas as pd
import pytest

from mfscore import metrics

AS_OF = pd.Timestamp("2026-02-27")
DATES = pd.bdate_range("2021-01-01", AS_OF)


def steady(annual, dates=DATES, start=100.0):
    years = (dates - dates[0]).days / 365.25
    return pd.Series(start * (1 + annual) ** years, index=dates)


def noisy(seed, drift=0.12, vol=0.01, dates=DATES):
    rng = np.random.default_rng(seed)
    returns = drift / 252 + rng.normal(0, vol, len(dates))
    return pd.Series(100 * np.cumprod(1 + returns), index=dates), returns


def test_nav_at_uses_previous_date_within_a_week():
    s = pd.Series([1.0, 2.0], index=pd.to_datetime(["2026-01-01", "2026-01-10"]))
    assert metrics.nav_at(s, pd.Timestamp("2026-01-05")) == 1.0      # 4 days old: fine
    assert np.isnan(metrics.nav_at(s, pd.Timestamp("2026-01-09")))   # 8 days old: too old
    assert np.isnan(metrics.nav_at(s, pd.Timestamp("2025-12-31")))   # before the first NAV
    assert metrics.nav_at(s, pd.Timestamp("2026-01-10")) == 2.0


def test_returns_of_a_steady_fund():
    m = metrics.scheme_metrics(steady(0.10), None, AS_OF)
    assert m["ret_1y"] == pytest.approx(0.10, abs=0.002)
    assert m["cagr_3y"] == pytest.approx(0.10, abs=0.002)
    assert m["cagr_5y"] == pytest.approx(0.10, abs=0.002)
    assert m["max_drawdown_3y"] == pytest.approx(0.0, abs=1e-9)
    assert np.isnan(m["beta_3y"])                       # no benchmark given


def test_young_fund_has_no_three_year_metrics():
    young = steady(0.10, dates=pd.bdate_range("2024-06-03", AS_OF))
    m = metrics.scheme_metrics(young, None, AS_OF)
    assert not np.isnan(m["ret_1y"])
    assert np.isnan(m["cagr_3y"]) and np.isnan(m["sharpe_3y"]) and np.isnan(m["max_drawdown_3y"])


def test_max_drawdown():
    dates = pd.bdate_range("2023-01-02", AS_OF)
    values = np.concatenate([np.linspace(100, 200, 300), np.linspace(200, 150, 100), np.linspace(150, 220, len(dates) - 400)])
    fund = pd.Series(values, index=dates)
    # pad history before the 3-year window so the fund qualifies
    early = steady(0.05, dates=pd.bdate_range("2022-01-03", "2022-12-30"), start=90)
    m = metrics.scheme_metrics(pd.concat([early, fund]), None, AS_OF)
    assert m["max_drawdown_3y"] == pytest.approx(-0.25, abs=1e-6)


def test_sharpe_volatility_beta_alpha():
    bench, bench_returns = noisy(1)
    fund = pd.Series(100 * np.cumprod(1 + 2 * bench_returns), index=DATES)   # twice the index's daily moves
    m = metrics.scheme_metrics(fund, bench, AS_OF, risk_free_rate=0.065)
    assert m["beta_3y"] == pytest.approx(2.0, abs=1e-9)
    rf_daily = 1.065 ** (1 / 252) - 1
    assert m["alpha_3y"] == pytest.approx(rf_daily * 252, abs=1e-9)          # 2x leverage "earns" one rf
    window = bench_returns[DATES >= AS_OF - pd.DateOffset(years=3)] * 2
    assert m["vol_3y"] == pytest.approx(np.std(window, ddof=1) * math.sqrt(252), rel=0.01)
    expected_sharpe = (window - rf_daily).mean() / np.std(window, ddof=1) * math.sqrt(252)
    assert m["sharpe_3y"] == pytest.approx(expected_sharpe, rel=0.01)
    excess = window - rf_daily
    downside = math.sqrt((np.minimum(excess, 0) ** 2).mean()) * math.sqrt(252)
    assert m["sortino_3y"] == pytest.approx(excess.mean() * 252 / downside, rel=1e-9)


def test_consistency_against_benchmark():
    bench, _ = noisy(2)
    ahead = bench * steady(0.03) / 100        # always 3% a year ahead of the index
    behind = bench * steady(-0.03) / 100
    assert metrics.scheme_metrics(ahead, bench, AS_OF)["consistency_3y"] == 1.0
    assert metrics.scheme_metrics(behind, bench, AS_OF)["consistency_3y"] == 0.0


def test_score_categories_ranks_within_category():
    frame = pd.DataFrame([
        # category, eligible, cagr, sharpe, drawdown, consistency
        ("Large Cap", True, 0.18, 1.2, -0.10, 0.9),
        ("Large Cap", True, 0.12, 0.8, -0.20, 0.5),
        ("Large Cap", True, 0.08, 0.4, -0.30, 0.1),
        ("Large Cap", False, np.nan, np.nan, np.nan, np.nan),
        ("Mid Cap", True, 0.05, 0.2, -0.40, 0.2),        # alone in its category
    ], columns=["category", "eligible", "cagr_3y", "sharpe_3y", "max_drawdown_3y", "consistency_3y"])
    scored = metrics.score_categories(frame)
    assert list(scored["rank_in_category"][:3]) == [1, 2, 3]
    assert scored.loc[0, "score"] == 100.0
    assert list(scored["quartile"][:3]) == [1, 2, 3]
    assert list(metrics.score_categories(pd.concat([frame.iloc[:3]] * 4, ignore_index=True)
                                         .assign(cagr_3y=lambda f: f["cagr_3y"] + f.index * 1e-4))
                ["quartile"].value_counts().sort_index()) == [3, 3, 3, 3]   # 12 funds -> 3 per quartile
    assert np.isnan(scored.loc[3, "score"])
    assert scored.loc[4, "rank_in_category"] == 1 and scored.loc[4, "category_size"] == 1
    assert scored.loc[4, "score"] == 100.0        # the only fund is its own best: read with category_size


def test_verdict_text():
    row = {"eligible": True, "quartile": 1, "rank_in_category": 2, "category_size": 30,
           "category": "Large Cap", "cagr_3y": 0.162, "consistency_3y": 0.76}
    text = metrics.verdict(row, "Nifty 50", 0.131)
    assert text == ("Top quartile (2 of 30 Large Cap funds). 3-yr return 16.2% a year vs Nifty 50 13.1%; "
                    "beat the index in 76% of rolling 1-yr periods.")
    assert metrics.verdict({"eligible": False, "ineligible_reason": "Not scored: x"}, None, np.nan) == "Not scored: x"
