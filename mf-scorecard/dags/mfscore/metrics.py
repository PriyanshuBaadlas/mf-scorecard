"""Fund metrics, benchmark comparison and the within-category score (pure pandas, no I/O).

Definitions (all as of one date, NAVs of the Direct-Growth plan):

ret_1y            NAV now / NAV one year ago - 1
cagr_3y, cagr_5y  compound annual growth rate over 3 and 5 years
vol_3y            annualised standard deviation of daily returns, last 3 years
sharpe_3y         mean daily excess return / std of daily returns x sqrt(252)
sortino_3y        like Sharpe, but only downside days count as risk
max_drawdown_3y   worst fall from a previous peak, last 3 years (e.g. -0.32)
beta_3y           sensitivity to the benchmark index fund's daily returns
alpha_3y          Jensen's alpha, annualised: return not explained by beta
consistency_3y    share of rolling 1-year periods (checked monthly, inside the
                  last 3 years) in which the fund beat its benchmark

Excess return = return above the risk-free rate (config.RISK_FREE_RATE).
"""
import math

import numpy as np
import pandas as pd

from mfscore import config

TOLERANCE = pd.Timedelta(days=7)  # a NAV up to a week old can stand in for a date (holidays)
MIN_DAILY_POINTS_3Y = 500          # about 2 of 3 years of trading days
CONSISTENCY_MONTHS = 24            # checkpoints 0..24 months back -> 25 rolling years
MIN_CONSISTENCY_POINTS = 20


def nav_at(series, when):
    """NAV on ``when`` or the closest earlier date within a week; NaN otherwise."""
    if series.empty:
        return np.nan
    position = series.index.searchsorted(when, side="right") - 1
    if position < 0:
        return np.nan
    if when - series.index[position] > TOLERANCE:
        return np.nan
    return float(series.iloc[position])


def _growth(series, start, end, years):
    first, last = nav_at(series, start), nav_at(series, end)
    if np.isnan(first) or np.isnan(last) or first <= 0:
        return np.nan
    return (last / first) ** (1 / years) - 1


def _daily_returns(series, start, end):
    window = series.loc[(series.index >= start) & (series.index <= end)]
    # include the last NAV on or before the window start as the base point
    base = series.loc[series.index < start].tail(1)
    return pd.concat([base, window]).pct_change().dropna()


def scheme_metrics(fund, benchmark, as_of, risk_free_rate=None):
    """Metric dict for one fund. ``fund`` and ``benchmark`` are NAV Series indexed by Timestamp."""
    rf = config.RISK_FREE_RATE if risk_free_rate is None else risk_free_rate
    as_of = pd.Timestamp(as_of)
    fund = fund.sort_index()
    start_1y = as_of - pd.DateOffset(years=1)
    start_3y = as_of - pd.DateOffset(years=3)
    start_5y = as_of - pd.DateOffset(years=5)

    out = {
        "ret_1y": _growth(fund, start_1y, as_of, 1),
        "cagr_3y": _growth(fund, start_3y, as_of, 3),
        "cagr_5y": _growth(fund, start_5y, as_of, 5),
    }
    for key in ("vol_3y", "sharpe_3y", "sortino_3y", "max_drawdown_3y", "beta_3y", "alpha_3y", "consistency_3y"):
        out[key] = np.nan

    has_3y = not np.isnan(out["cagr_3y"])
    returns = _daily_returns(fund, start_3y, as_of) if has_3y else pd.Series(dtype=float)
    if has_3y and len(returns) >= MIN_DAILY_POINTS_3Y:
        rf_daily = (1 + rf) ** (1 / config.TRADING_DAYS) - 1
        excess = returns - rf_daily
        std = returns.std(ddof=1)
        out["vol_3y"] = std * math.sqrt(config.TRADING_DAYS)
        if std > 0:
            out["sharpe_3y"] = excess.mean() / std * math.sqrt(config.TRADING_DAYS)
        downside = math.sqrt((np.minimum(excess, 0) ** 2).mean()) * math.sqrt(config.TRADING_DAYS)
        if downside > 0:
            out["sortino_3y"] = excess.mean() * config.TRADING_DAYS / downside
        window = fund.loc[(fund.index >= start_3y) & (fund.index <= as_of)]
        out["max_drawdown_3y"] = float((window / window.cummax() - 1).min())

        if benchmark is not None and not benchmark.empty:
            benchmark = benchmark.sort_index()
            paired = pd.concat(
                [fund.rename("fund"), benchmark.rename("bench")], axis=1, join="inner"
            )
            paired = paired.loc[(paired.index >= start_3y) & (paired.index <= as_of)].pct_change().dropna()
            if len(paired) >= MIN_DAILY_POINTS_3Y and paired["bench"].var(ddof=1) > 0:
                beta = paired["fund"].cov(paired["bench"]) / paired["bench"].var(ddof=1)
                out["beta_3y"] = beta
                out["alpha_3y"] = (
                    (paired["fund"] - rf_daily).mean() - beta * (paired["bench"] - rf_daily).mean()
                ) * config.TRADING_DAYS
            out["consistency_3y"] = _consistency(fund, benchmark, as_of)
    return out


def _consistency(fund, benchmark, as_of):
    wins = valid = 0
    for months_back in range(CONSISTENCY_MONTHS + 1):
        end = as_of - pd.DateOffset(months=months_back)
        start = end - pd.DateOffset(years=1)
        fund_return = _growth(fund, start, end, 1)
        bench_return = _growth(benchmark, start, end, 1)
        if np.isnan(fund_return) or np.isnan(bench_return):
            continue
        valid += 1
        wins += fund_return > bench_return
    return wins / valid if valid >= MIN_CONSISTENCY_POINTS else np.nan


def score_categories(frame, weights=None):
    """Add score, rank, quartile for eligible funds, ranked within their category.

    ``frame`` has one row per fund with ``category``, ``eligible`` and the
    weighted metric columns. Each metric becomes a percentile rank inside the
    category (1.0 = best); the score is their weighted average x 100.
    """
    weights = config.SCORE_WEIGHTS if weights is None else weights
    frame = frame.copy()
    for column in ("score", "rank_in_category", "category_size", "quartile"):
        frame[column] = np.nan
    eligible = frame["eligible"].astype(bool)
    for category, group in frame[eligible].groupby("category"):
        parts = sum(group[metric].rank(pct=True, ascending=True) * weight for metric, weight in weights.items())
        score = parts / sum(weights.values()) * 100
        rank = score.rank(ascending=False, method="min")
        size = len(group)
        frame.loc[group.index, "score"] = score.round(1)
        frame.loc[group.index, "rank_in_category"] = rank
        frame.loc[group.index, "category_size"] = size
        frame.loc[group.index, "quartile"] = (np.floor((rank - 1) * 4 / size) + 1).clip(1, 4)
    return frame


QUARTILE_WORDS = {1: "Top quartile", 2: "Second quartile", 3: "Third quartile", 4: "Bottom quartile"}


def verdict(row, benchmark_name, benchmark_cagr):
    """One sentence a manager can read in the dashboard."""
    if not row["eligible"]:
        return row.get("ineligible_reason") or "Not scored"
    text = (
        f"{QUARTILE_WORDS[int(row['quartile'])]} ({int(row['rank_in_category'])} of "
        f"{int(row['category_size'])} {row['category']} funds). "
        f"3-yr return {row['cagr_3y']:.1%} a year"
    )
    if benchmark_cagr is not None and not np.isnan(benchmark_cagr):
        text += f" vs {benchmark_name} {benchmark_cagr:.1%}"
    if not np.isnan(row["consistency_3y"]):
        text += f"; beat the index in {row['consistency_3y']:.0%} of rolling 1-yr periods"
    return text + "."
