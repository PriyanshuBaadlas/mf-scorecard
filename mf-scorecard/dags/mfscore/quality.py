"""Data-quality checks run before scoring.

Each check returns (name, status, detail) with status pass / warn / fail.
A 'fail' stops the pipeline so the dashboard never shows scores built on bad
data; a 'warn' is logged and the run continues.
"""
import pandas as pd

from mfscore import config


def run_checks(universe, latest_navs, daily_moves, today, benchmark_codes=None):
    """
    universe      active schemes: scheme_code, scheme_name, is_benchmark, history_to
    latest_navs   newest stored NAV per active scheme: scheme_code, nav_date, nav
    daily_moves   recent day-on-day moves: scheme_code, nav_date, move (fraction)
    today         the run date (datetime.date)
    """
    benchmark_codes = set(config.BENCHMARKS.values()) if benchmark_codes is None else set(benchmark_codes)
    results = []
    today = pd.Timestamp(today)

    funds = universe[~universe["is_benchmark"].astype(bool)]
    if len(funds) >= config.MIN_UNIVERSE:
        results.append(("universe_size", "pass", f"{len(funds)} funds in scope"))
    else:
        results.append((
            "universe_size", "fail",
            f"only {len(funds)} funds in scope (minimum {config.MIN_UNIVERSE}); the AMFI file may have changed format",
        ))

    missing_benchmarks = sorted(benchmark_codes - set(universe["scheme_code"]))
    if missing_benchmarks:
        results.append(("benchmarks_present", "fail", f"benchmark index funds missing from AMFI file: {missing_benchmarks}"))
    else:
        results.append(("benchmarks_present", "pass", f"{len(benchmark_codes)} benchmark index funds present"))

    latest = latest_navs.set_index("scheme_code")
    bench_dates = [pd.Timestamp(latest.loc[code, "nav_date"]) for code in benchmark_codes if code in latest.index]
    if bench_dates:
        newest = max(bench_dates)
        age = (today - newest).days
        status = "pass" if age <= config.MAX_STALE_DAYS else "fail"
        results.append(("data_freshness", status, f"newest benchmark NAV is {newest.date()} ({age} days before {today.date()})"))
    else:
        results.append(("data_freshness", "fail", "no benchmark NAVs stored"))

    bad = latest_navs[(latest_navs["nav"].isna()) | (latest_navs["nav"] <= 0)]
    results.append((
        "nav_positive", "fail" if len(bad) else "pass",
        f"{len(bad)} schemes with missing or non-positive NAV" + (f": {list(bad['scheme_code'][:10])}" if len(bad) else ""),
    ))

    no_history = universe[universe["history_to"].isna()]
    results.append((
        "history_loaded", "warn" if len(no_history) else "pass",
        f"{len(no_history)} schemes still waiting for NAV history (scored after back-fill)",
    ))

    big = daily_moves[daily_moves["move"].abs() > config.DAILY_MOVE_WARN]
    if len(big):
        sample = ", ".join(
            f"{code} {pd.Timestamp(date).date()} {move:+.0%}"
            for code, date, move in big[["scheme_code", "nav_date", "move"]].head(10).itertuples(index=False)
        )
        results.append(("daily_moves", "warn", f"{len(big)} one-day moves over {config.DAILY_MOVE_WARN:.0%}: {sample}"))
    else:
        results.append(("daily_moves", "pass", f"no one-day move over {config.DAILY_MOVE_WARN:.0%}"))
    return results
