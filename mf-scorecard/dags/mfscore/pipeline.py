"""The pipeline steps. Each one is an Airflow task and can also be run by hand.

1. refresh_universe   AMFI daily file -> fund list + today's NAVs (one download)
2. backfill_history   mfapi.in -> NAV history for new funds and for gaps (incremental)
3. check_quality      data-quality checks; stops the run on a failure
4. compute_scorecard  metrics, benchmark comparison, scores -> tables + CSV

Every step is safe to re-run: rows are keyed (scheme + date), so a re-run
updates rows instead of duplicating them.
"""
import datetime as dt
import os
import time
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests
from sqlalchemy import update

from mfscore import amfi, config, db, metrics, mfapi, quality

IST = ZoneInfo("Asia/Kolkata")


def today_ist():
    return dt.datetime.now(IST).date()


def _save_csv(frame, folder, name, out_dir=None):
    target_dir = os.path.join(out_dir or config.DATA_DIR, folder)
    os.makedirs(target_dir, exist_ok=True)
    path = os.path.join(target_dir, name)
    frame.to_csv(path, index=False)
    print(f"CSV copy -> {path}")
    return path


# ---------------------------------------------------------------------------
# 1. Universe and daily NAVs
# ---------------------------------------------------------------------------
def refresh_universe(engine, text=None, out_dir=None):
    db.create_tables(engine)
    text = amfi.download() if text is None else text
    parsed = amfi.parse(text)
    universe = amfi.select_universe(parsed)
    if universe.empty:
        raise RuntimeError("No schemes selected from the AMFI file; its format may have changed.")
    file_date = max(universe["nav_date"])
    print(f"AMFI file: {len(parsed)} schemes, newest NAV date {file_date}")
    print("Selected per category:\n" + universe["category"].value_counts().to_string())

    with engine.begin() as conn:
        existing = db.read_frame(conn, "SELECT scheme_code, first_seen, history_to FROM mf_schemes")
    known = existing.set_index("scheme_code").to_dict("index") if len(existing) else {}

    scheme_rows, nav_rows = [], []
    for row in universe.itertuples(index=False):
        previous = known.get(row.scheme_code, {})
        history_to = previous.get("history_to")
        if history_to is not None and pd.isna(history_to):
            history_to = None
        # Today's NAV extends the stored history only if there is no gap before it.
        if history_to is not None and (row.nav_date - history_to).days <= config.GAP_DAYS:
            history_to = max(history_to, row.nav_date)
        scheme_rows.append({
            "scheme_code": int(row.scheme_code),
            "scheme_name": row.scheme_name,
            "amc": row.amc,
            "category": row.category,
            "category_raw": row.category_raw,
            "plan_name": row.plan or None,
            "option_name": row.option or None,
            "isin": row.isin,
            "is_benchmark": bool(row.is_benchmark),
            "is_active": True,
            "first_seen": previous.get("first_seen") or file_date,
            "last_seen": row.nav_date,
            "history_to": history_to,
        })
        nav_rows.append({
            "scheme_code": int(row.scheme_code),
            "nav_date": row.nav_date,
            "nav": float(row.nav),
            "source": "amfi",
        })

    codes = [row["scheme_code"] for row in scheme_rows]
    with engine.begin() as conn:
        db.upsert(conn, db.schemes, scheme_rows, ["scheme_code"])
        conn.execute(
            update(db.schemes).where(db.schemes.c.scheme_code.notin_(codes)).values(is_active=False)
        )
        db.upsert(conn, db.nav, nav_rows, ["scheme_code", "nav_date"])

    _save_csv(universe, "universe", f"universe_{file_date}.csv", out_dir)
    summary = {"file_date": str(file_date), "schemes": len(scheme_rows),
               "benchmarks": int(universe["is_benchmark"].sum())}
    print(summary)
    return summary


# ---------------------------------------------------------------------------
# 2. History back-fill (incremental)
# ---------------------------------------------------------------------------
def backfill_history(engine, fetch=None, today=None, pause=None, limit=None):
    fetch = mfapi.fetch_history if fetch is None else fetch
    today = today_ist() if today is None else today
    pause = config.MFAPI_PAUSE_SECONDS if pause is None else pause
    limit = config.MAX_BACKFILL_PER_RUN if limit is None else limit
    history_start = (pd.Timestamp(today) - pd.DateOffset(years=config.HISTORY_YEARS) - pd.Timedelta(days=40)).date()

    with engine.begin() as conn:
        schemes = db.read_frame(conn, """
            SELECT scheme_code, scheme_name, is_benchmark, last_seen, history_to
            FROM mf_schemes WHERE is_active = :active
        """, {"active": True})
    if schemes.empty:
        print("No active schemes; run refresh_universe first.")
        return {"attempted": 0, "loaded": 0, "failed": 0, "rows": 0}

    def needs_fill(row):
        if row.history_to is None or pd.isna(row.history_to):
            return True
        return (row.last_seen - row.history_to).days > config.GAP_DAYS

    todo = schemes[[needs_fill(row) for row in schemes.itertuples(index=False)]]
    # Benchmarks first: every fund's comparison depends on them.
    todo = todo.sort_values(["is_benchmark", "scheme_code"], ascending=[False, True]).head(limit)
    print(f"Schemes needing history: {len(todo)} (limit {limit} per run)")

    loaded = failed = rows_total = 0
    errors = []
    for row in todo.itertuples(index=False):
        has_history = row.history_to is not None and not pd.isna(row.history_to)
        start = row.history_to if has_history else history_start
        try:
            history = fetch(int(row.scheme_code), start_date=start)
        except (requests.RequestException, ValueError) as error:
            failed += 1
            errors.append(f"{row.scheme_code}: {error}")
            print(f"  {row.scheme_code} failed: {error}")
            continue
        nav_rows = [
            {"scheme_code": int(row.scheme_code), "nav_date": date, "nav": float(value), "source": "mfapi"}
            for date, value in zip(history["nav_date"], history["nav"])
        ]
        candidates = [d for d in [row.history_to if has_history else None,
                                  max(history["nav_date"]) if len(history) else None] if d is not None]
        new_history_to = max(candidates) if candidates else None
        with engine.begin() as conn:
            db.upsert(conn, db.nav, nav_rows, ["scheme_code", "nav_date"])
            if new_history_to is not None:
                conn.execute(
                    update(db.schemes).where(db.schemes.c.scheme_code == int(row.scheme_code))
                    .values(history_to=new_history_to)
                )
        loaded += 1
        rows_total += len(nav_rows)
        if pause:
            time.sleep(pause)

    summary = {"attempted": len(todo), "loaded": loaded, "failed": failed, "rows": rows_total}
    print(summary)
    if len(todo) >= 5 and failed > len(todo) / 2:
        raise RuntimeError(f"History back-fill failed for {failed} of {len(todo)} schemes; first errors: {errors[:3]}")
    return summary


# ---------------------------------------------------------------------------
# 3. Data quality
# ---------------------------------------------------------------------------
def check_quality(engine, today=None):
    today = today_ist() if today is None else today
    recent_from = today - dt.timedelta(days=15)
    with engine.begin() as conn:
        universe = db.read_frame(conn, """
            SELECT scheme_code, scheme_name, is_benchmark, history_to
            FROM mf_schemes WHERE is_active = :active
        """, {"active": True})
        latest = db.read_frame(conn, """
            SELECT n.scheme_code, n.nav_date, n.nav
            FROM mf_nav n
            JOIN (SELECT scheme_code, MAX(nav_date) AS max_date FROM mf_nav GROUP BY scheme_code) m
              ON m.scheme_code = n.scheme_code AND m.max_date = n.nav_date
            JOIN mf_schemes s ON s.scheme_code = n.scheme_code AND s.is_active = :active
        """, {"active": True})
        recent = db.read_frame(conn, """
            SELECT n.scheme_code, n.nav_date, n.nav FROM mf_nav n
            JOIN mf_schemes s ON s.scheme_code = n.scheme_code AND s.is_active = :active
            WHERE n.nav_date >= :since
        """, {"active": True, "since": recent_from - dt.timedelta(days=10)})

    recent = recent.sort_values(["scheme_code", "nav_date"])
    recent["move"] = recent.groupby("scheme_code")["nav"].pct_change()
    moves = recent[(recent["nav_date"] >= recent_from) & recent["move"].notna()]

    results = quality.run_checks(universe, latest, moves, today)
    checked_at = dt.datetime.now(IST).replace(tzinfo=None, microsecond=0)
    with engine.begin() as conn:
        conn.execute(db.quality_log.insert(), [
            {"checked_at": checked_at, "check_name": name, "status": status, "detail": detail[:1000]}
            for name, status, detail in results
        ])
    for name, status, detail in results:
        print(f"[{status.upper():4}] {name}: {detail}")
    failures = [f"{name}: {detail}" for name, status, detail in results if status == "fail"]
    if failures:
        raise RuntimeError("Data-quality check failed -> " + " | ".join(failures))
    return results


# ---------------------------------------------------------------------------
# 4. Metrics and scores
# ---------------------------------------------------------------------------
def find_as_of(conn, today):
    """Newest date on which at least half of the active schemes have a NAV."""
    counts = db.read_frame(conn, """
        SELECT n.nav_date, COUNT(*) AS schemes FROM mf_nav n
        JOIN mf_schemes s ON s.scheme_code = n.scheme_code AND s.is_active = :active
        WHERE n.nav_date >= :since AND n.nav_date <= :today
        GROUP BY n.nav_date ORDER BY n.nav_date DESC
    """, {"active": True, "since": today - dt.timedelta(days=30), "today": today})
    active = db.read_frame(conn, "SELECT COUNT(*) AS n FROM mf_schemes WHERE is_active = :active",
                           {"active": True})["n"].iloc[0]
    for nav_date, count in zip(counts["nav_date"], counts["schemes"]):
        if count >= 0.5 * active:
            return nav_date
    raise RuntimeError("No recent date with NAVs for most schemes; run the earlier steps first.")


def compute_scorecard(engine, today=None, out_dir=None):
    today = today_ist() if today is None else today
    with engine.begin() as conn:
        as_of = find_as_of(conn, today)
        schemes = db.read_frame(conn, """
            SELECT scheme_code, scheme_name, amc, category, is_benchmark
            FROM mf_schemes WHERE is_active = :active
        """, {"active": True})
        since = (pd.Timestamp(as_of) - pd.DateOffset(years=5) - pd.Timedelta(days=40)).date()
        navs = db.read_frame(conn, """
            SELECT n.scheme_code, n.nav_date, n.nav FROM mf_nav n
            JOIN mf_schemes s ON s.scheme_code = n.scheme_code AND s.is_active = :active
            WHERE n.nav_date >= :since AND n.nav_date <= :as_of
        """, {"active": True, "since": since, "as_of": as_of})
    print(f"Scoring as of {as_of}: {len(schemes)} schemes, {len(navs)} NAV rows")

    navs["nav_date"] = pd.to_datetime(navs["nav_date"])
    series = {code: group.set_index("nav_date")["nav"].sort_index()
              for code, group in navs.groupby("scheme_code")}
    empty = pd.Series(dtype=float, index=pd.DatetimeIndex([]))
    as_of_ts = pd.Timestamp(as_of)

    rows = []
    for scheme in schemes.itertuples(index=False):
        fund = series.get(scheme.scheme_code, empty)
        is_benchmark = bool(scheme.is_benchmark)
        bench_code = None if is_benchmark else config.BENCHMARKS.get(scheme.category)
        bench = series.get(bench_code, empty) if bench_code else None
        values = metrics.scheme_metrics(fund, bench, as_of_ts)
        last_date = fund.index.max() if len(fund) else None

        reason = None
        if is_benchmark:
            reason = "Benchmark index fund"
        elif last_date is None or as_of_ts - last_date > metrics.TOLERANCE:
            reason = f"Not scored: no NAV since {last_date.date() if last_date is not None else 'ever'}"
        elif np.isnan(values["cagr_3y"]):
            reason = "Not scored: less than 3 years of NAV history"
        elif any(np.isnan(values[m]) for m in config.SCORE_WEIGHTS):
            reason = "Not scored: not enough daily NAVs in the last 3 years"
        rows.append({
            "as_of_date": as_of,
            "scheme_code": int(scheme.scheme_code),
            "scheme_name": scheme.scheme_name,
            "amc": scheme.amc,
            "category": scheme.category,
            "is_benchmark": is_benchmark,
            "benchmark_code": bench_code,
            "nav_date": last_date.date() if last_date is not None else None,
            "nav": float(fund.iloc[-1]) if len(fund) else None,
            **values,
            "eligible": reason is None,
            "ineligible_reason": reason,
        })

    frame = metrics.score_categories(pd.DataFrame(rows))
    for column in ("benchmark_code", "rank_in_category", "category_size", "quartile"):
        frame[column] = frame[column].astype("Int64")
    bench_cagr = {int(r.scheme_code): r.cagr_3y for r in frame[frame["is_benchmark"]].itertuples()}
    frame["benchmark_name"] = frame["benchmark_code"].map(lambda c: config.BENCHMARK_NAMES.get(c) if pd.notna(c) else None)
    frame["benchmark_cagr_3y"] = frame["benchmark_code"].map(lambda c: bench_cagr.get(int(c)) if pd.notna(c) else None)
    frame["beats_benchmark_3y"] = [
        (bool(c > b) if (pd.notna(c) and b is not None and pd.notna(b)) else None)
        for c, b in zip(frame["cagr_3y"], frame["benchmark_cagr_3y"])
    ]
    frame["verdict"] = [
        metrics.verdict(row, row["benchmark_name"], row["benchmark_cagr_3y"] if pd.notna(row["benchmark_cagr_3y"]) else np.nan)
        for _, row in frame.iterrows()
    ]

    summary = _category_summary(frame, as_of)
    funds = frame[~frame["is_benchmark"]]
    latest_cols = [c.name for c in db.scorecard_latest.columns]
    metric_cols = [c.name for c in db.metrics.columns]

    with engine.begin() as conn:
        db.upsert(conn, db.metrics, db.records(frame[metric_cols]), ["as_of_date", "scheme_code"])
        db.upsert(conn, db.category_summary, db.records(summary), ["as_of_date", "category"])
        conn.execute(db.scorecard_latest.delete())
        if len(funds):
            conn.execute(db.scorecard_latest.insert(), db.records(funds[latest_cols]))

    ranked = funds[latest_cols].sort_values(["category", "rank_in_category"])
    _save_csv(ranked, "scores", f"scorecard_{as_of}.csv", out_dir)
    _save_csv(summary, "scores", f"category_summary_{as_of}.csv", out_dir)

    scored = int(funds["eligible"].sum())
    print(f"Scored {scored} of {len(funds)} funds as of {as_of}.")
    print(summary.to_string(index=False))
    return {"as_of": str(as_of), "funds": len(funds), "scored": scored}


def _category_summary(frame, as_of):
    records = []
    funds = frame[~frame["is_benchmark"] & frame["eligible"]]
    benchmarks = frame[frame["is_benchmark"]].set_index("scheme_code")
    for category, group in funds.groupby("category"):
        code = config.BENCHMARKS.get(category)
        bench = benchmarks.loc[code] if code in benchmarks.index else None
        beats = group["beats_benchmark_3y"].dropna()
        records.append({
            "as_of_date": as_of,
            "category": category,
            "benchmark_name": config.BENCHMARK_NAMES.get(code),
            "funds_scored": len(group),
            "median_cagr_3y": group["cagr_3y"].median(),
            "median_sharpe_3y": group["sharpe_3y"].median(),
            "median_max_drawdown_3y": group["max_drawdown_3y"].median(),
            "benchmark_cagr_3y": bench["cagr_3y"] if bench is not None else None,
            "benchmark_sharpe_3y": bench["sharpe_3y"] if bench is not None else None,
            "benchmark_max_drawdown_3y": bench["max_drawdown_3y"] if bench is not None else None,
            "share_beating_benchmark_3y": float(beats.astype(bool).mean()) if len(beats) else None,
        })
    return pd.DataFrame(records, columns=[c.name for c in db.category_summary.columns])
