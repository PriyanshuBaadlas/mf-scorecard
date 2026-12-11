"""End-to-end runs of the four pipeline steps on SQLite with the synthetic market."""
import datetime as dt
import os

import pandas as pd
import pytest

from conftest import BENCHMARK_FUNDS, FUNDS, amfi_text, fake_fetch, make_market
from mfscore import config, db, pipeline

DAY1 = dt.date(2026, 2, 27)       # Friday: NAVs in the AMFI file
RUN1 = dt.date(2026, 2, 28)       # Saturday 06:00 run


def read(engine, sql, **params):
    with engine.begin() as conn:
        return db.read_frame(conn, sql, params)


def full_run(engine, market, nav_day, run_day, fetch=None):
    pipeline.refresh_universe(engine, text=amfi_text(market, nav_day))
    fetch = fetch or fake_fetch(market)
    pipeline.backfill_history(engine, fetch=fetch, today=run_day, pause=0)
    pipeline.check_quality(engine, today=run_day)
    return pipeline.compute_scorecard(engine, today=run_day), fetch


def test_first_run_scores_funds_against_category_and_index(engine, market):
    result, fetch = full_run(engine, market, DAY1, RUN1)
    assert result == {"as_of": "2026-02-27", "funds": len(FUNDS), "scored": len(FUNDS) - 1}
    assert {code for code, _ in fetch.calls} == set(FUNDS) | set(BENCHMARK_FUNDS)
    assert [code for code, _ in fetch.calls][:4] == sorted(BENCHMARK_FUNDS)     # benchmarks first

    card = read(engine, "SELECT * FROM mf_scorecard_latest").set_index("scheme_code")
    assert set(card.index) == set(FUNDS)                          # benchmarks are not in the scorecard
    large = card[card["category"] == "Large Cap"].dropna(subset=["rank_in_category"])
    assert list(large.sort_values("rank_in_category").index) == [900001, 900002, 900003]
    assert card.loc[900001, "quartile"] == 1 and card.loc[900001, "category_size"] == 3
    assert bool(card.loc[900001, "beats_benchmark_3y"]) is True
    assert bool(card.loc[900003, "beats_benchmark_3y"]) is False
    assert card.loc[900001, "consistency_3y"] > 0.9 and card.loc[900003, "consistency_3y"] < 0.1
    assert card.loc[900001, "beta_3y"] == pytest.approx(1.0, abs=0.05)
    assert card.loc[900001, "benchmark_name"] == "Nifty 50"
    assert card.loc[900011, "benchmark_name"] == "Nifty Midcap 150"
    assert card.loc[900001, "verdict"].startswith("Top quartile (1 of 3 Large Cap funds). 3-yr return")
    assert card.loc[900004, "verdict"] == "Not scored: less than 3 years of NAV history"
    assert pd.isna(card.loc[900004, "score"])

    summary = read(engine, "SELECT * FROM mf_category_summary").set_index("category")
    assert summary.loc["Large Cap", "funds_scored"] == 3
    assert summary.loc["Large Cap", "share_beating_benchmark_3y"] == pytest.approx(
        large["beats_benchmark_3y"].astype(bool).mean())
    assert summary.loc["Large Cap", "benchmark_cagr_3y"] == pytest.approx(card.loc[900001, "benchmark_cagr_3y"])

    files = sorted(os.listdir(os.path.join(config.DATA_DIR, "scores")))
    assert files == ["category_summary_2026-02-27.csv", "scorecard_2026-02-27.csv"]
    assert os.path.exists(os.path.join(config.DATA_DIR, "universe", "universe_2026-02-27.csv"))


def test_daily_runs_are_incremental(engine, market):
    full_run(engine, market, DAY1, RUN1)
    rows_before = read(engine, "SELECT COUNT(*) AS n FROM mf_nav")["n"][0]

    # Next trading day: one AMFI download, no history requests.
    day2, run2 = dt.date(2026, 3, 2), dt.date(2026, 3, 3)
    later = make_market(end="2026-03-02")
    result, fetch = full_run(engine, later, day2, run2)
    assert fetch.calls == []
    assert result["as_of"] == "2026-03-02"
    rows_after = read(engine, "SELECT COUNT(*) AS n FROM mf_nav")["n"][0]
    assert rows_after - rows_before == len(FUNDS) + len(BENCHMARK_FUNDS)
    history_to = read(engine, "SELECT history_to FROM mf_schemes WHERE scheme_code = 900001")["history_to"][0]
    assert str(history_to) == "2026-03-02"
    # scores are kept per day, the latest table holds only the newest day
    assert read(engine, "SELECT COUNT(DISTINCT as_of_date) AS n FROM mf_metrics")["n"][0] == 2
    assert set(read(engine, "SELECT DISTINCT as_of_date FROM mf_scorecard_latest")["as_of_date"].astype(str)) == {"2026-03-02"}


def test_gap_is_refilled_from_history(engine, market):
    full_run(engine, market, DAY1, RUN1)
    # The pipeline was off for two weeks; the AMFI file only has the newest day.
    later = make_market(end="2026-03-13")
    result, fetch = full_run(engine, later, dt.date(2026, 3, 13), dt.date(2026, 3, 14))
    assert {code for code, _ in fetch.calls} == set(FUNDS) | set(BENCHMARK_FUNDS)
    assert all(str(start) == "2026-02-27" for _, start in fetch.calls)          # only the missing part
    navs = read(engine, "SELECT nav_date FROM mf_nav WHERE scheme_code = 900001 AND nav_date > :d", d=DAY1)
    assert len(navs) == 10                                                     # every business day filled
    assert result["as_of"] == "2026-03-13"


def test_rerun_does_not_duplicate(engine, market):
    full_run(engine, market, DAY1, RUN1)
    counts = {t: read(engine, f"SELECT COUNT(*) AS n FROM {t}")["n"][0]
              for t in ["mf_nav", "mf_metrics", "mf_category_summary", "mf_scorecard_latest", "mf_schemes"]}
    full_run(engine, market, DAY1, RUN1)
    again = {t: read(engine, f"SELECT COUNT(*) AS n FROM {t}")["n"][0] for t in counts}
    assert again == counts


def test_stale_data_stops_the_run(engine, market):
    pipeline.refresh_universe(engine, text=amfi_text(market, DAY1))
    pipeline.backfill_history(engine, fetch=fake_fetch(market), today=RUN1, pause=0)
    with pytest.raises(RuntimeError, match="data_freshness"):
        pipeline.check_quality(engine, today=dt.date(2026, 3, 20))
    log = read(engine, "SELECT check_name, status FROM mf_quality_log")
    assert ("data_freshness", "fail") in set(map(tuple, log.values.tolist()))


def test_missing_benchmark_and_small_universe_fail(engine, market, monkeypatch):
    monkeypatch.setattr(config, "MIN_UNIVERSE", 50)
    pipeline.refresh_universe(engine, text=amfi_text(market, DAY1))
    with pytest.raises(RuntimeError, match="universe_size"):
        pipeline.check_quality(engine, today=RUN1)


def test_one_failed_download_does_not_stop_the_backfill(engine, market):
    pipeline.refresh_universe(engine, text=amfi_text(market, DAY1))
    summary = pipeline.backfill_history(engine, fetch=fake_fetch(market, fail_codes={900002}), today=RUN1, pause=0)
    assert summary["failed"] == 1 and summary["loaded"] == len(FUNDS) + len(BENCHMARK_FUNDS) - 1
    # retried on the next run
    retry = fake_fetch(market)
    pipeline.backfill_history(engine, fetch=retry, today=RUN1, pause=0)
    assert [code for code, _ in retry.calls] == [900002]


def test_widespread_download_failure_fails_the_task(engine, market):
    pipeline.refresh_universe(engine, text=amfi_text(market, DAY1))
    every = set(FUNDS) | set(BENCHMARK_FUNDS)
    with pytest.raises(RuntimeError, match="back-fill failed"):
        pipeline.backfill_history(engine, fetch=fake_fetch(market, fail_codes=every), today=RUN1, pause=0)


def test_big_one_day_move_is_a_warning(engine, market):
    pipeline.refresh_universe(engine, text=amfi_text(market, DAY1))
    pipeline.backfill_history(engine, fetch=fake_fetch(market), today=RUN1, pause=0)
    with engine.begin() as conn:
        conn.execute(db.nav.update().where(db.nav.c.scheme_code == 900002).where(db.nav.c.nav_date == DAY1)
                     .values(nav=db.nav.c.nav * 1.4))
    results = {name: status for name, status, _ in pipeline.check_quality(engine, today=RUN1)}
    assert results["daily_moves"] == "warn"
    assert "fail" not in results.values()


def test_closed_scheme_is_deactivated(engine, market):
    full_run(engine, market, DAY1, RUN1)
    gone = {code: market[code] for code in market if code != 900012}     # 900012 merged away
    pipeline.refresh_universe(engine, text=amfi_text(gone, DAY1))
    active = read(engine, "SELECT scheme_code, is_active FROM mf_schemes").set_index("scheme_code")["is_active"]
    assert not bool(active[900012]) and bool(active[900011])
