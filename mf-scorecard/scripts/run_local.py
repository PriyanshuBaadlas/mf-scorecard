"""Run the pipeline on a laptop without Docker or Airflow (SQLite database).

    python scripts/run_local.py                      # all four steps
    python scripts/run_local.py --limit 20           # quick trial: history for 20 funds only
    python scripts/run_local.py --steps score        # re-score from stored data
    python scripts/run_local.py --db postgresql://user:pass@localhost:5432/mf_db

Results: data/local.db (tables) and CSV files under data/.
"""
import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))

from mfscore import config, db, pipeline  # noqa: E402

STEPS = ["universe", "backfill", "quality", "score"]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default=f"sqlite:///{(ROOT / 'data' / 'local.db').as_posix()}")
    parser.add_argument("--steps", default="all", help=f"comma list of {STEPS} or 'all'")
    parser.add_argument("--limit", type=int, default=None, help="max funds to back-fill this run")
    parser.add_argument("--data-dir", default=str(ROOT / "data"))
    args = parser.parse_args()

    steps = STEPS if args.steps == "all" else [s.strip() for s in args.steps.split(",")]
    os.makedirs(args.data_dir, exist_ok=True)
    config.DATA_DIR = args.data_dir
    engine = db.get_engine(args.db)
    db.create_tables(engine)

    if "universe" in steps:
        print("\n== 1. refresh_universe ==")
        pipeline.refresh_universe(engine)
    if "backfill" in steps:
        print("\n== 2. backfill_history ==")
        pipeline.backfill_history(engine, limit=args.limit)
    if "quality" in steps:
        print("\n== 3. check_quality ==")
        try:
            pipeline.check_quality(engine)
        except RuntimeError as error:
            print(f"Quality check failed: {error}")
            if "score" in steps:
                print("Stopping before scoring, as the Airflow DAG would.")
            return 1
    if "score" in steps:
        print("\n== 4. compute_scorecard ==")
        pipeline.compute_scorecard(engine)
    return 0


if __name__ == "__main__":
    sys.exit(main())
