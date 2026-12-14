"""
run_pipeline.py - run bronze and/or silver from the command line (GitHub Actions)
and send the same Snowflake email the Azure Function sends.

    python run_pipeline.py load              # bronze only
    python run_pipeline.py silver            # silver only (LOAD_MODE decides full / incremental)
    python run_pipeline.py silver-full       # silver, forced full rebuild
    python run_pipeline.py load-and-silver   # bronze, then silver (default)

LOAD_MODE=incremental limits bronze and silver to new data (default is a full load).
The email is sent whether the run succeeds or fails; the exit code still shows failure.
"""

import logging
import sys

from notifier import notify_run

MODES = ("load", "silver", "silver-full", "load-and-silver")


def main(mode: str) -> None:
    if mode not in MODES:
        raise SystemExit(f"mode must be one of: {' | '.join(MODES)}")

    results, silver_lines, error = [], [], None
    try:
        if mode in ("load", "load-and-silver"):
            from loader import run_load
            results = run_load()
        if mode in ("silver", "silver-full", "load-and-silver"):
            from silver import run_silver
            silver_lines = run_silver(full_refresh=True if mode == "silver-full" else None)
    except Exception as exc:
        error = exc
        results = getattr(exc, "results", results)  # per-file results of a failed bronze run
        logging.exception("Pipeline failed")
        raise
    finally:
        notify_run(results, silver_lines, error)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main(sys.argv[1] if len(sys.argv) > 1 else "load-and-silver")
    logging.info("Done")
