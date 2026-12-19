#!/usr/bin/env python3
"""Run the full-day approved training collection and analysis.

Usage:
    PYTHONPATH=src .venv/bin/python scripts/run_phase3_full.py collect
    PYTHONPATH=src .venv/bin/python scripts/run_phase3_full.py analyze
    PYTHONPATH=src .venv/bin/python scripts/run_phase3_full.py all

Only 2026-09-15..19 are passed to the full-day job.  The sealed holdout is
never listed or opened, and 2026-11-28 remains CLOB-only elsewhere.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from crossedge_v2.full_analysis import FULL_TRAINING_DATES  # noqa: E402
from crossedge_v2.full_report import run_full_analysis  # noqa: E402
from crossedge_v2.full_training import (  # noqa: E402
    FullReplayConfig,
    collect_all_days,
)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("collect", "analyze", "all"))
    parser.add_argument("--workers", type=int, default=5)
    args = parser.parse_args()
    config = FullReplayConfig(dates=FULL_TRAINING_DATES)
    if args.action in ("collect", "all"):
        summaries = collect_all_days(ROOT, config, max_workers=args.workers)
        print(json.dumps(summaries, indent=2, sort_keys=True))
    if args.action in ("analyze", "all"):
        payload = run_full_analysis(ROOT, replay_config=config)
        print(json.dumps({
            "engine_a": payload["engine_a"]["selected"],
            "engine_b": payload["engine_b"]["selected"],
            "report": str(ROOT / config.report_path),
        }, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
