#!/usr/bin/env python3
"""Download and convert clean public-data days (Phase 0 item 4).

Usage: python scripts/ingest_public.py 2026-09-15 2026-09-16
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingest.book_replay import verify_replay
from ingest.convert import convert_day
from ingest.holdout import load_holdout
from ingest.sources import (download_binance_aggtrades, download_hf_file,
                            plan_day)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dates", nargs="+", help="UTC dates YYYY-MM-DD")
    parser.add_argument("--holdout", default="config/holdout.json")
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--delete-raw", action="store_true",
                        help="delete raw archives after verified conversion (default: keep)")
    parser.add_argument("--min-replay-rate", type=float, default=0.95,
                        help="minimum exact-checkpoint fraction required to convert")
    parser.add_argument("--skip-download", action="store_true")
    args = parser.parse_args()

    holdout = load_holdout(args.holdout)
    holdout.check(*args.dates)  # refuses sealed days before any network call
    raw_root = args.data_root / "raw"
    parsed_root = args.data_root / "parsed"
    summaries = []

    for date in args.dates:
        files = plan_day(date, raw_root)
        if not args.skip_download:
            for item in files:
                if item.already_complete():
                    print(f"[{date}] skip {item.name}: already downloaded and size verified")
                    continue
                if item.name.startswith("binance/"):
                    download_binance_aggtrades(date, item.size, item.destination)
                else:
                    download_hf_file(item.name, item.size, item.destination)
                print(f"[{date}] downloaded {item.destination} ({item.size:,} bytes)")
        clob_path = raw_root / date / f"BTC_clob.jsonl.gz"
        replay = verify_replay(clob_path)
        rate = (replay["n_matched"] / replay["n_checks"]
                if replay["n_checks"] else 0.0)
        print(f"[{date}] book replay checks={replay['n_checks']} "
              f"matched={replay['n_matched']} exact_rate={rate:.4f} "
              f"gaps={replay['n_gaps']}")
        if rate < args.min_replay_rate:
            print(f"[{date}] replay integrity below {args.min_replay_rate:.2f}; "
                  "keeping raw files, refusing to convert or delete")
            print(json.dumps(replay["checks"][:5], indent=2, default=str))
            summaries.append({"date": date, "replay": replay, "converted": False})
            continue

        result = convert_day(date, raw_root, parsed_root, delete_raw=args.delete_raw)
        summaries.append(result)
        print(f"[{date}] converted: {json.dumps(result['rows'])}")
        print(f"[{date}] raw archives kept: {', '.join(str(p) for p in raw_root.glob(f'{date}/*'))}"
              if not args.delete_raw else
              f"[{date}] deleted raw: {', '.join(result['deleted_raw'])}")

    print("=== ingest summary ===")
    print(json.dumps(summaries, indent=2))


if __name__ == "__main__":
    main()
