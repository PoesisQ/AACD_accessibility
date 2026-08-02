from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Wait for a fresh scheduler progress/state pair before enabling its watchdog."
    )
    parser.add_argument("--progress-json", type=Path, required=True)
    parser.add_argument("--state-csv", type=Path, required=True)
    parser.add_argument("--expected-rows", type=int, required=True)
    parser.add_argument("--timeout-sec", type=int, default=90)
    parser.add_argument("--max-age-sec", type=int, default=120)
    return parser.parse_args()


def ready(progress_path: Path, state_path: Path, expected_rows: int, max_age_sec: int) -> bool:
    if not progress_path.is_file() or not state_path.is_file():
        return False
    now = time.time()
    if now - progress_path.stat().st_mtime > max_age_sec or now - state_path.stat().st_mtime > max_age_sec:
        return False
    try:
        progress = json.loads(progress_path.read_text(encoding="utf-8"))
        with state_path.open("r", encoding="utf-8-sig", newline="") as handle:
            rows = list(csv.DictReader(handle))
    except (OSError, ValueError, csv.Error):
        return False
    return progress.get("status") in {"running", "completed"} and len(rows) == expected_rows


def main() -> None:
    args = parse_args()
    if args.expected_rows <= 0 or args.timeout_sec <= 0 or args.max_age_sec <= 0:
        raise ValueError("Expected rows and timing limits must be positive.")
    deadline = time.monotonic() + args.timeout_sec
    while True:
        if ready(args.progress_json, args.state_csv, args.expected_rows, args.max_age_sec):
            print("scheduler_ready")
            return
        if time.monotonic() >= deadline:
            raise TimeoutError("Fresh scheduler progress/state evidence did not appear before timeout.")
        time.sleep(2)


if __name__ == "__main__":
    main()
