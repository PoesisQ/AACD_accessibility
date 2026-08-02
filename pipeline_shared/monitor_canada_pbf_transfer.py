"""Monitor the authorized Canada PBF transfer and emit durable progress/QA."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Dict


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
DEFAULT_FILE = REPO_ROOT / "USA_Canada/MapData/OSM/canada-latest.osm.pbf"
DEFAULT_PROGRESS = ROOT / "canada_pbf_transfer.progress.json"
DEFAULT_QA = ROOT / "canada_pbf_transfer.qa.json"
EXPECTED_BYTES = 6_406_355_131
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-file", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--expected-bytes", type=int, default=EXPECTED_BYTES)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--poll-sec", type=int, default=30)
    parser.add_argument("--stale-fail-sec", type=int, default=1800)
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def payload(
    *,
    args: argparse.Namespace,
    task_id: str,
    started_at: str,
    started: float,
    status: str,
    size: int,
    message: str,
    phase: str,
    error: str = "",
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "raw_file_transfer",
        "country_code": "CAN",
        "region_group": "USA_Canada",
        "station_type": "ALL",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            "/root/AAACDEIM/USA_Canada/MapData/OSM/canada-latest.osm.pbf"
        ],
        "output_files": [repo_rel(args.local_file), repo_rel(args.qa_json)],
        "total_items": args.expected_bytes,
        "processed_items": min(size, args.expected_bytes),
        "success_count": args.expected_bytes if status == "completed" else 0,
        "failure_count": 1 if status == "failed" else 0,
        "skipped_count": 0,
        "last_processed_id": repo_rel(args.local_file),
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(size / elapsed * 60.0, 3) if size and elapsed else 0.0,
        "estimated_remaining_sec": (
            int((args.expected_bytes - size) / (size / elapsed))
            if size and elapsed and size < args.expected_bytes
            else 0 if size == args.expected_bytes else None
        ),
        "checkpoint_files": [repo_rel(args.local_file)] if args.local_file.exists() else [],
        "errors_tail": [error] if error else [],
        "message": message,
        "phase": phase,
        "expected_size_bytes": args.expected_bytes,
        "observed_size_bytes": size,
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    if args.poll_sec < 5 or args.stale_fail_sec < args.poll_sec * 2:
        raise ValueError("Invalid transfer monitor timing.")
    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"canada_pbf_transfer_{started_at.replace(':', '-')}"
    last_size = -1
    last_growth = time.monotonic()
    while True:
        size = args.local_file.stat().st_size if args.local_file.is_file() else 0
        if size > args.expected_bytes:
            error = f"Local file exceeds expected bytes: {size}/{args.expected_bytes}."
            atomic_write_json(
                args.progress_json,
                payload(
                    args=args,
                    task_id=task_id,
                    started_at=started_at,
                    started=started,
                    status="failed",
                    size=size,
                    message=error,
                    phase="transfer",
                    error=error,
                ),
            )
            raise RuntimeError(error)
        if size != last_size:
            last_size = size
            last_growth = time.monotonic()
        atomic_write_json(
            args.progress_json,
            payload(
                args=args,
                task_id=task_id,
                started_at=started_at,
                started=started,
                status="running",
                size=size,
                message=f"Transferred {size}/{args.expected_bytes} bytes.",
                phase="transfer",
            ),
        )
        if size == args.expected_bytes:
            break
        if time.monotonic() - last_growth > args.stale_fail_sec:
            error = f"Transfer size did not advance for {args.stale_fail_sec} seconds."
            atomic_write_json(
                args.progress_json,
                payload(
                    args=args,
                    task_id=task_id,
                    started_at=started_at,
                    started=started,
                    status="failed",
                    size=size,
                    message=error,
                    phase="transfer",
                    error=error,
                ),
            )
            raise RuntimeError(error)
        time.sleep(args.poll_sec)

    digest = hashlib.sha256()
    hashed = 0
    last_update = time.monotonic()
    with args.local_file.open("rb") as handle:
        for block in iter(lambda: handle.read(4 * 1024 * 1024), b""):
            digest.update(block)
            hashed += len(block)
            if time.monotonic() - last_update >= args.poll_sec:
                atomic_write_json(
                    args.progress_json,
                    payload(
                        args=args,
                        task_id=task_id,
                        started_at=started_at,
                        started=started,
                        status="running",
                        size=size,
                        message=f"Hashing verified-size PBF: {hashed}/{size} bytes.",
                        phase="sha256",
                    ),
                )
                last_update = time.monotonic()
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "raw_file_transfer",
        "country_code": "CAN",
        "region_group": "USA_Canada",
        "station_type": "ALL",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            "/root/AAACDEIM/USA_Canada/MapData/OSM/canada-latest.osm.pbf"
        ],
        "output_files": [repo_rel(args.local_file)],
        "input_row_count": 1,
        "output_row_count": 1,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "expected_size_bytes": args.expected_bytes,
        "actual_size_bytes": size,
        "local_sha256": digest.hexdigest(),
        "remote_sha256_comparison_status": "pending",
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Raw PBF transfer is size-complete and locally hashed.",
            "A separate remote sha256sum comparison is required before road sampling.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            status="completed",
            size=size,
            message="Canada PBF transfer reached expected size and local SHA-256 completed.",
            phase="completed",
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
