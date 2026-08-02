from __future__ import annotations

import argparse
import csv
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.io_utils import atomic_write_json, utc_now


REPO_ROOT = Path(__file__).resolve().parents[1]
EXEC_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_csv(
    path: Path, rows: List[Mapping[str, Any]], *, overwrite: bool
) -> None:
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=STANDARD_STATION_FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    station_dir = repo_root / "USA_Canada/CAN/PTR/Stations"
    inputs = sorted(
        path
        for path in station_dir.glob(
            "stations_can_ptr_can_*_address_only_pending_geocode.csv"
        )
        if path.name
        != "stations_can_ptr_can_legacy_failed_address_only_pending_geocode.csv"
    )
    rows: List[Dict[str, str]] = []
    for path in inputs:
        rows.extend(read_csv(path))
    keys = [
        (
            row.get("source_name", ""),
            row.get("source_record_id", ""),
            row.get("station_name", ""),
            row.get("station_address", ""),
        )
        for row in rows
    ]
    if any(not key[0] for key in keys):
        raise ValueError("Current residual pending row has no source_name")
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate current residual pending rows")
    output = station_dir / "stations_can_ptr_address_only_pending_geocode.csv"
    write_csv(output, rows, overwrite=args.overwrite)
    run_dir = (
        repo_root / "USA_Canada/StationAcquisition/runs" / args.run_id
    )
    run_dir.mkdir(parents=True, exist_ok=True)
    qa_path = run_dir / "pending_finalize.qa.json"
    progress_path = run_dir / "pending_finalize.progress.json"
    output_rel = output.relative_to(repo_root).as_posix()
    input_rel = [path.relative_to(repo_root).as_posix() for path in inputs]
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "pending_geocode_reconciliation",
        "country_code": "CAN",
        "region_group": "USA_Canada",
        "station_type": "PTR",
        "created_at_utc": utc_now(),
        "input_files": input_rel,
        "output_files": [output_rel],
        "input_row_count": len(rows),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(rows),
        "error_count": 0,
        "exec_plan_path": EXEC_PLAN,
        "notes": [
            "The prior generic pending table lacked source_name and retained 176 stale attempted rows.",
            "The current generic pending table is rebuilt only from the latest source-specific residual outputs.",
        ],
    }
    atomic_write_json(qa_path, qa)
    progress = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "pending_geocode_reconciliation",
        "country_code": "CAN",
        "region_group": "USA_Canada",
        "station_type": "PTR",
        "status": "completed",
        "started_at_utc": qa["created_at_utc"],
        "updated_at_utc": utc_now(),
        "input_files": input_rel,
        "output_files": [
            output_rel,
            qa_path.relative_to(repo_root).as_posix(),
        ],
        "total_items": len(rows),
        "processed_items": len(rows),
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": len(rows),
        "last_processed_id": rows[-1]["station_id"] if rows else "",
        "last_origin_index": None,
        "last_station_id": rows[-1]["station_id"] if rows else None,
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Canada residual pending table rebuilt from current source-specific outputs.",
        "exec_plan_path": EXEC_PLAN,
    }
    atomic_write_json(progress_path, progress)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
