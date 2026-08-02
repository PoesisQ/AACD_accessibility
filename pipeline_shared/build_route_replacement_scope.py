from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.multi_region_route_scope import (
    EXEC_PLAN_PATH,
    FIELDS,
    repo_rel,
    sha256_file,
    validate_simpoints,
    validate_stations,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build one exact replacement route scope from current validated station evidence."
    )
    parser.add_argument("--prior-scope", type=Path, required=True)
    parser.add_argument("--task-key", required=True)
    parser.add_argument("--route-run-label", required=True)
    parser.add_argument("--output-manifest", type=Path, required=True)
    parser.add_argument("--progress-json", type=Path, required=True)
    parser.add_argument("--qa-json", type=Path, required=True)
    return parser.parse_args()


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def safe_label(value: str) -> str:
    if not value or Path(value).name != value or any(char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-" for char in value):
        raise ValueError(f"Unsafe route label: {value!r}")
    return value


def main() -> None:
    args = parse_args()
    label = safe_label(args.route_run_label)
    prior = [row for row in read_csv(args.prior_scope) if row["task_key"] == args.task_key]
    if len(prior) != 1:
        raise ValueError(f"Expected one prior scope row for {args.task_key}, found {len(prior)}.")
    base = prior[0]
    iso3 = base["country_code"].strip().upper()
    station_type = base["station_type"].strip().upper()
    if iso3 in {"USA", "PRK"}:
        raise ValueError(f"Excluded country cannot enter replacement scope: {iso3}.")

    coverage_path = REPO_ROOT / base["coverage_csv"]
    inventory_qa_path = REPO_ROOT / base["source_inventory_qa_json"]
    inventory_qa = json.loads(inventory_qa_path.read_text(encoding="utf-8"))
    if inventory_qa.get("status") != "completed" or int(inventory_qa.get("error_count") or 0):
        raise ValueError("Current source-inventory QA is not clean and completed.")
    coverage = [
        row for row in read_csv(coverage_path)
        if row["country_code"].strip().upper() == iso3
        and row["station_type"].strip().upper() == station_type
    ]
    if len(coverage) != 1 or coverage[0]["status"] != "accepted_rows":
        raise ValueError(f"Current positive coverage row is missing or ambiguous for {iso3}/{station_type}.")

    simpoints_path = REPO_ROOT / base["simpoints_csv"]
    simpoints_qa_path = REPO_ROOT / base["simpoints_qa_json"]
    origin_rows, country_name, simpoints_hash = validate_simpoints(
        simpoints_path, simpoints_qa_path, iso3
    )
    station_rows_expected = int(coverage[0]["valid_station_count"])
    stations_path = REPO_ROOT / coverage[0]["merged_station_table"]
    station_rows, stations_hash = validate_stations(
        stations_path, iso3, station_type, station_rows_expected
    )
    candidate_rows = origin_rows * min(2, station_rows)
    matching_root = stations_path.parent.parent / "Matching" / label
    matching_path = matching_root / f"nearest_{iso3.lower()}_{station_type.lower()}_two.csv"
    route_root = stations_path.parent.parent / "RouteCal" / label
    row: dict[str, object] = {
        **base,
        "country_name": country_name,
        "origin_rows": origin_rows,
        "station_rows": station_rows,
        "candidate_rows": candidate_rows,
        "expected_http_requests": origin_rows,
        "expected_route_elements": candidate_rows,
        "simpoints_sha256": simpoints_hash,
        "stations_csv": repo_rel(stations_path),
        "stations_sha256": stations_hash,
        "matching_csv": repo_rel(matching_path),
        "matching_sha256": "",
        "matching_progress_json": repo_rel(matching_path.with_suffix(".progress.json")),
        "matching_qa_json": repo_rel(matching_path.with_suffix(".qa.json")),
        "route_all_csv": repo_rel(route_root / f"{iso3.lower()}_{station_type.lower()}_with_time_all.csv"),
        "route_best_csv": repo_rel(route_root / f"{iso3.lower()}_{station_type.lower()}_best_time.csv"),
        "route_progress_json": repo_rel(route_root / f"route_{iso3.lower()}_{station_type.lower()}_with_time.progress.json"),
        "route_qa_json": repo_rel(route_root / f"route_{iso3.lower()}_{station_type.lower()}_with_time.qa.json"),
        "route_run_label": label,
        "status": "inputs_validated",
        "notes": "single_task_source_refresh;explicit_positive_coverage;current_station_and_simpoint_hashes_frozen",
    }
    write_csv(args.output_manifest, FIELDS, [row])
    created = timestamp_utc()
    qa = {
        "schema_version": "1.0",
        "task_id": f"route_replacement_scope_{created.replace(':', '-')}",
        "stage": "route_input_scope",
        "country_code": iso3,
        "region_group": base["region_group"],
        "station_type": station_type,
        "status": "completed",
        "created_at_utc": created,
        "input_files": [repo_rel(args.prior_scope), repo_rel(coverage_path), repo_rel(inventory_qa_path)],
        "output_files": [repo_rel(args.output_manifest)],
        "input_row_count": 1,
        "output_row_count": 1,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "task_count": 1,
        "origin_task_rows": origin_rows,
        "station_rows_across_tasks": station_rows,
        "candidate_rows": candidate_rows,
        "expected_http_requests": origin_rows,
        "expected_route_elements": candidate_rows,
        "route_run_label": label,
        "task_manifest_sha256": sha256_file(args.output_manifest),
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(args.progress_json, {
        **qa,
        "started_at_utc": created,
        "total_items": 1,
        "processed_items": 1,
        "success_count": 1,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": args.task_key,
        "errors_tail": [],
        "message": "Validated one exact source-refresh replacement route task.",
    })


if __name__ == "__main__":
    main()
