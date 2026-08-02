"""Freeze the exact country set whose simulated origins require road recovery."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


AUTOMATION_ROOT = (
    REPO_ROOT / "pipeline_shared" / "route_automation" / "multi_region_20260730"
)
DEFAULT_AUDIT = AUTOMATION_ROOT / "multi_region_simpoint_sampling_method_audit.csv"
DEFAULT_TASKS = AUTOMATION_ROOT / "multi_region_route_input_scope.csv"
DEFAULT_OUTPUT = AUTOMATION_ROOT / "multi_region_simpoint_repair_country_scope.csv"
DEFAULT_PROGRESS = DEFAULT_OUTPUT.with_suffix(".progress.json")
DEFAULT_QA = DEFAULT_OUTPUT.with_suffix(".qa.json")
EXEC_PLAN_PATH = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)
OUTPUT_FIELDS = [
    "region_group",
    "country_code",
    "original_sampling_classification",
    "original_simpoints_csv",
    "original_simpoints_qa_json",
    "original_point_rows",
    "affected_route_task_count",
    "affected_task_origin_rows",
    "affected_route_elements",
    "repair_required",
]
EXPECTED_COUNTRY_COUNT = 79
EXPECTED_TASK_COUNT = 198


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sampling-audit", type=Path, default=DEFAULT_AUDIT)
    parser.add_argument("--task-scope", type=Path, default=DEFAULT_TASKS)
    parser.add_argument("--output-csv", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def truthy(value: object) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes"}


def progress_payload(
    *,
    args: argparse.Namespace,
    task_id: str,
    started_at: str,
    started: float,
    total: int,
    processed: int,
    success: int,
    status: str,
    message: str,
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simpoint_repair_country_scope_freeze",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "ALL",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.sampling_audit),
            repo_rel(args.task_scope),
        ],
        "output_files": [repo_rel(args.output_csv), repo_rel(args.qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": success,
        "failure_count": 0,
        "skipped_count": max(processed - success, 0),
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed / elapsed * 60.0, 3)
        if processed and elapsed
        else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.output_csv)]
        if args.output_csv.exists()
        else [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    for path in (args.output_csv, args.progress_json, args.qa_json):
        if path.exists() and not args.overwrite:
            raise FileExistsError(
                f"Refusing to replace {repo_rel(path)} without --overwrite."
            )
    audit_rows = read_csv(args.sampling_audit)
    task_rows = read_csv(args.task_scope)
    if not audit_rows or not task_rows:
        raise ValueError("Sampling audit and task scope must both be non-empty.")

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"simpoint_repair_scope_{started_at.replace(':', '-')}"
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(audit_rows),
            processed=0,
            success=0,
            status="running",
            message="Freezing countries that failed the original road-sampling gate.",
        ),
    )

    invalid = [
        row
        for row in audit_rows
        if not truthy(row.get("canonical_road_sampling_acceptable"))
    ]
    invalid_keys = {
        (row["region_group"].strip(), row["country_code"].strip().upper())
        for row in invalid
    }
    if len(invalid_keys) != len(invalid):
        raise ValueError("Original sampling audit contains duplicate invalid countries.")
    tasks_by_country: Dict[tuple[str, str], List[Dict[str, str]]] = {}
    for task in task_rows:
        key = (
            task["region_group"].strip(),
            task["country_code"].strip().upper(),
        )
        tasks_by_country.setdefault(key, []).append(task)
    missing_task_countries = sorted(invalid_keys - set(tasks_by_country))
    if missing_task_countries:
        raise ValueError(
            f"Invalid countries missing from route scope: {missing_task_countries}"
        )

    output: List[Dict[str, object]] = []
    for row in sorted(
        invalid,
        key=lambda item: (item["region_group"], item["country_code"]),
    ):
        key = (row["region_group"].strip(), row["country_code"].strip().upper())
        affected = tasks_by_country[key]
        output.append(
            {
                "region_group": key[0],
                "country_code": key[1],
                "original_sampling_classification": row[
                    "sampling_classification"
                ],
                "original_simpoints_csv": row["simpoints_csv"],
                "original_simpoints_qa_json": row["qa_json"],
                "original_point_rows": int(row["point_rows"]),
                "affected_route_task_count": len(affected),
                "affected_task_origin_rows": sum(
                    int(task["origin_rows"]) for task in affected
                ),
                "affected_route_elements": sum(
                    int(task["candidate_rows"]) for task in affected
                ),
                "repair_required": True,
            }
        )

    affected_task_count = sum(
        int(row["affected_route_task_count"]) for row in output
    )
    if len(output) != EXPECTED_COUNTRY_COUNT:
        raise RuntimeError(
            f"Expected {EXPECTED_COUNTRY_COUNT} repair countries, found {len(output)}."
        )
    if affected_task_count != EXPECTED_TASK_COUNT:
        raise RuntimeError(
            f"Expected {EXPECTED_TASK_COUNT} repair tasks, found {affected_task_count}."
        )
    if any(key[1] in {"PRK", "USA"} for key in invalid_keys):
        raise RuntimeError("PRK or USA entered the frozen repair country scope.")

    write_csv(args.output_csv, OUTPUT_FIELDS, output)
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simpoint_repair_country_scope_freeze",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "ALL",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.sampling_audit),
            repo_rel(args.task_scope),
        ],
        "input_hashes_sha256": {
            repo_rel(args.sampling_audit): sha256_file(args.sampling_audit),
            repo_rel(args.task_scope): sha256_file(args.task_scope),
        },
        "output_files": [repo_rel(args.output_csv)],
        "input_row_count": len(audit_rows),
        "output_row_count": len(output),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "repair_country_count": len(output),
        "affected_route_task_count": affected_task_count,
        "affected_task_origin_rows": sum(
            int(row["affected_task_origin_rows"]) for row in output
        ),
        "affected_route_elements": sum(
            int(row["affected_route_elements"]) for row in output
        ),
        "excluded_country_codes": ["PRK", "USA"],
        "output_sha256": sha256_file(args.output_csv),
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "This immutable country scope preserves the original failed-method audit before repaired origins make the current audit clean.",
            "Downstream repair matching and route manifests must select countries from this file, never conversational memory.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(audit_rows),
            processed=len(audit_rows),
            success=len(output),
            status="completed",
            message=(
                f"Frozen {len(output)} repair countries affecting "
                f"{affected_task_count} route tasks."
            ),
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
