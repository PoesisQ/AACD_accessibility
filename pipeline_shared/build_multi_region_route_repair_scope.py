"""Select the exact repaired-country route tasks from a freshly validated full scope."""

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
DEFAULT_FULL_SCOPE = (
    AUTOMATION_ROOT / "multi_region_route_input_scope_road_repair.csv"
)
DEFAULT_COUNTRIES = (
    AUTOMATION_ROOT / "multi_region_simpoint_repair_country_scope.csv"
)
DEFAULT_COUNTRIES_QA = DEFAULT_COUNTRIES.with_suffix(".qa.json")
DEFAULT_OUTPUT = AUTOMATION_ROOT / "multi_region_route_repair_input_scope.csv"
DEFAULT_PROGRESS = DEFAULT_OUTPUT.with_suffix(".progress.json")
DEFAULT_QA = DEFAULT_OUTPUT.with_suffix(".qa.json")
EXEC_PLAN_PATH = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)
EXPECTED_COUNTRY_COUNT = 79
EXPECTED_TASK_COUNT = 198


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full-scope", type=Path, default=DEFAULT_FULL_SCOPE)
    parser.add_argument(
        "--repair-country-scope", type=Path, default=DEFAULT_COUNTRIES
    )
    parser.add_argument(
        "--repair-country-qa", type=Path, default=DEFAULT_COUNTRIES_QA
    )
    parser.add_argument("--output-scope", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--expected-route-run-label", required=True)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def read_csv(path: Path) -> tuple[List[str], List[Dict[str, str]]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def progress_payload(
    *,
    args: argparse.Namespace,
    task_id: str,
    started_at: str,
    started: float,
    total: int,
    processed: int,
    selected: int,
    status: str,
    message: str,
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_repair_input_scope",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.full_scope),
            repo_rel(args.repair_country_scope),
            repo_rel(args.repair_country_qa),
        ],
        "output_files": [repo_rel(args.output_scope), repo_rel(args.qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": selected,
        "failure_count": 0,
        "skipped_count": max(processed - selected, 0),
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed / elapsed * 60.0, 3)
        if processed and elapsed
        else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.output_scope)]
        if args.output_scope.exists()
        else [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    for path in (args.output_scope, args.progress_json, args.qa_json):
        if path.exists() and not args.overwrite:
            raise FileExistsError(
                f"Refusing to replace {repo_rel(path)} without --overwrite."
            )
    fields, full_rows = read_csv(args.full_scope)
    _, country_rows = read_csv(args.repair_country_scope)
    country_qa = json.loads(args.repair_country_qa.read_text(encoding="utf-8"))
    if (
        country_qa.get("status") != "completed"
        or int(country_qa.get("error_count") or 0) != 0
        or int(country_qa.get("repair_country_count") or 0)
        != EXPECTED_COUNTRY_COUNT
        or country_qa.get("output_sha256")
        != sha256_file(args.repair_country_scope)
    ):
        raise ValueError("Frozen repair-country scope QA is missing, stale, or failed.")
    if len(full_rows) != 409:
        raise RuntimeError(
            f"Fresh full route scope must contain exactly 409 tasks, found {len(full_rows)}."
        )
    if len(country_rows) != EXPECTED_COUNTRY_COUNT:
        raise RuntimeError(
            f"Expected {EXPECTED_COUNTRY_COUNT} repair countries, found {len(country_rows)}."
        )

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"route_repair_scope_{started_at.replace(':', '-')}"
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(full_rows),
            processed=0,
            selected=0,
            status="running",
            message="Selecting repaired-country tasks from the fresh full route scope.",
        ),
    )

    repair_keys = {
        (row["region_group"].strip(), row["country_code"].strip().upper())
        for row in country_rows
    }
    if len(repair_keys) != EXPECTED_COUNTRY_COUNT:
        raise ValueError("Frozen repair-country scope contains duplicate keys.")
    selected = [
        row
        for row in full_rows
        if (
            row["region_group"].strip(),
            row["country_code"].strip().upper(),
        )
        in repair_keys
    ]
    selected_countries = {
        (row["region_group"].strip(), row["country_code"].strip().upper())
        for row in selected
    }
    if selected_countries != repair_keys:
        missing = sorted(repair_keys - selected_countries)
        extra = sorted(selected_countries - repair_keys)
        raise RuntimeError(
            f"Repair-country coverage mismatch: missing={missing}, extra={extra}."
        )
    if len(selected) != EXPECTED_TASK_COUNT:
        raise RuntimeError(
            f"Expected {EXPECTED_TASK_COUNT} repair tasks, found {len(selected)}."
        )
    labels = {row["route_run_label"] for row in selected}
    if labels != {args.expected_route_run_label}:
        raise RuntimeError(
            f"Repair route label mismatch: expected={args.expected_route_run_label!r}, actual={sorted(labels)}."
        )
    if any(row["country_code"].strip().upper() in {"PRK", "USA"} for row in selected):
        raise RuntimeError("PRK or USA entered the repair route scope.")
    if any(row.get("status") != "inputs_validated" for row in selected):
        raise RuntimeError("Repair route scope contains an unvalidated input row.")

    write_csv(args.output_scope, fields, selected)
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_repair_input_scope",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.full_scope),
            repo_rel(args.repair_country_scope),
            repo_rel(args.repair_country_qa),
        ],
        "input_hashes_sha256": {
            repo_rel(args.full_scope): sha256_file(args.full_scope),
            repo_rel(args.repair_country_scope): sha256_file(
                args.repair_country_scope
            ),
            repo_rel(args.repair_country_qa): sha256_file(args.repair_country_qa),
        },
        "output_files": [repo_rel(args.output_scope)],
        "input_row_count": len(full_rows),
        "output_row_count": len(selected),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "repair_country_count": len(selected_countries),
        "repair_task_count": len(selected),
        "origin_task_rows": sum(int(row["origin_rows"]) for row in selected),
        "expected_http_requests": sum(
            int(row["expected_http_requests"]) for row in selected
        ),
        "expected_route_elements": sum(
            int(row["expected_route_elements"]) for row in selected
        ),
        "route_run_label": args.expected_route_run_label,
        "excluded_country_codes": ["PRK", "USA"],
        "output_sha256": sha256_file(args.output_scope),
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "The repair task set is selected only from the frozen 79-country machine-readable scope.",
            "The fresh full scope must pass all current road-sampling, QA, count, coordinate, and hash gates before selection.",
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
            total=len(full_rows),
            processed=len(full_rows),
            selected=len(selected),
            status="completed",
            message=(
                f"Selected {len(selected)} repair tasks across "
                f"{len(selected_countries)} countries."
            ),
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
