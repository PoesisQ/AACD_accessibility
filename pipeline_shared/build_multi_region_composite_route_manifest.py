"""Combine canonical road-valid base tasks with repaired-country route tasks."""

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
DEFAULT_BASE = AUTOMATION_ROOT / "multi_region_route_task_manifest.csv"
DEFAULT_REPAIR = AUTOMATION_ROOT / "multi_region_route_repair_task_manifest.csv"
DEFAULT_COUNTRIES = (
    AUTOMATION_ROOT / "multi_region_simpoint_repair_country_scope.csv"
)
DEFAULT_COUNTRIES_QA = DEFAULT_COUNTRIES.with_suffix(".qa.json")
DEFAULT_OUTPUT = AUTOMATION_ROOT / "multi_region_route_composite_manifest.csv"
DEFAULT_PROGRESS = DEFAULT_OUTPUT.with_suffix(".progress.json")
DEFAULT_QA = DEFAULT_OUTPUT.with_suffix(".qa.json")
EXEC_PLAN_PATH = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)
EXPECTED_TOTAL_TASKS = 409
EXPECTED_REPAIR_TASKS = 198
EXPECTED_RETAINED_TASKS = 211
EXPECTED_REPAIR_COUNTRIES = 79


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-manifest", type=Path, default=DEFAULT_BASE)
    parser.add_argument("--repair-manifest", type=Path, default=DEFAULT_REPAIR)
    parser.add_argument("--repair-country-scope", type=Path, default=DEFAULT_COUNTRIES)
    parser.add_argument(
        "--repair-country-qa", type=Path, default=DEFAULT_COUNTRIES_QA
    )
    parser.add_argument("--output-manifest", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--expected-base-label", required=True)
    parser.add_argument("--expected-repair-label", required=True)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def repo_path(value: object) -> Path:
    path = Path(str(value))
    return path if path.is_absolute() else REPO_ROOT / path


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
    processed: int,
    status: str,
    message: str,
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_composite_manifest",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.base_manifest),
            repo_rel(args.repair_manifest),
            repo_rel(args.repair_country_scope),
            repo_rel(args.repair_country_qa),
        ],
        "output_files": [repo_rel(args.output_manifest), repo_rel(args.qa_json)],
        "total_items": EXPECTED_TOTAL_TASKS,
        "processed_items": processed,
        "success_count": processed if status != "failed" else 0,
        "failure_count": 1 if status == "failed" else 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed / elapsed * 60.0, 3)
        if processed and elapsed
        else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.output_manifest)]
        if args.output_manifest.exists()
        else [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    for path in (args.output_manifest, args.progress_json, args.qa_json):
        if path.exists() and not args.overwrite:
            raise FileExistsError(
                f"Refusing to replace {repo_rel(path)} without --overwrite."
            )
    base_fields, base_rows = read_csv(args.base_manifest)
    repair_fields, repair_rows = read_csv(args.repair_manifest)
    _, country_rows = read_csv(args.repair_country_scope)
    country_qa = json.loads(args.repair_country_qa.read_text(encoding="utf-8"))
    if base_fields != repair_fields:
        raise RuntimeError("Base and repair route manifests have different schemas.")
    if len(base_rows) != EXPECTED_TOTAL_TASKS:
        raise RuntimeError(
            f"Expected {EXPECTED_TOTAL_TASKS} base tasks, found {len(base_rows)}."
        )
    if len(repair_rows) != EXPECTED_REPAIR_TASKS:
        raise RuntimeError(
            f"Expected {EXPECTED_REPAIR_TASKS} repair tasks, found {len(repair_rows)}."
        )
    if (
        country_qa.get("status") != "completed"
        or int(country_qa.get("error_count") or 0) != 0
        or int(country_qa.get("repair_country_count") or 0)
        != EXPECTED_REPAIR_COUNTRIES
        or country_qa.get("output_sha256")
        != sha256_file(args.repair_country_scope)
    ):
        raise RuntimeError("Frozen repair-country scope QA is missing, failed, or stale.")

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"route_composite_{started_at.replace(':', '-')}"
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            processed=0,
            status="running",
            message="Combining retained road-valid and repaired-country route tasks.",
        ),
    )

    base_by_key = {row["task_key"]: row for row in base_rows}
    repair_by_key = {row["task_key"]: row for row in repair_rows}
    if len(base_by_key) != len(base_rows) or len(repair_by_key) != len(repair_rows):
        raise RuntimeError("Base or repair route manifest contains duplicate task keys.")
    repair_country_keys = {
        (row["region_group"].strip(), row["country_code"].strip().upper())
        for row in country_rows
    }
    expected_repair_keys = {
        row["task_key"]
        for row in base_rows
        if (
            row["region_group"].strip(),
            row["country_code"].strip().upper(),
        )
        in repair_country_keys
    }
    if expected_repair_keys != set(repair_by_key):
        missing = sorted(expected_repair_keys - set(repair_by_key))
        extra = sorted(set(repair_by_key) - expected_repair_keys)
        raise RuntimeError(
            f"Repair task-key membership mismatch: missing={missing}, extra={extra}."
        )

    composite: List[Dict[str, str]] = []
    retained = 0
    repaired = 0
    for base in base_rows:
        key = base["task_key"]
        if key in repair_by_key:
            row = repair_by_key[key]
            repaired += 1
            if row["route_run_label"] != args.expected_repair_label:
                raise RuntimeError(f"Repair route label mismatch for {key}.")
            for immutable in (
                "task_key",
                "region_group",
                "country_code",
                "station_type",
                "timezone_name",
                "window_start_local",
                "window_end_local",
                "stations_csv",
                "stations_sha256",
            ):
                if row[immutable] != base[immutable]:
                    raise RuntimeError(
                        f"Unexpected repaired-task drift for {key} field {immutable}."
                    )
        else:
            row = base
            retained += 1
            if row["route_run_label"] != args.expected_base_label:
                raise RuntimeError(f"Retained base route label mismatch for {key}.")
        matching_path = repo_path(row["matching_csv"])
        if not matching_path.is_file():
            raise FileNotFoundError(repo_rel(matching_path))
        current_hash = sha256_file(matching_path)
        if current_hash != row["matching_sha256"]:
            raise RuntimeError(
                f"Current matching hash differs from selected manifest for {key}."
            )
        if row["country_code"].strip().upper() in {"PRK", "USA"}:
            raise RuntimeError("PRK or USA entered the composite route manifest.")
        composite.append(dict(row))

    if retained != EXPECTED_RETAINED_TASKS or repaired != EXPECTED_REPAIR_TASKS:
        raise RuntimeError(
            f"Composite split mismatch: retained={retained}, repaired={repaired}."
        )
    if len(composite) != EXPECTED_TOTAL_TASKS:
        raise RuntimeError("Composite route task count changed unexpectedly.")
    write_csv(args.output_manifest, base_fields, composite)
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_composite_manifest",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.base_manifest),
            repo_rel(args.repair_manifest),
            repo_rel(args.repair_country_scope),
            repo_rel(args.repair_country_qa),
        ],
        "input_hashes_sha256": {
            repo_rel(args.base_manifest): sha256_file(args.base_manifest),
            repo_rel(args.repair_manifest): sha256_file(args.repair_manifest),
            repo_rel(args.repair_country_scope): sha256_file(
                args.repair_country_scope
            ),
            repo_rel(args.repair_country_qa): sha256_file(args.repair_country_qa),
        },
        "output_files": [repo_rel(args.output_manifest)],
        "input_row_count": len(base_rows) + len(repair_rows),
        "output_row_count": len(composite),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "retained_base_task_count": retained,
        "repaired_task_count": repaired,
        "repair_country_count": len(repair_country_keys),
        "base_route_run_label": args.expected_base_label,
        "repair_route_run_label": args.expected_repair_label,
        "expected_http_requests": sum(
            int(row["expected_http_requests"]) for row in composite
        ),
        "expected_route_elements": sum(
            int(row["expected_route_elements"]) for row in composite
        ),
        "excluded_country_codes": ["PRK", "USA"],
        "output_sha256": sha256_file(args.output_manifest),
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Exactly 211 current-matching tasks retain the original road-valid route scenario.",
            "Exactly 198 tasks from the frozen 79-country repair scope use the isolated repaired-origin scenario.",
            "Historical invalid-country route files remain on disk but are absent from this canonical manifest.",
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
            processed=len(composite),
            status="completed",
            message=(
                f"Combined {retained} retained and {repaired} repaired tasks."
            ),
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
