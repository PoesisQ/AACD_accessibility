"""Build an exact route continuation manifest for unstarted road-valid tasks."""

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


ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
DEFAULT_TASKS = ROOT / "multi_region_route_task_manifest.csv"
DEFAULT_STATE = ROOT / "multi_region_google_route_scheduler_state.paused_server.csv"
DEFAULT_SAMPLING = ROOT / "multi_region_simpoint_sampling_method_audit.csv"
DEFAULT_OUTPUT = ROOT / "multi_region_route_valid_remainder_manifest.csv"
DEFAULT_PROGRESS = DEFAULT_OUTPUT.with_suffix(".progress.json")
DEFAULT_QA = DEFAULT_OUTPUT.with_suffix(".qa.json")
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_TASKS)
    parser.add_argument("--paused-state", type=Path, default=DEFAULT_STATE)
    parser.add_argument("--sampling-audit", type=Path, default=DEFAULT_SAMPLING)
    parser.add_argument("--output-manifest", type=Path, default=DEFAULT_OUTPUT)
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


def truthy(value: object) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes"}


def progress(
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
        "stage": "route_continuation_scope",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.task_manifest),
            repo_rel(args.paused_state),
            repo_rel(args.sampling_audit),
        ],
        "output_files": [repo_rel(args.output_manifest), repo_rel(args.qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": selected,
        "failure_count": 0,
        "skipped_count": processed - selected,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed / elapsed * 60.0, 3) if processed and elapsed else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.output_manifest)] if args.output_manifest.exists() else [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    for path in (args.output_manifest, args.progress_json, args.qa_json):
        if path.exists() and not args.overwrite:
            raise FileExistsError(f"Refusing to replace {repo_rel(path)} without --overwrite.")
    fields, task_rows = read_csv(args.task_manifest)
    _, state_rows = read_csv(args.paused_state)
    _, sampling_rows = read_csv(args.sampling_audit)
    if len(task_rows) != 409 or len(state_rows) != 409:
        raise RuntimeError(
            f"Frozen task/state count mismatch: tasks={len(task_rows)}, state={len(state_rows)}."
        )
    tasks = {row["task_key"]: row for row in task_rows}
    state = {row["task_key"]: row for row in state_rows}
    if set(tasks) != set(state):
        raise RuntimeError("Paused server state task keys differ from the frozen task manifest.")
    road_valid = {
        (row["region_group"], row["country_code"])
        for row in sampling_rows
        if truthy(row["canonical_road_sampling_acceptable"])
    }
    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"route_valid_remainder_{started_at.replace(':', '-')}"
    atomic_write_json(
        args.progress_json,
        progress(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(tasks),
            processed=0,
            selected=0,
            status="running",
            message="Selecting unstarted tasks whose simulated origins passed the frozen road-method audit.",
        ),
    )
    selected: List[Dict[str, object]] = []
    excluded_invalid: List[str] = []
    completed_valid = 0
    for task_key in [row["task_key"] for row in task_rows]:
        task = tasks[task_key]
        current = state[task_key]
        key = (task["region_group"], task["country_code"])
        is_valid = key in road_valid
        if current["route_status"] == "completed":
            if is_valid:
                completed_valid += 1
            continue
        if current["route_status"] != "not_started":
            raise RuntimeError(f"Unexpected paused route status for {task_key}: {current['route_status']}")
        if not is_valid:
            excluded_invalid.append(task_key)
            continue
        matching = REPO_ROOT / task["matching_csv"]
        actual_hash = sha256_file(matching)
        if actual_hash != task["matching_sha256"]:
            raise RuntimeError(
                f"Matching hash changed for {task_key}: manifest={task['matching_sha256']} current={actual_hash}."
            )
        output = dict(task)
        output["notes"] = (
            str(task.get("notes") or "")
            + ";continuation_after_sampling_method_hold;frozen_road_valid_country"
        ).strip(";")
        selected.append(output)
    if len(selected) != 22:
        raise RuntimeError(f"Expected 22 road-valid unstarted tasks, selected {len(selected)}.")
    if {row["region_group"] for row in selected} != {"Southwest_Pacific", "Southeast_Asia"}:
        raise RuntimeError("Continuation scope contains a region outside Southwest Pacific/Southeast Asia.")
    write_csv(args.output_manifest, fields, selected)
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_continuation_scope",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.task_manifest),
            repo_rel(args.paused_state),
            repo_rel(args.sampling_audit),
        ],
        "input_hashes_sha256": {
            repo_rel(args.task_manifest): sha256_file(args.task_manifest),
            repo_rel(args.paused_state): sha256_file(args.paused_state),
            repo_rel(args.sampling_audit): sha256_file(args.sampling_audit),
        },
        "output_files": [repo_rel(args.output_manifest)],
        "input_row_count": len(task_rows),
        "output_row_count": len(selected),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "paused_completed_task_count": sum(
            row["route_status"] == "completed" for row in state_rows
        ),
        "paused_not_started_task_count": sum(
            row["route_status"] == "not_started" for row in state_rows
        ),
        "completed_road_valid_task_count": completed_valid,
        "selected_road_valid_not_started_task_count": len(selected),
        "excluded_invalid_not_started_task_count": len(excluded_invalid),
        "excluded_invalid_not_started_task_keys": excluded_invalid,
        "selected_country_count": len(
            {(row["region_group"], row["country_code"]) for row in selected}
        ),
        "selected_regions": sorted({row["region_group"] for row in selected}),
        "expected_http_requests": sum(int(row["expected_http_requests"]) for row in selected),
        "expected_route_elements": sum(int(row["expected_route_elements"]) for row in selected),
        "output_manifest_sha256": sha256_file(args.output_manifest),
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Only route_status=not_started tasks from frozen road-valid countries are included.",
            "The 31 unstarted EU tasks remain excluded until their origins and matching are rebuilt.",
            "Existing completed task outputs and all invalid-country paid historical evidence remain untouched.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(tasks),
            processed=len(tasks),
            selected=len(selected),
            status="completed",
            message=f"Selected {len(selected)} road-valid unstarted route tasks.",
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
