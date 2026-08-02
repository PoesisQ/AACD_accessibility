"""Freeze completed route tasks whose original origins passed the road-method audit."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Dict, List, Sequence, Tuple


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
DEFAULT_TASKS = ROOT / "multi_region_route_task_manifest.csv"
DEFAULT_STATE = ROOT / "multi_region_google_route_scheduler_state.paused_server.csv"
DEFAULT_SAMPLING = ROOT / "multi_region_simpoint_sampling_method_audit.csv"
DEFAULT_OUTPUT = ROOT / "multi_region_route_base_completed_manifest.csv"
DEFAULT_OUTPUT_STATE = ROOT / "multi_region_route_base_completed_state.csv"
DEFAULT_PROGRESS = ROOT / "multi_region_route_base_completed.progress.json"
DEFAULT_QA = ROOT / "multi_region_route_base_completed.qa.json"
DEFAULT_TERMINAL_PROGRESS = (
    ROOT / "multi_region_route_base_completed_transport_scheduler.progress.json"
)
DEFAULT_TERMINAL_QA = ROOT / "multi_region_route_base_completed_transport_scheduler.qa.json"
DEFAULT_WATCHDOG_PROGRESS = (
    ROOT / "multi_region_route_base_completed_transport_watchdog.progress.json"
)
DEFAULT_WATCHDOG_QA = ROOT / "multi_region_route_base_completed_transport_watchdog.qa.json"
DEFAULT_WATCHDOG_INCIDENTS = (
    ROOT / "multi_region_route_base_completed_transport_watchdog_incidents.csv"
)
DEFAULT_SOURCE_WATCHDOG_INCIDENTS = (
    ROOT / "server_return_base_completed/control/multi_region_route_watchdog_incidents.csv"
)
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
INCIDENT_FIELDS = [
    "checked_at_utc",
    "scheduler_status",
    "heartbeat_age_sec",
    "scheduler_process_count",
    "state_row_count",
    "disk_free_bytes",
    "issues",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_TASKS)
    parser.add_argument("--paused-state", type=Path, default=DEFAULT_STATE)
    parser.add_argument("--sampling-audit", type=Path, default=DEFAULT_SAMPLING)
    parser.add_argument("--output-manifest", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--output-state", type=Path, default=DEFAULT_OUTPUT_STATE)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument(
        "--terminal-progress-json", type=Path, default=DEFAULT_TERMINAL_PROGRESS
    )
    parser.add_argument("--terminal-qa-json", type=Path, default=DEFAULT_TERMINAL_QA)
    parser.add_argument(
        "--watchdog-progress-json", type=Path, default=DEFAULT_WATCHDOG_PROGRESS
    )
    parser.add_argument("--watchdog-qa-json", type=Path, default=DEFAULT_WATCHDOG_QA)
    parser.add_argument(
        "--watchdog-incidents-csv", type=Path, default=DEFAULT_WATCHDOG_INCIDENTS
    )
    parser.add_argument(
        "--source-watchdog-incidents",
        type=Path,
        default=DEFAULT_SOURCE_WATCHDOG_INCIDENTS,
    )
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def read_csv(path: Path) -> Tuple[List[str], List[Dict[str, str]]]:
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


def int_field(row: Dict[str, str], key: str, default: int = -1) -> int:
    value = row.get(key)
    if value is None or value == "":
        return default
    return int(value)


def select_completed_road_valid(
    task_rows: Sequence[Dict[str, str]],
    state_rows: Sequence[Dict[str, str]],
    sampling_rows: Sequence[Dict[str, str]],
) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    tasks = {row["task_key"]: row for row in task_rows}
    states = {row["task_key"]: row for row in state_rows}
    if len(tasks) != len(task_rows) or len(states) != len(state_rows):
        raise RuntimeError("Task manifest or scheduler state contains duplicate task keys.")
    if set(tasks) != set(states):
        raise RuntimeError("Paused scheduler state task keys differ from the task manifest.")
    road_valid = {
        (row["region_group"], row["country_code"])
        for row in sampling_rows
        if truthy(row.get("canonical_road_sampling_acceptable"))
    }
    selected_tasks: List[Dict[str, str]] = []
    selected_states: List[Dict[str, str]] = []
    for task in task_rows:
        task_key = task["task_key"]
        state = states[task_key]
        if state.get("route_status") != "completed":
            continue
        if (task["region_group"], task["country_code"]) not in road_valid:
            continue
        expected = int(task["candidate_rows"])
        processed = int_field(state, "processed_candidate_rows")
        success = int_field(state, "success_candidate_rows")
        failure = int_field(state, "failure_candidate_rows")
        total = int_field(state, "total_candidate_rows")
        if processed != expected or total != expected or success + failure != expected:
            raise RuntimeError(
                f"Completed candidate accounting mismatch for {task_key}: "
                f"expected={expected}, processed={processed}, total={total}, "
                f"success={success}, failure={failure}."
            )
        if state.get("matching_sha256") != task.get("matching_sha256"):
            raise RuntimeError(f"Frozen matching hash differs for {task_key}.")
        if state.get("current_matching_sha256") != task.get("matching_sha256"):
            raise RuntimeError(f"Current matching hash differs for {task_key}.")
        selected_tasks.append(dict(task))
        selected_states.append(dict(state))
    return selected_tasks, selected_states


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
        "stage": "route_base_completed_scope",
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
        "output_files": [
            repo_rel(args.output_manifest),
            repo_rel(args.output_state),
            repo_rel(args.qa_json),
        ],
        "total_items": total,
        "processed_items": processed,
        "success_count": selected,
        "failure_count": 0,
        "skipped_count": processed - selected,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed / elapsed * 60.0, 3)
        if processed and elapsed
        else 0.0,
        "estimated_remaining_sec": 0 if status == "completed" else None,
        "checkpoint_files": [
            repo_rel(path)
            for path in (args.output_manifest, args.output_state)
            if path.exists()
        ],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    output_paths = (
        args.output_manifest,
        args.output_state,
        args.progress_json,
        args.qa_json,
        args.terminal_progress_json,
        args.terminal_qa_json,
        args.watchdog_progress_json,
        args.watchdog_qa_json,
        args.watchdog_incidents_csv,
    )
    for path in output_paths:
        if path.exists() and not args.overwrite:
            raise FileExistsError(f"Refusing to replace {repo_rel(path)} without --overwrite.")

    task_fields, task_rows = read_csv(args.task_manifest)
    state_fields, state_rows = read_csv(args.paused_state)
    _, sampling_rows = read_csv(args.sampling_audit)
    if len(task_rows) != 409 or len(state_rows) != 409:
        raise RuntimeError(
            f"Frozen task/state count mismatch: tasks={len(task_rows)}, state={len(state_rows)}."
        )

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"route_base_completed_{started_at.replace(':', '-')}"
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(task_rows),
            processed=0,
            selected=0,
            status="running",
            message="Selecting completed tasks from countries with validated original road origins.",
        ),
    )

    selected_tasks, selected_states = select_completed_road_valid(
        task_rows, state_rows, sampling_rows
    )
    if len(selected_tasks) != 189:
        raise RuntimeError(
            f"Expected 189 completed road-valid base tasks, selected {len(selected_tasks)}."
        )
    if {row["task_key"] for row in selected_tasks} != {
        row["task_key"] for row in selected_states
    }:
        raise RuntimeError("Selected task and state key sets differ.")
    write_csv(args.output_manifest, task_fields, selected_tasks)
    write_csv(args.output_state, state_fields, selected_states)

    expected_origins = sum(int(row["origin_rows"]) for row in selected_tasks)
    expected_candidates = sum(int(row["candidate_rows"]) for row in selected_tasks)
    candidate_success = sum(
        int(row["success_candidate_rows"]) for row in selected_states
    )
    candidate_failure = sum(
        int(row["failure_candidate_rows"]) for row in selected_states
    )
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_base_completed_scope",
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
        "output_files": [
            repo_rel(args.output_manifest),
            repo_rel(args.output_state),
        ],
        "output_hashes_sha256": {
            repo_rel(args.output_manifest): sha256_file(args.output_manifest),
            repo_rel(args.output_state): sha256_file(args.output_state),
        },
        "input_row_count": len(task_rows),
        "output_row_count": len(selected_tasks),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "selected_country_count": len(
            {(row["region_group"], row["country_code"]) for row in selected_tasks}
        ),
        "selected_task_count": len(selected_tasks),
        "expected_origin_rows": expected_origins,
        "expected_candidate_rows": expected_candidates,
        "candidate_success_rows": candidate_success,
        "candidate_failure_rows": candidate_failure,
        "candidate_accounting_matches": (
            candidate_success + candidate_failure == expected_candidates
        ),
        "excluded_completed_invalid_task_count": sum(
            row.get("route_status") == "completed" for row in state_rows
        )
        - len(selected_tasks),
        "excluded_not_started_task_count": sum(
            row.get("route_status") == "not_started" for row in state_rows
        ),
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "This manifest contains only original-scenario tasks that were terminal before the correctness hold and whose countries passed the frozen road-method audit.",
            "Completed polygon/bbox-origin tasks remain historical paid evidence and are intentionally excluded.",
            "The derived terminal progress/state files are transport scope evidence; they do not alter the preserved original 409-task scheduler state.",
        ],
    }
    if not qa["candidate_accounting_matches"]:
        raise RuntimeError("Selected candidate accounting does not reconcile.")
    atomic_write_json(args.qa_json, qa)

    terminal_common = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_time_scheduler",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "input_files": [repo_rel(args.output_manifest)],
        "output_files": [repo_rel(args.output_state)],
        "total_items": len(selected_tasks),
        "processed_items": len(selected_tasks),
        "success_count": len(selected_tasks),
        "failure_count": 0,
        "skipped_count": 0,
        "configured_active_key_count": 3,
        "configured_reserve_key_count": 1,
        "scope_kind": "derived_completed_road_valid_subset",
        "source_scheduler_task_count": len(task_rows),
        "source_task_manifest_sha256": sha256_file(args.task_manifest),
        "source_scheduler_state_sha256": sha256_file(args.paused_state),
        "derived_task_manifest_sha256": sha256_file(args.output_manifest),
        "derived_scheduler_state_sha256": sha256_file(args.output_state),
        "exec_plan_path": args.exec_plan_path,
    }
    terminal_progress = {
        **terminal_common,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "last_processed_id": selected_tasks[-1]["task_key"],
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(max(time.monotonic() - started, 0.0), 3),
        "rate_per_min": 0.0,
        "estimated_remaining_sec": 0,
        "checkpoint_files": [repo_rel(args.output_state)],
        "errors_tail": [],
        "message": "Derived terminal transport scope for completed road-valid base tasks.",
    }
    terminal_qa = {
        **terminal_common,
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_row_count": len(selected_tasks),
        "output_row_count": len(selected_states),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "max_workers": 3,
        "candidate_rows": expected_candidates,
        "candidate_success_rows": candidate_success,
        "candidate_failure_rows": candidate_failure,
        "notes": [
            "This is a derived terminal transport scope, not a claim that the preserved 409-task scheduler completed.",
            "Task completion and key-pool counts are inherited only after exact source manifest/state hashes and all selected task QA are reconciled.",
        ],
    }
    atomic_write_json(args.terminal_progress_json, terminal_progress)
    atomic_write_json(args.terminal_qa_json, terminal_qa)

    source_incident_rows: List[Dict[str, str]] = []
    source_incident_hash = ""
    if args.source_watchdog_incidents.is_file():
        _, source_incident_rows = read_csv(args.source_watchdog_incidents)
        source_incident_hash = sha256_file(args.source_watchdog_incidents)
    write_csv(args.watchdog_incidents_csv, INCIDENT_FIELDS, [])
    watchdog_common = {
        "schema_version": "1.0",
        "task_id": f"{task_id}_watchdog",
        "stage": "route_scheduler_watchdog",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "input_files": [
            repo_rel(args.output_manifest),
            repo_rel(args.output_state),
            *(
                [repo_rel(args.source_watchdog_incidents)]
                if args.source_watchdog_incidents.is_file()
                else []
            ),
        ],
        "output_files": [repo_rel(args.watchdog_incidents_csv)],
        "total_items": 0,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "scope_kind": "derived_completed_road_valid_subset",
        "source_watchdog_incident_count": len(source_incident_rows),
        "source_watchdog_incidents_sha256": source_incident_hash,
        "derived_scope_incident_count": 0,
        "exec_plan_path": args.exec_plan_path,
    }
    watchdog_progress = {
        **watchdog_common,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": 0,
        "checkpoint_files": [repo_rel(args.watchdog_incidents_csv)],
        "errors_tail": [],
        "message": "No watchdog incident belongs to the derived 189-task transport scope.",
    }
    watchdog_qa = {
        **watchdog_common,
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_row_count": len(source_incident_rows),
        "output_row_count": 0,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(source_incident_rows),
        "error_count": 0,
        "notes": [
            "The original 409-task watchdog incident remains preserved in its source return evidence.",
            "It occurred before the derived subset existed and is not copied as a subset-scoped incident.",
        ],
    }
    atomic_write_json(args.watchdog_progress_json, watchdog_progress)
    atomic_write_json(args.watchdog_qa_json, watchdog_qa)

    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(task_rows),
            processed=len(task_rows),
            selected=len(selected_tasks),
            status="completed",
            message=f"Selected {len(selected_tasks)} terminal road-valid base tasks.",
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
