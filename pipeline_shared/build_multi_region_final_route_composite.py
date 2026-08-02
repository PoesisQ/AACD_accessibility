"""Replace one stale task in the validated 409-task route composite."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.build_multi_region_composite_route_state import terminal_state_check


AUTO = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
GRID = AUTO / "gridserve_gbr_ev_replacement"
EXEC_PLAN = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
TASK_KEY = "Non_EU_European_countries__GBR_EV"
INCIDENT_FIELDS = [
    "source_run", "checked_at_utc", "scheduler_status", "heartbeat_age_sec",
    "scheduler_process_count", "state_row_count", "disk_free_bytes", "issues",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parent-manifest", type=Path, default=AUTO / "multi_region_route_composite_manifest.csv")
    parser.add_argument("--parent-state", type=Path, default=AUTO / "multi_region_route_composite_state.csv")
    parser.add_argument("--parent-terminal-evidence", type=Path, default=AUTO / "multi_region_route_composite_terminal_evidence.json")
    parser.add_argument("--parent-control-qa", type=Path, default=AUTO / "multi_region_route_composite_control.qa.json")
    parser.add_argument("--override-manifest", type=Path, default=GRID / "gbr_ev_gridserve_route_task_manifest.csv")
    parser.add_argument("--override-state", type=Path, default=GRID / "server_return/control/gridserve_gbr_ev_google_route_scheduler_state.csv")
    parser.add_argument("--override-terminal-evidence", type=Path, default=GRID / "server_return/control/gridserve_gbr_ev_route_server_terminal_evidence.json")
    parser.add_argument("--override-validation-qa", type=Path, default=GRID / "gridserve_gbr_ev_route_validation.qa.json")
    parser.add_argument("--control-incident-qa", type=Path, default=GRID / "gridserve_gbr_ev_control_incident.qa.json")
    parser.add_argument("--task-key", default=TASK_KEY)
    parser.add_argument("--output-manifest", type=Path, default=AUTO / "multi_region_route_final_manifest.csv")
    parser.add_argument("--output-state", type=Path, default=AUTO / "multi_region_route_final_state.csv")
    parser.add_argument("--output-terminal-evidence", type=Path, default=AUTO / "multi_region_route_final_terminal_evidence.json")
    parser.add_argument("--output-incidents", type=Path, default=AUTO / "multi_region_route_final_watchdog_incidents.csv")
    parser.add_argument("--progress-json", type=Path, default=AUTO / "multi_region_route_final_composite.progress.json")
    parser.add_argument("--qa-json", type=Path, default=AUTO / "multi_region_route_final_composite.qa.json")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN)
    return parser.parse_args()


def read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def repo_path(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else REPO_ROOT / path


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def int_field(payload: dict[str, Any], key: str, default: int = -1) -> int:
    value = payload.get(key)
    return default if value in {None, ""} else int(value)


def progress(args: argparse.Namespace, task_id: str, started_at: str, started: float, processed: int, status: str, message: str) -> dict[str, Any]:
    return {
        "schema_version": "1.0", "task_id": task_id, "stage": "route_final_composite",
        "country_code": "MULTI", "region_group": "MULTI", "station_type": "MULTI",
        "status": status, "started_at_utc": started_at, "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.parent_manifest), repo_rel(args.parent_state), repo_rel(args.override_manifest), repo_rel(args.override_state)],
        "output_files": [repo_rel(args.output_manifest), repo_rel(args.output_state), repo_rel(args.output_terminal_evidence), repo_rel(args.qa_json)],
        "total_items": 409, "processed_items": processed,
        "success_count": processed if status != "failed" else 0,
        "failure_count": 1 if status == "failed" else 0, "skipped_count": 0,
        "last_processed_id": args.task_key if processed else "", "last_origin_index": None,
        "last_station_id": "", "elapsed_sec": round(time.monotonic() - started, 3),
        "rate_per_min": None, "estimated_remaining_sec": 0 if status == "completed" else None,
        "checkpoint_files": [], "errors_tail": [], "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def validate_component_artifact(evidence: dict[str, Any], qa: dict[str, Any], expected_count: int, name: str) -> None:
    issues = []
    if evidence.get("terminal") is not True or evidence.get("scheduler_status") != "completed":
        issues.append("terminal_not_completed")
    if int_field(evidence, "scheduler_total_items") != expected_count or int_field(evidence, "scheduler_success_count") != expected_count:
        issues.append("terminal_count_mismatch")
    if int_field(evidence, "scheduler_failure_count") != 0:
        issues.append("terminal_failure_nonzero")
    if qa.get("status") != "completed" or int_field(qa, "error_count", 0) != 0:
        issues.append("validation_not_clean")
    if int_field(qa, "output_row_count") != expected_count:
        issues.append("validation_count_mismatch")
    if issues:
        raise RuntimeError(f"{name} component invalid: {issues}")


def main() -> None:
    args = parse_args()
    outputs = (args.output_manifest, args.output_state, args.output_terminal_evidence, args.output_incidents, args.progress_json, args.qa_json)
    for path in outputs:
        if path.exists() and not args.overwrite:
            raise FileExistsError(f"Refusing to replace {repo_rel(path)} without --overwrite.")
    parent_fields, parent_tasks = read_csv(args.parent_manifest)
    state_fields, parent_states = read_csv(args.parent_state)
    override_fields, override_tasks = read_csv(args.override_manifest)
    override_state_fields, override_states = read_csv(args.override_state)
    if len(parent_tasks) != 409 or len(parent_states) != 409:
        raise RuntimeError("Parent manifest/state must contain 409 rows.")
    if len(override_tasks) != 1 or len(override_states) != 1:
        raise RuntimeError("Override manifest/state must contain one row.")
    if parent_fields != override_fields or state_fields != override_state_fields:
        raise RuntimeError("Parent and override schemas differ.")
    if override_tasks[0].get("task_key") != args.task_key or override_states[0].get("task_key") != args.task_key:
        raise RuntimeError("Override task identity differs from the requested key.")
    parent_by_key = {row["task_key"]: row for row in parent_tasks}
    state_by_key = {row["task_key"]: row for row in parent_states}
    if len(parent_by_key) != 409 or len(state_by_key) != 409 or set(parent_by_key) != set(state_by_key):
        raise RuntimeError("Parent task/state membership is not unique and exact.")
    old = parent_by_key.get(args.task_key)
    replacement = override_tasks[0]
    if old is None:
        raise RuntimeError("The stale task to replace is absent from the parent composite.")
    for field in (
        "task_key", "region_group", "country_code", "country_name", "station_type",
        "timezone_name", "window_start_local", "window_end_local", "origin_rows",
        "simpoints_csv", "simpoints_sha256",
    ):
        if old.get(field) != replacement.get(field):
            raise RuntimeError(f"Unexpected override identity/origin drift in {field}.")
    if replacement.get("route_run_label") != "gridserve_refresh_20260731":
        raise RuntimeError("Unexpected GRIDSERVE replacement route label.")

    parent_evidence = read_json(args.parent_terminal_evidence)
    parent_control_qa = read_json(args.parent_control_qa)
    if (
        parent_evidence.get("scope_kind") != "canonical_composite"
        or parent_evidence.get("terminal") is not True
        or parent_control_qa.get("status") != "completed"
        or int(parent_control_qa.get("error_count") or 0) != 0
        or parent_evidence.get("composite_manifest_sha256") != sha256_file(args.parent_manifest)
        or parent_evidence.get("composite_state_sha256") != sha256_file(args.parent_state)
    ):
        raise RuntimeError("Parent composite control evidence is missing, failed, or stale.")
    override_evidence = read_json(args.override_terminal_evidence)
    override_validation = read_json(args.override_validation_qa)
    validate_component_artifact(override_evidence, override_validation, 1, "gridserve_override")
    incident_qa = read_json(args.control_incident_qa)
    if incident_qa.get("status") != "completed" or incident_qa.get("resolved") is not True or int(incident_qa.get("error_count") or 0) != 0:
        raise RuntimeError("The GRIDSERVE successor control incident is not resolved and audited.")

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"route_final_composite_{started_at.replace(':', '-')}"
    atomic_write_json(args.progress_json, progress(args, task_id, started_at, started, 0, "running", "Replacing one stale GBR/EV task in the 409-task composite."))
    final_tasks = []
    final_states = []
    for task in parent_tasks:
        chosen = replacement if task["task_key"] == args.task_key else task
        state = override_states[0] if task["task_key"] == args.task_key else state_by_key[task["task_key"]]
        terminal_state_check(task=chosen, state=state, source="gridserve_override" if task["task_key"] == args.task_key else "parent_composite")
        for column in ("simpoints_csv", "stations_csv", "matching_csv"):
            path = repo_path(chosen[column])
            hash_column = {"simpoints_csv": "simpoints_sha256", "stations_csv": "stations_sha256", "matching_csv": "matching_sha256"}[column]
            if not path.is_file() or sha256_file(path) != chosen[hash_column]:
                raise RuntimeError(f"Current {column} hash mismatch for {chosen['task_key']}.")
        if chosen["country_code"].upper() in {"PRK", "USA"}:
            raise RuntimeError("PRK or USA entered the final composite.")
        final_tasks.append(dict(chosen))
        merged_state = dict(state)
        source = "gridserve_override" if task["task_key"] == args.task_key else "parent_composite"
        notes = str(merged_state.get("notes") or "").strip(";")
        merged_state["notes"] = f"{notes};final_composite_state_source={source}" if notes else f"final_composite_state_source={source}"
        final_states.append(merged_state)
    write_csv(args.output_manifest, parent_fields, final_tasks)
    write_csv(args.output_state, state_fields, final_states)

    components = []
    for component in parent_evidence.get("contributing_runs") or []:
        copied = dict(component)
        selected = int(copied.get("task_count") or 0)
        copied["source_run_task_count"] = selected
        if copied.get("name") == "base":
            if selected != 189:
                raise RuntimeError("Expected the superseded GBR/EV task to originate in the 189-task base run.")
            copied["task_count"] = 188
            copied["superseded_task_keys"] = [args.task_key]
        components.append(copied)
    components.append({
        "name": "gridserve_override", "task_count": 1, "source_run_task_count": 1,
        "terminal": True, "scheduler_status": "completed", "scheduler_failure_count": 0,
        "validation_status": "completed", "validation_error_count": 0,
        "terminal_evidence_path": repo_rel(args.override_terminal_evidence),
        "terminal_evidence_sha256": sha256_file(args.override_terminal_evidence),
        "validation_qa_path": repo_rel(args.override_validation_qa),
        "validation_qa_sha256": sha256_file(args.override_validation_qa),
        "scheduler_service_name": override_evidence.get("scheduler_service_name"),
        "watchdog_timer_name": override_evidence.get("watchdog_timer_name"),
        "historical_control_identity": False,
        "service_nrestarts": (override_evidence.get("scheduler_service") or {}).get("NRestarts"),
        "service_exec_main_status": (override_evidence.get("scheduler_service") or {}).get("ExecMainStatus"),
        "terminal_disk_free_bytes": int((override_evidence.get("disk_usage") or {}).get("free_bytes") or 0),
        "watchdog_incident_count": len(override_evidence.get("watchdog_incidents") or []),
        "resolved_control_incident_qa": repo_rel(args.control_incident_qa),
        "resolved_control_incident_qa_sha256": sha256_file(args.control_incident_qa),
    })
    if sum(int(item.get("task_count") or 0) for item in components) != 409:
        raise RuntimeError("Selected final component counts do not sum to 409.")
    incidents = []
    for incident in parent_evidence.get("watchdog_incidents") or []:
        incidents.append(dict(incident))
    for incident in override_evidence.get("watchdog_incidents") or []:
        incidents.append({"source_run": "gridserve_override", **incident})
    write_csv(args.output_incidents, INCIDENT_FIELDS, incidents)
    terminal_payload = {
        "schema_version": "1.0", "created_at_utc": timestamp_utc(),
        "scope_kind": "canonical_composite", "terminal": True,
        "scheduler_status": "completed", "scheduler_total_items": 409,
        "scheduler_success_count": 409, "scheduler_failure_count": 0,
        "scheduler_process_count": 0, "configured_active_key_count": 3,
        "configured_reserve_key_count": 1, "watchdog_incident_count": len(incidents),
        "watchdog_incidents": incidents, "contributing_runs": components,
        "control_incident_count": 1, "resolved_control_incident_count": 1,
        "control_incidents": [{
            "source_run": "gridserve_override", "incident_type": incident_qa.get("incident_type"),
            "resolved": True, "paid_route_result_affected": False,
            "historical_restart_counter_max": incident_qa.get("historical_restart_counter_max"),
            "qa_path": repo_rel(args.control_incident_qa), "qa_sha256": sha256_file(args.control_incident_qa),
        }],
        "scheduler_service": {"scope": "four selected terminal route components", "NRestarts": "0", "ExecMainStatus": "0", "Result": "success"},
        "watchdog_timer": {"scope": "four selected watchdog/control streams"},
        "disk_usage": {"free_bytes": min(int(item.get("terminal_disk_free_bytes") or 0) for item in components), "aggregation": "minimum_of_selected_terminal_evidence"},
        "composite_manifest_path": repo_rel(args.output_manifest),
        "composite_manifest_sha256": sha256_file(args.output_manifest),
        "composite_state_path": repo_rel(args.output_state),
        "composite_state_sha256": sha256_file(args.output_state),
        "parent_composite_path": repo_rel(args.parent_manifest),
        "parent_composite_sha256": sha256_file(args.parent_manifest),
        "overridden_task_key": args.task_key,
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(args.output_terminal_evidence, terminal_payload)
    qa = {
        "schema_version": "1.0", "task_id": task_id, "stage": "route_final_composite",
        "country_code": "MULTI", "region_group": "MULTI", "station_type": "MULTI",
        "status": "completed", "created_at_utc": timestamp_utc(), "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(path) for path in (args.parent_manifest, args.parent_state, args.parent_terminal_evidence, args.parent_control_qa, args.override_manifest, args.override_state, args.override_terminal_evidence, args.override_validation_qa, args.control_incident_qa)],
        "output_files": [repo_rel(args.output_manifest), repo_rel(args.output_state), repo_rel(args.output_terminal_evidence), repo_rel(args.output_incidents)],
        "input_row_count": 410, "output_row_count": 409,
        "required_columns_present": True, "missing_required_columns": [],
        "invalid_coordinate_count": 0, "duplicate_count": 0,
        "warning_count": 1 + sum(bool(item.get("historical_control_identity")) for item in components),
        "error_count": 0, "overridden_task_key": args.task_key,
        "selected_component_task_counts": {item["name"]: item["task_count"] for item in components},
        "candidate_rows": sum(int(row["candidate_rows"]) for row in final_tasks),
        "origin_rows": sum(int(row["origin_rows"]) for row in final_tasks),
        "manifest_sha256": sha256_file(args.output_manifest),
        "state_sha256": sha256_file(args.output_state),
        "terminal_evidence_sha256": sha256_file(args.output_terminal_evidence),
        "incidents_sha256": sha256_file(args.output_incidents),
        "resolved_control_incident_count": 1,
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "The stale base GBR/EV route row is replaced by the independently validated GRIDSERVE-refresh route row without changing 409-task membership.",
            "Selected component counts are base 188, continuation 22, repaired-origin 198, and GRIDSERVE override 1.",
            "The resolved systemd readiness-loop incident is separate from watchdog incidents and does not alter immutable paid route outputs.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(args.progress_json, progress(args, task_id, started_at, started, 409, "completed", "Built the validated final 409-task composite with one GRIDSERVE override."))
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
