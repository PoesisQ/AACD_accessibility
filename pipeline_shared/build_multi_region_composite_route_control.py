"""Build auditable terminal control evidence for the three-scenario route composite."""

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


AUTO = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
EXEC_PLAN = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
RUN_SPECS = {
    "base": 189,
    "continuation": 22,
    "repair": 198,
}
INCIDENT_FIELDS = [
    "source_run",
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
    parser.add_argument(
        "--composite-manifest",
        type=Path,
        default=AUTO / "multi_region_route_composite_manifest.csv",
    )
    parser.add_argument(
        "--composite-state",
        type=Path,
        default=AUTO / "multi_region_route_composite_state.csv",
    )
    parser.add_argument(
        "--base-terminal-evidence",
        type=Path,
        default=AUTO / "server_return_base_completed_v2/control/base_valid_completed_v2_route_server_terminal_evidence.json",
    )
    parser.add_argument(
        "--base-validation-qa",
        type=Path,
        default=AUTO / "base_completed_route_validation_v2.qa.json",
    )
    parser.add_argument(
        "--continuation-terminal-evidence",
        type=Path,
        default=AUTO / "server_return_valid_remainder/control/valid_remainder_route_server_terminal_evidence.json",
    )
    parser.add_argument(
        "--continuation-validation-qa",
        type=Path,
        default=AUTO / "valid_remainder_route_validation.qa.json",
    )
    parser.add_argument("--repair-terminal-evidence", type=Path, required=True)
    parser.add_argument("--repair-validation-qa", type=Path, required=True)
    parser.add_argument(
        "--output-evidence",
        type=Path,
        default=AUTO / "multi_region_route_composite_terminal_evidence.json",
    )
    parser.add_argument(
        "--output-incidents",
        type=Path,
        default=AUTO / "multi_region_route_composite_watchdog_incidents.csv",
    )
    parser.add_argument(
        "--progress-json",
        type=Path,
        default=AUTO / "multi_region_route_composite_control.progress.json",
    )
    parser.add_argument(
        "--qa-json",
        type=Path,
        default=AUTO / "multi_region_route_composite_control.qa.json",
    )
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def read_json(path: Path) -> Dict[str, object]:
    return json.loads(path.read_text(encoding="utf-8"))


def int_field(payload: Dict[str, object], key: str, default: int = -1) -> int:
    value = payload.get(key)
    if value is None or value == "":
        return default
    return int(value)


def validate_component(
    name: str,
    expected_count: int,
    evidence_path: Path,
    qa_path: Path,
) -> tuple[Dict[str, object], Dict[str, object], Dict[str, object]]:
    evidence = read_json(evidence_path)
    qa = read_json(qa_path)
    issues: List[str] = []
    if evidence.get("terminal") is not True:
        issues.append("terminal_false")
    if evidence.get("scheduler_status") != "completed":
        issues.append("scheduler_not_completed")
    if int_field(evidence, "scheduler_total_items") != expected_count:
        issues.append("terminal_total_mismatch")
    if int_field(evidence, "scheduler_success_count") != expected_count:
        issues.append("terminal_success_mismatch")
    if int_field(evidence, "scheduler_failure_count") != 0:
        issues.append("terminal_failure_nonzero")
    if int_field(evidence, "configured_active_key_count") != 3:
        issues.append("active_key_count_not_3")
    if int_field(evidence, "configured_reserve_key_count") != 1:
        issues.append("reserve_key_count_not_1")
    if qa.get("status") != "completed" or int_field(qa, "error_count", 0) != 0:
        issues.append("validation_qa_not_clean")
    if int_field(qa, "output_row_count") != expected_count:
        issues.append("validation_qa_count_mismatch")
    if int_field(qa, "failed_task_count", 0) != 0:
        issues.append("validation_failed_tasks_nonzero")
    if int_field(qa, "nonbenign_watchdog_incident_count", 0) != 0:
        issues.append("nonbenign_watchdog_incidents")
    service = evidence.get("scheduler_service") or {}
    if str(service.get("NRestarts", "")) != "0":
        issues.append("service_restarts_nonzero")
    if str(service.get("ExecMainStatus", "")) not in {"", "0"}:
        issues.append("service_exit_nonzero")
    if issues:
        raise RuntimeError(f"Composite control component {name} failed: {issues}")
    run = {
        "name": name,
        "task_count": expected_count,
        "terminal": True,
        "scheduler_status": "completed",
        "scheduler_failure_count": 0,
        "validation_status": "completed",
        "validation_error_count": 0,
        "terminal_evidence_path": repo_rel(evidence_path),
        "terminal_evidence_sha256": sha256_file(evidence_path),
        "validation_qa_path": repo_rel(qa_path),
        "validation_qa_sha256": sha256_file(qa_path),
        "scheduler_service_name": evidence.get("scheduler_service_name"),
        "watchdog_timer_name": evidence.get("watchdog_timer_name"),
        "historical_control_identity": not bool(
            evidence.get("scheduler_service_name") and evidence.get("watchdog_timer_name")
        ),
        "service_nrestarts": service.get("NRestarts"),
        "service_exec_main_status": service.get("ExecMainStatus"),
        "terminal_disk_free_bytes": int(
            (evidence.get("disk_usage") or {}).get("free_bytes") or 0
        ),
        "watchdog_incident_count": len(evidence.get("watchdog_incidents") or []),
    }
    return evidence, qa, run


def progress_payload(
    args: argparse.Namespace,
    task_id: str,
    started_at: str,
    started: float,
    processed: int,
    status: str,
    message: str,
) -> Dict[str, object]:
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_composite_control",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.composite_manifest), repo_rel(args.composite_state)],
        "output_files": [repo_rel(args.output_evidence), repo_rel(args.output_incidents), repo_rel(args.qa_json)],
        "total_items": 3,
        "processed_items": processed,
        "success_count": processed if status != "failed" else 0,
        "failure_count": 1 if status == "failed" else 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(max(time.monotonic() - started, 0.0), 3),
        "rate_per_min": None,
        "estimated_remaining_sec": 0 if status == "completed" else None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    outputs = (args.output_evidence, args.output_incidents, args.progress_json, args.qa_json)
    for path in outputs:
        if path.exists() and not args.overwrite:
            raise FileExistsError(f"Refusing to replace {repo_rel(path)} without --overwrite.")
    manifest = read_csv(args.composite_manifest)
    state = read_csv(args.composite_state)
    if len(manifest) != 409 or len(state) != 409:
        raise RuntimeError("Composite manifest/state must both contain 409 rows.")
    manifest_keys = [row.get("task_key", "") for row in manifest]
    state_keys = [row.get("task_key", "") for row in state]
    if len(set(manifest_keys)) != 409 or set(manifest_keys) != set(state_keys):
        raise RuntimeError("Composite manifest/state task membership differs.")
    if any(row.get("route_status") != "completed" for row in state):
        raise RuntimeError("Composite state is not terminal.")

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"route_composite_control_{started_at.replace(':', '-')}"
    atomic_write_json(args.progress_json, progress_payload(args, task_id, started_at, started, 0, "running", "Validating three terminal route components."))

    paths = {
        "base": (args.base_terminal_evidence, args.base_validation_qa),
        "continuation": (args.continuation_terminal_evidence, args.continuation_validation_qa),
        "repair": (args.repair_terminal_evidence, args.repair_validation_qa),
    }
    components = []
    incidents: List[Dict[str, object]] = []
    evidences: Dict[str, Dict[str, object]] = {}
    for name, expected_count in RUN_SPECS.items():
        evidence, _validation, component = validate_component(
            name, expected_count, paths[name][0], paths[name][1]
        )
        evidences[name] = evidence
        components.append(component)
        for incident in evidence.get("watchdog_incidents") or []:
            incidents.append({"source_run": name, **incident})

    disk_free = min(item["terminal_disk_free_bytes"] for item in components)
    evidence_payload = {
        "schema_version": "1.0",
        "created_at_utc": timestamp_utc(),
        "scope_kind": "canonical_composite",
        "terminal": True,
        "scheduler_status": "completed",
        "scheduler_total_items": 409,
        "scheduler_success_count": 409,
        "scheduler_failure_count": 0,
        "scheduler_process_count": 0,
        "configured_active_key_count": 3,
        "configured_reserve_key_count": 1,
        "watchdog_incident_count": len(incidents),
        "watchdog_incidents": incidents,
        "contributing_runs": components,
        "scheduler_service": {
            "scope": "three terminal contributing services",
            "NRestarts": "0",
            "ExecMainStatus": "0",
            "Result": "success",
        },
        "watchdog_timer": {"scope": "three contributing watchdog streams"},
        "disk_usage": {"free_bytes": disk_free, "aggregation": "minimum_of_contributing_terminal_evidence"},
        "composite_manifest_path": repo_rel(args.composite_manifest),
        "composite_manifest_sha256": sha256_file(args.composite_manifest),
        "composite_state_path": repo_rel(args.composite_state),
        "composite_state_sha256": sha256_file(args.composite_state),
        "exec_plan_path": args.exec_plan_path,
    }
    write_csv(args.output_incidents, INCIDENT_FIELDS, incidents)
    atomic_write_json(args.output_evidence, evidence_payload)
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_composite_control",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.composite_manifest), repo_rel(args.composite_state), *[repo_rel(path) for pair in paths.values() for path in pair]],
        "output_files": [repo_rel(args.output_evidence), repo_rel(args.output_incidents)],
        "input_row_count": 409,
        "output_row_count": 409,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": sum(bool(item["historical_control_identity"]) for item in components),
        "error_count": 0,
        "component_task_counts": RUN_SPECS,
        "component_count": len(components),
        "watchdog_incident_count": len(incidents),
        "composite_manifest_sha256": sha256_file(args.composite_manifest),
        "composite_state_sha256": sha256_file(args.composite_state),
        "output_evidence_sha256": sha256_file(args.output_evidence),
        "output_incidents_sha256": sha256_file(args.output_incidents),
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Legacy base and continuation terminal evidence is preserved unchanged and identified by hash.",
            "The composite does not claim that one systemd unit ran all 409 tasks.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(args.progress_json, progress_payload(args, task_id, started_at, started, 3, "completed", "Built terminal composite control evidence from three validated scenarios."))
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
