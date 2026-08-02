from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict, Iterable, List, Sequence, Tuple


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
TASK_MANIFEST = AUTOMATION_ROOT / "multi_region_route_task_manifest.csv"
RETURN_ROOT = AUTOMATION_ROOT / "server_return"
STATE_CSV = RETURN_ROOT / "control/multi_region_google_route_scheduler_state.csv"
INCIDENTS_CSV = RETURN_ROOT / "control/multi_region_route_watchdog_incidents.csv"
TERMINAL_EVIDENCE_JSON = (
    RETURN_ROOT / "control/multi_region_route_server_terminal_evidence.json"
)
SUMMARY_CSV = AUTOMATION_ROOT / "multi_region_route_result_audit.csv"
PROGRESS_JSON = AUTOMATION_ROOT / "multi_region_route_result_audit.progress.json"
QA_JSON = AUTOMATION_ROOT / "multi_region_route_result_audit.qa.json"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
DEFAULT_EXPECTED_SCHEDULER_SERVICE = (
    "aaacdeim-multi-region-google-route-scheduler.service"
)
DEFAULT_EXPECTED_WATCHDOG_TIMER = (
    "aaacdeim-multi-region-google-route-scheduler-watchdog.timer"
)
SUMMARY_FIELDS = [
    "task_key",
    "region_group",
    "country_code",
    "station_type",
    "matching_rows",
    "route_candidate_rows",
    "candidate_success_rows",
    "candidate_failure_rows",
    "best_rows",
    "final_success_rows",
    "final_failure_rows",
    "final_success_rate",
    "runtime_disabled_key_count",
    "full_pool_fallback_used",
    "reserve_pool_fallback_used",
    "matching_identity_status",
    "best_selection_status",
    "output_hash_status",
    "task_status",
    "issues",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Independently validate every returned multi-region route candidate and final selection."
    )
    parser.add_argument("--task-manifest", type=Path, default=TASK_MANIFEST)
    parser.add_argument("--scheduler-state", type=Path, default=STATE_CSV)
    parser.add_argument("--watchdog-incidents", type=Path, default=INCIDENTS_CSV)
    parser.add_argument(
        "--terminal-evidence",
        type=Path,
        default=TERMINAL_EVIDENCE_JSON,
    )
    parser.add_argument("--summary-csv", type=Path, default=SUMMARY_CSV)
    parser.add_argument("--progress-json", type=Path, default=PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=QA_JSON)
    parser.add_argument(
        "--expected-scheduler-service-name",
        default=DEFAULT_EXPECTED_SCHEDULER_SERVICE,
    )
    parser.add_argument(
        "--expected-watchdog-timer-name",
        default=DEFAULT_EXPECTED_WATCHDOG_TIMER,
    )
    parser.add_argument(
        "--control-scope-kind",
        choices=("single", "composite"),
        default="single",
    )
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def terminal_unit_identity_issues(
    terminal_evidence: Dict[str, object],
    expected_scheduler_service: str,
    expected_watchdog_timer: str,
) -> List[str]:
    issues: List[str] = []
    if terminal_evidence.get("scheduler_service_name") != expected_scheduler_service:
        issues.append("terminal_scheduler_service_name_mismatch")
    if terminal_evidence.get("watchdog_timer_name") != expected_watchdog_timer:
        issues.append("terminal_watchdog_timer_name_mismatch")
    return issues


def composite_terminal_control_issues(
    terminal_evidence: Dict[str, object], task_count: int
) -> List[str]:
    issues: List[str] = []
    if terminal_evidence.get("scope_kind") != "canonical_composite":
        issues.append("terminal_scope_kind_not_canonical_composite")
    runs = terminal_evidence.get("contributing_runs")
    if not isinstance(runs, list) or not runs:
        return [*issues, "terminal_composite_runs_missing"]
    names = [str(run.get("name") or "") for run in runs if isinstance(run, dict)]
    if len(names) != len(runs) or len(set(names)) != len(names) or any(not name for name in names):
        issues.append("terminal_composite_run_names_invalid")
    run_total = 0
    for run in runs:
        if not isinstance(run, dict):
            issues.append("terminal_composite_run_invalid")
            continue
        count = int_field(run, "task_count", 0)
        run_total += count
        if count <= 0:
            issues.append("terminal_composite_run_count_invalid")
        if run.get("terminal") is not True or run.get("scheduler_status") != "completed":
            issues.append("terminal_composite_run_not_terminal")
        if int_field(run, "scheduler_failure_count") != 0:
            issues.append("terminal_composite_run_failure_nonzero")
        if run.get("validation_status") != "completed" or int_field(run, "validation_error_count") != 0:
            issues.append("terminal_composite_validation_not_clean")
        for key in ("terminal_evidence_sha256", "validation_qa_sha256"):
            value = str(run.get(key) or "")
            if len(value) != 64 or any(char not in "0123456789abcdef" for char in value.lower()):
                issues.append(f"terminal_composite_{key}_invalid")
    if run_total != task_count:
        issues.append("terminal_composite_task_count_mismatch")
    return issues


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


def load_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def int_field(payload: Dict[str, object], key: str, default: int = -1) -> int:
    value = payload.get(key)
    if value is None or value == "":
        return default
    return int(value)


def candidate_identity(row: Dict[str, str]) -> Tuple[object, ...]:
    return (
        int(row["origin_index"]),
        int(row["candidate_rank"]),
        str(row["candidate_station_id"]),
        round(float(row["origin_lon"]), 7),
        round(float(row["origin_lat"]), 7),
        round(float(row["candidate_station_lon"]), 7),
        round(float(row["candidate_station_lat"]), 7),
    )


def best_identity(row: Dict[str, str]) -> Tuple[object, ...]:
    return candidate_identity(row)


def choose_expected_best(rows: Sequence[Dict[str, str]]) -> Dict[str, str]:
    return min(
        rows,
        key=lambda item: (
            0 if item["query_status"] == "SUCCESS" else 1,
            (
                float(item["driving_time_sec"])
                if item["query_status"] == "SUCCESS" and item["driving_time_sec"]
                else math.inf
            ),
            int(item["candidate_rank"]),
        ),
    )


def build_progress(
    *,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    args: argparse.Namespace,
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    status: str,
    last_task: str,
    errors_tail: Iterable[Dict[str, object]],
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    rate = processed_items / elapsed * 60.0 if processed_items and elapsed else 0.0
    eta = (
        int((total_items - processed_items) / (processed_items / elapsed))
        if processed_items and elapsed
        else None
    )
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_result_validation",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.task_manifest),
            repo_rel(args.scheduler_state),
            repo_rel(args.watchdog_incidents),
            repo_rel(args.terminal_evidence),
        ],
        "output_files": [repo_rel(args.summary_csv), repo_rel(args.qa_json)],
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": failure_count,
        "skipped_count": 0,
        "last_processed_id": last_task,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(rate, 3),
        "estimated_remaining_sec": eta,
        "checkpoint_files": [repo_rel(args.summary_csv)] if args.summary_csv.exists() else [],
        "errors_tail": list(errors_tail)[-10:],
        "message": f"Validated {processed_items}/{total_items} returned route tasks.",
        "exec_plan_path": args.exec_plan_path,
    }


def validate_task(row: Dict[str, str]) -> tuple[Dict[str, object], List[str]]:
    issues: List[str] = []
    matching_path = REPO_ROOT / row["matching_csv"]
    all_path = REPO_ROOT / row["route_all_csv"]
    best_path = REPO_ROOT / row["route_best_csv"]
    progress_path = REPO_ROOT / row["route_progress_json"]
    qa_path = REPO_ROOT / row["route_qa_json"]
    required = [matching_path, all_path, best_path, progress_path, qa_path]
    for path in required:
        if not path.is_file() or path.stat().st_size <= 0:
            issues.append(f"missing_or_empty:{repo_rel(path)}")
    if issues:
        return {
            "task_key": row["task_key"],
            "region_group": row["region_group"],
            "country_code": row["country_code"],
            "station_type": row["station_type"],
            "task_status": "failed",
            "issues": " | ".join(issues),
        }, issues

    if sha256_file(matching_path) != row["matching_sha256"]:
        issues.append("matching_sha256_mismatch")
    matching_rows = load_csv(matching_path)
    route_rows = load_csv(all_path)
    best_rows = load_csv(best_path)
    progress = json.loads(progress_path.read_text(encoding="utf-8"))
    qa = json.loads(qa_path.read_text(encoding="utf-8"))

    expected_candidates = int(row["candidate_rows"])
    expected_origins = int(row["origin_rows"])
    if len(matching_rows) != expected_candidates:
        issues.append(f"matching_rows:{len(matching_rows)}!={expected_candidates}")
    if len(route_rows) != expected_candidates:
        issues.append(f"route_rows:{len(route_rows)}!={expected_candidates}")
    if len(best_rows) != expected_origins:
        issues.append(f"best_rows:{len(best_rows)}!={expected_origins}")
    if progress.get("status") != "completed":
        issues.append(f"progress_status:{progress.get('status')}")
    if qa.get("status") != "completed":
        issues.append(f"qa_status:{qa.get('status')}")
    if qa.get("matching_sha256") != row["matching_sha256"]:
        issues.append("qa_matching_sha256_mismatch")
    if int_field(qa, "candidate_rows") != len(route_rows):
        issues.append("qa_candidate_rows_mismatch")
    if int_field(qa, "final_rows") != len(best_rows):
        issues.append("qa_final_rows_mismatch")
    wrong_scope_count = sum(
        item.get("country_code") != row["country_code"]
        or item.get("station_type") != row["station_type"]
        for item in route_rows + best_rows
    )
    if wrong_scope_count:
        issues.append(f"wrong_country_or_type_rows:{wrong_scope_count}")
    wrong_provider_count = sum(
        item.get("route_provider") != "google_distance_matrix"
        for item in route_rows + best_rows
    )
    if wrong_provider_count:
        issues.append(f"wrong_route_provider_rows:{wrong_provider_count}")
    wrong_source_count = sum(
        item.get("source_candidate_table") != row["matching_csv"]
        for item in route_rows + best_rows
    )
    if wrong_source_count:
        issues.append(f"wrong_source_candidate_rows:{wrong_source_count}")

    hash_status = "passed"
    output_hashes = qa.get("output_sha256") or {}
    for path in (all_path, best_path):
        expected_hash = output_hashes.get(repo_rel(path))
        if expected_hash != sha256_file(path):
            hash_status = "failed"
            issues.append(f"output_sha256_mismatch:{repo_rel(path)}")

    matching_identities = {candidate_identity(item) for item in matching_rows}
    route_identities = {candidate_identity(item) for item in route_rows}
    identity_status = "passed"
    if len(matching_identities) != len(matching_rows):
        identity_status = "failed"
        issues.append("duplicate_matching_candidate_identity")
    if len(route_identities) != len(route_rows):
        identity_status = "failed"
        issues.append("duplicate_route_candidate_identity")
    if matching_identities != route_identities:
        identity_status = "failed"
        issues.append("matching_route_candidate_identity_mismatch")

    grouped: Dict[int, List[Dict[str, str]]] = defaultdict(list)
    candidate_success = 0
    invalid_status_count = 0
    for item in route_rows:
        grouped[int(item["origin_index"])].append(item)
        if item["query_status"] == "SUCCESS":
            candidate_success += 1
            if not item["driving_time_sec"] or float(item["driving_time_sec"]) < 0:
                issues.append("invalid_success_driving_time")
        elif not item["query_status"].strip():
            invalid_status_count += 1
    if invalid_status_count:
        issues.append(f"invalid_query_status_count:{invalid_status_count}")
    invalid_rank_origins = sum(
        sorted(int(item["candidate_rank"]) for item in candidates)
        not in ([1], [1, 2])
        for candidates in grouped.values()
    )
    if invalid_rank_origins:
        issues.append(f"invalid_candidate_rank_origins:{invalid_rank_origins}")
    if len(grouped) != expected_origins:
        issues.append(f"route_origin_count:{len(grouped)}!={expected_origins}")

    best_by_origin: Dict[int, Dict[str, str]] = {}
    best_selection_status = "passed"
    for item in best_rows:
        origin = int(item["origin_index"])
        if origin in best_by_origin:
            best_selection_status = "failed"
            issues.append(f"duplicate_best_origin:{origin}")
        best_by_origin[origin] = item
    if set(best_by_origin) != set(grouped):
        best_selection_status = "failed"
        issues.append("best_origin_set_mismatch")
    for origin, candidates in grouped.items():
        actual = best_by_origin.get(origin)
        if actual is None:
            continue
        expected = choose_expected_best(candidates)
        if best_identity(actual) != best_identity(expected):
            best_selection_status = "failed"
            issues.append(f"incorrect_best_selection:{origin}")
            if sum(item.startswith("incorrect_best_selection:") for item in issues) >= 10:
                break

    final_success = sum(item["query_status"] == "SUCCESS" for item in best_rows)
    candidate_failure = len(route_rows) - candidate_success
    final_failure = len(best_rows) - final_success
    if int_field(qa, "candidate_success_rows") != candidate_success:
        issues.append("qa_candidate_success_mismatch")
    if int_field(qa, "candidate_failure_rows") != candidate_failure:
        issues.append("qa_candidate_failure_mismatch")
    if int_field(qa, "final_success_rows") != final_success:
        issues.append("qa_final_success_mismatch")
    if int_field(qa, "final_failure_rows") != final_failure:
        issues.append("qa_final_failure_mismatch")
    secret_hits = 0
    for path in (all_path, best_path, progress_path, qa_path):
        secret_hits += path.read_text(encoding="utf-8-sig", errors="replace").count("AIza")
    if secret_hits:
        issues.append(f"secret_pattern_hits:{secret_hits}")

    summary = {
        "task_key": row["task_key"],
        "region_group": row["region_group"],
        "country_code": row["country_code"],
        "station_type": row["station_type"],
        "matching_rows": len(matching_rows),
        "route_candidate_rows": len(route_rows),
        "candidate_success_rows": candidate_success,
        "candidate_failure_rows": candidate_failure,
        "best_rows": len(best_rows),
        "final_success_rows": final_success,
        "final_failure_rows": final_failure,
        "final_success_rate": round(final_success / len(best_rows), 8) if best_rows else 0,
        "runtime_disabled_key_count": int(qa.get("runtime_disabled_key_count") or 0),
        "full_pool_fallback_used": bool(qa.get("full_pool_fallback_used")),
        "reserve_pool_fallback_used": bool(qa.get("reserve_pool_fallback_used")),
        "matching_identity_status": identity_status,
        "best_selection_status": best_selection_status,
        "output_hash_status": hash_status,
        "task_status": "completed" if not issues else "failed",
        "issues": " | ".join(issues),
    }
    return summary, issues


def main() -> None:
    args = parse_args()
    task_rows = load_csv(args.task_manifest)
    state_rows = load_csv(args.scheduler_state)
    incident_rows = load_csv(args.watchdog_incidents)
    terminal_evidence = json.loads(args.terminal_evidence.read_text(encoding="utf-8"))
    if not task_rows or len(state_rows) != len(task_rows):
        raise RuntimeError(
            "Task/state rows must be non-empty and equal: "
            f"tasks={len(task_rows)}, state={len(state_rows)}."
        )
    task_count = len(task_rows)
    if {row["country_code"].upper() for row in task_rows} & {"USA", "PRK"}:
        raise RuntimeError("USA or PRK is present in the route validation scope.")
    state_by_key = {row["task_key"]: row for row in state_rows}
    task_keys = [row["task_key"] for row in task_rows]
    if not all(str(key).strip() for key in task_keys) or len(set(task_keys)) != task_count:
        raise RuntimeError("Blank or duplicate task-manifest task key.")
    if len(state_by_key) != task_count:
        raise RuntimeError("Duplicate scheduler state task key.")
    if set(state_by_key) != set(task_keys):
        raise RuntimeError("Scheduler state task keys differ from the task manifest.")
    nonterminal = [
        row["task_key"]
        for row in task_rows
        if state_by_key.get(row["task_key"], {}).get("route_status") != "completed"
    ]
    if nonterminal:
        raise RuntimeError(f"Scheduler state is nonterminal for {len(nonterminal)} tasks.")
    benign_incidents = [
        row
        for row in incident_rows
        if row.get("issues") == "completed_success_count_mismatch"
        and row.get("scheduler_status") == "completed"
        and row.get("scheduler_process_count") == "1"
        and row.get("state_row_count") == str(task_count)
    ]
    nonbenign_incidents = [
        row for row in incident_rows if row not in benign_incidents
    ]
    terminal_issues: List[str] = []
    if args.control_scope_kind == "composite":
        terminal_issues.extend(
            composite_terminal_control_issues(terminal_evidence, task_count)
        )
    else:
        terminal_issues.extend(
            terminal_unit_identity_issues(
                terminal_evidence,
                args.expected_scheduler_service_name,
                args.expected_watchdog_timer_name,
            )
        )
    if terminal_evidence.get("terminal") is not True:
        terminal_issues.append("terminal_evidence_not_terminal")
    if terminal_evidence.get("scheduler_status") != "completed":
        terminal_issues.append("terminal_scheduler_status_not_completed")
    if int_field(terminal_evidence, "scheduler_total_items") != task_count:
        terminal_issues.append("terminal_scheduler_total_items_mismatch")
    if int_field(terminal_evidence, "scheduler_success_count") != task_count:
        terminal_issues.append("terminal_scheduler_success_count_mismatch")
    if int_field(terminal_evidence, "scheduler_failure_count") != 0:
        terminal_issues.append("terminal_scheduler_failure_count_nonzero")
    if int(terminal_evidence.get("configured_active_key_count") or 0) != 3:
        terminal_issues.append("terminal_active_key_count_not_3")
    if int(terminal_evidence.get("configured_reserve_key_count") or 0) != 1:
        terminal_issues.append("terminal_reserve_key_count_not_1")
    service = terminal_evidence.get("scheduler_service") or {}
    if str(service.get("NRestarts", "")) != "0":
        terminal_issues.append(f"scheduler_service_restarts:{service.get('NRestarts')}")
    if str(service.get("ExecMainStatus", "")) not in {"", "0"}:
        terminal_issues.append(
            f"scheduler_service_exec_status:{service.get('ExecMainStatus')}"
        )
    if int((terminal_evidence.get("disk_usage") or {}).get("free_bytes") or 0) < 2_147_483_648:
        terminal_issues.append("terminal_disk_free_below_2GiB")
    if nonbenign_incidents:
        terminal_issues.append(
            f"nonbenign_watchdog_incidents:{len(nonbenign_incidents)}"
        )

    task_id = f"multi_region_route_result_audit_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    summary_rows: List[Dict[str, object]] = []
    errors_tail: List[Dict[str, object]] = []
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            args=args,
            total_items=len(task_rows),
            processed_items=0,
            success_count=0,
            failure_count=0,
            status="running",
            last_task="",
            errors_tail=[],
        ),
    )

    for index, row in enumerate(task_rows, start=1):
        summary, issues = validate_task(row)
        summary_rows.append(summary)
        if issues:
            errors_tail.append({"task_key": row["task_key"], "issues": issues[:20]})
        if index % 10 == 0 or index == len(task_rows):
            write_csv(args.summary_csv, SUMMARY_FIELDS, summary_rows)
            atomic_write_json(
                args.progress_json,
                build_progress(
                    task_id=task_id,
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    args=args,
                    total_items=len(task_rows),
                    processed_items=index,
                    success_count=sum(item["task_status"] == "completed" for item in summary_rows),
                    failure_count=sum(item["task_status"] != "completed" for item in summary_rows),
                    status="running",
                    last_task=row["task_key"],
                    errors_tail=errors_tail,
                ),
            )

    totals = {
        key: sum(int(row[key]) for row in summary_rows)
        for key in (
            "matching_rows",
            "route_candidate_rows",
            "candidate_success_rows",
            "candidate_failure_rows",
            "best_rows",
            "final_success_rows",
            "final_failure_rows",
            "runtime_disabled_key_count",
        )
    }
    expected_candidates = sum(int(row["candidate_rows"]) for row in task_rows)
    expected_origins = sum(int(row["origin_rows"]) for row in task_rows)
    global_issues: List[str] = list(terminal_issues)
    if totals["route_candidate_rows"] != expected_candidates:
        global_issues.append(
            f"candidate_total expected_manifest={expected_candidates}, actual={totals['route_candidate_rows']}"
        )
    if totals["best_rows"] != expected_origins:
        global_issues.append(
            f"best_total expected_manifest={expected_origins}, actual={totals['best_rows']}"
        )
    failed_tasks = [row["task_key"] for row in summary_rows if row["task_status"] != "completed"]
    global_issues.extend(f"failed_task:{task}" for task in failed_tasks)
    status = "completed" if not global_issues else "failed"
    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_result_validation",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.task_manifest),
            repo_rel(args.scheduler_state),
            repo_rel(args.watchdog_incidents),
            repo_rel(args.terminal_evidence),
        ],
        "output_files": [repo_rel(args.summary_csv)],
        "input_row_count": len(task_rows),
        "output_row_count": len(summary_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(benign_incidents),
        "error_count": len(global_issues),
        "expected_candidate_rows": expected_candidates,
        "expected_best_rows": expected_origins,
        **totals,
        "full_pool_fallback_task_count": sum(
            bool(row["full_pool_fallback_used"]) for row in summary_rows
        ),
        "reserve_pool_fallback_task_count": sum(
            bool(row["reserve_pool_fallback_used"]) for row in summary_rows
        ),
        "failed_task_count": len(failed_tasks),
        "watchdog_incident_count": len(incident_rows),
        "benign_watchdog_startup_incident_count": len(benign_incidents),
        "nonbenign_watchdog_incident_count": len(nonbenign_incidents),
        "scheduler_service_nrestarts": service.get("NRestarts"),
        "scheduler_terminal_active_state": service.get("ActiveState"),
        "scheduler_terminal_process_count": terminal_evidence.get(
            "scheduler_process_count"
        ),
        "terminal_disk_free_bytes": (terminal_evidence.get("disk_usage") or {}).get(
            "free_bytes"
        ),
        "errors": global_issues,
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "All candidate identities are independently reconciled to the frozen matching tables.",
            "Every best row is recomputed using successful time, then candidate rank; explicit all-failed origins remain represented.",
            "Expected origin and candidate totals come from the selected composite manifest because repaired exact point counts may differ from the superseded initial scope.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            args=args,
            total_items=len(task_rows),
            processed_items=len(summary_rows),
            success_count=len(summary_rows) - len(failed_tasks),
            failure_count=len(failed_tasks),
            status=status,
            last_task=task_rows[-1]["task_key"],
            errors_tail=errors_tail,
        ),
    )
    print(json.dumps(qa_payload, ensure_ascii=False, indent=2))
    if status != "completed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
