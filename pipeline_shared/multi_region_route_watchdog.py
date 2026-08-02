"""One-shot application-level watchdog for the multi-region route scheduler."""

from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


AUTOMATION_ROOT = (
    REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
)
DEFAULT_MANIFEST = AUTOMATION_ROOT / "multi_region_route_task_manifest.csv"
DEFAULT_SCHEDULER_PROGRESS = (
    AUTOMATION_ROOT / "multi_region_google_route_scheduler.progress.json"
)
DEFAULT_STATE = (
    AUTOMATION_ROOT / "multi_region_google_route_scheduler_state.csv"
)
DEFAULT_PROGRESS = AUTOMATION_ROOT / "multi_region_route_watchdog.progress.json"
DEFAULT_QA = AUTOMATION_ROOT / "multi_region_route_watchdog.qa.json"
DEFAULT_INCIDENTS = AUTOMATION_ROOT / "multi_region_route_watchdog_incidents.csv"
EXEC_PLAN_PATH = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)
INCIDENT_FIELDS = [
    "checked_at_utc",
    "scheduler_status",
    "heartbeat_age_sec",
    "scheduler_process_count",
    "state_row_count",
    "disk_free_bytes",
    "issues",
]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_utc(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def read_csv(path: Path) -> List[Dict[str, str]]:
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def scheduler_process_count(manifest: Path) -> int:
    if os.name == "nt" or not Path("/proc").is_dir():
        return -1
    expected_manifest = str(manifest.resolve())
    count = 0
    for cmdline in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            command = cmdline.read_bytes().replace(b"\0", b" ").decode(
                "utf-8", errors="replace"
            )
        except OSError:
            continue
        if (
            "latin_america_google_route_scheduler.py" in command
            and expected_manifest in command
        ):
            count += 1
    return count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument(
        "--scheduler-progress",
        type=Path,
        default=DEFAULT_SCHEDULER_PROGRESS,
    )
    parser.add_argument("--state-manifest", type=Path, default=DEFAULT_STATE)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--incidents-csv", type=Path, default=DEFAULT_INCIDENTS)
    parser.add_argument("--heartbeat-max-age-sec", type=int, default=180)
    parser.add_argument("--minimum-free-bytes", type=int, default=5 * 1024**3)
    parser.add_argument(
        "--restart-service",
        default="",
        help="Optional systemd scheduler service to restart only for stale/missing process evidence.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started = time.monotonic()
    checked_at = utc_now()
    atomic_write_json(
        args.progress_json,
        {
            "schema_version": "1.0",
            "task_id": "multi_region_route_watchdog_{}".format(
                timestamp_utc().replace(":", "-")
            ),
            "stage": "route_scheduler_watchdog",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "MULTI",
            "status": "running",
            "started_at_utc": timestamp_utc(),
            "updated_at_utc": timestamp_utc(),
            "input_files": [
                str(args.task_manifest),
                str(args.scheduler_progress),
                str(args.state_manifest),
            ],
            "output_files": [str(args.qa_json), str(args.incidents_csv)],
            "total_items": 5,
            "processed_items": 0,
            "success_count": 0,
            "failure_count": 0,
            "skipped_count": 0,
            "last_processed_id": "",
            "last_origin_index": None,
            "last_station_id": "",
            "elapsed_sec": 0.0,
            "rate_per_min": None,
            "estimated_remaining_sec": None,
            "checkpoint_files": [],
            "errors_tail": [],
            "message": "Checking scheduler application state.",
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )
    task_rows = read_csv(args.task_manifest)
    state_rows = read_csv(args.state_manifest)
    issues: List[str] = []
    try:
        scheduler = json.loads(args.scheduler_progress.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        scheduler = {}
        issues.append("scheduler_progress_missing_or_invalid")
    status = str(scheduler.get("status") or "missing")
    updated_text = str(scheduler.get("updated_at_utc") or "")
    heartbeat_age = (
        (checked_at - parse_utc(updated_text)).total_seconds()
        if updated_text
        else float("inf")
    )
    process_count = scheduler_process_count(args.task_manifest)
    free_bytes = shutil.disk_usage(REPO_ROOT).free
    task_keys = {row.get("task_key", "") for row in task_rows}
    state_keys = {row.get("task_key", "") for row in state_rows}
    if not task_rows:
        issues.append("task_manifest_empty")
    if status == "completed":
        if int(scheduler.get("success_count") or 0) != len(task_rows):
            issues.append("completed_success_count_mismatch")
    else:
        if heartbeat_age > args.heartbeat_max_age_sec:
            issues.append("scheduler_heartbeat_stale")
        if process_count not in (-1, 1):
            issues.append("scheduler_process_identity_count_{}".format(process_count))
    if int(scheduler.get("total_items") or -1) != len(task_rows):
        issues.append("scheduler_total_items_mismatch")
    if len(state_rows) != len(task_rows) or state_keys != task_keys:
        issues.append("scheduler_state_manifest_scope_mismatch")
    if free_bytes < args.minimum_free_bytes:
        issues.append("disk_free_below_threshold")
    restart_eligible = any(
        issue == "scheduler_heartbeat_stale"
        or issue.startswith("scheduler_process_identity_count_")
        for issue in issues
    )
    restart_attempted = False
    restart_succeeded = False
    if args.restart_service and restart_eligible and status != "completed":
        restart_attempted = True
        restarted = subprocess.run(
            ["systemctl", "restart", args.restart_service],
            text=True,
            capture_output=True,
            check=False,
        )
        restart_succeeded = restarted.returncode == 0
    incident_rows = read_csv(args.incidents_csv)
    if issues:
        incident_rows.append(
            {
                "checked_at_utc": checked_at.isoformat().replace("+00:00", "Z"),
                "scheduler_status": status,
                "heartbeat_age_sec": round(heartbeat_age, 3),
                "scheduler_process_count": process_count,
                "state_row_count": len(state_rows),
                "disk_free_bytes": free_bytes,
                "issues": ";".join(issues),
            }
        )
        write_csv(args.incidents_csv, INCIDENT_FIELDS, incident_rows)
    qa = {
        "schema_version": "1.0",
        "task_id": "multi_region_route_watchdog_{}".format(
            timestamp_utc().replace(":", "-")
        ),
        "stage": "route_scheduler_watchdog",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed" if not issues else "failed",
        "created_at_utc": timestamp_utc(),
        "input_files": [
            str(args.task_manifest),
            str(args.scheduler_progress),
            str(args.state_manifest),
        ],
        "output_files": [str(args.incidents_csv)] if issues else [],
        "input_row_count": len(task_rows),
        "output_row_count": len(state_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": len(issues),
        "scheduler_status": status,
        "scheduler_heartbeat_age_sec": heartbeat_age,
        "scheduler_process_count": process_count,
        "state_row_count": len(state_rows),
        "disk_free_bytes": free_bytes,
        "issues": issues,
        "restart_service": args.restart_service,
        "restart_attempted": restart_attempted,
        "restart_succeeded": restart_succeeded,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "A live service is accepted only with a current application heartbeat and exact scheduler command identity.",
            "A completed scheduler is accepted only when its success count equals the immutable task manifest.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    elapsed = time.monotonic() - started
    atomic_write_json(
        args.progress_json,
        {
            "schema_version": "1.0",
            "task_id": qa["task_id"],
            "stage": "route_scheduler_watchdog",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "MULTI",
            "status": "completed" if not issues else "failed",
            "started_at_utc": qa["created_at_utc"],
            "updated_at_utc": timestamp_utc(),
            "input_files": qa["input_files"],
            "output_files": [str(args.qa_json), *qa["output_files"]],
            "total_items": 5,
            "processed_items": 5,
            "success_count": 5 - len(issues),
            "failure_count": len(issues),
            "skipped_count": 0,
            "last_processed_id": "disk_free",
            "last_origin_index": None,
            "last_station_id": "",
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": None,
            "estimated_remaining_sec": 0,
            "checkpoint_files": [str(args.qa_json)],
            "errors_tail": [{"issue": issue} for issue in issues[-10:]],
            "message": "Scheduler watchdog check finished.",
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )
    return 0 if not issues else 1


if __name__ == "__main__":
    raise SystemExit(main())
