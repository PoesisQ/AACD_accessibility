from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Capture and resolve the GRIDSERVE successor systemd readiness incident.")
    parser.add_argument("--host", default="8.216.49.217")
    parser.add_argument("--user", default="root")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--identity-file", type=Path, required=True)
    parser.add_argument("--service-name", required=True)
    parser.add_argument("--journal-since", default="2026-08-01 00:00:00")
    parser.add_argument("--task-manifest", type=Path, required=True)
    parser.add_argument("--drop-in", type=Path, required=True)
    parser.add_argument("--progress-json", type=Path, required=True)
    parser.add_argument("--qa-json", type=Path, required=True)
    parser.add_argument("--exec-plan-path", required=True)
    return parser.parse_args()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def summarize_messages(records: list[dict[str, Any]]) -> dict[str, Any]:
    messages = [str(record.get("MESSAGE") or "") for record in records]
    restart_values = []
    for message in messages:
        match = re.search(r"restart counter is at (\d+)", message)
        if match:
            restart_values.append(int(match.group(1)))
    timestamps = [str(record.get("__REALTIME_TIMESTAMP") or "") for record in records if record.get("__REALTIME_TIMESTAMP")]
    return {
        "journal_record_count": len(records),
        "start_post_timeout_count": sum("start-post operation timed out" in message for message in messages),
        "readiness_syntax_error_count": sum("SyntaxError: invalid syntax" in message for message in messages),
        "scheduled_restart_message_count": len(restart_values),
        "historical_restart_counter_max": max(restart_values, default=0),
        "first_journal_timestamp_usec": min(timestamps, default=""),
        "last_journal_timestamp_usec": max(timestamps, default=""),
    }


def ssh(args: argparse.Namespace, remote_command: str) -> str:
    result = subprocess.run(
        [
            "ssh", "-i", str(args.identity_file), "-o", "BatchMode=yes",
            "-o", "ConnectTimeout=20", "-p", str(args.port),
            f"{args.user}@{args.host}", remote_command,
        ],
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"SSH incident audit failed: {(result.stderr or '')[-1000:]}")
    return result.stdout or ""


def main() -> None:
    args = parse_args()
    started = time.monotonic()
    started_at = timestamp_utc()
    base_progress = {
        "schema_version": "1.0", "task_id": f"gridserve_control_incident_{started_at.replace(':', '-')}",
        "stage": "route_control_incident_audit", "country_code": "GBR",
        "region_group": "Non_EU_European_countries", "station_type": "EV",
        "status": "running", "started_at_utc": started_at, "updated_at_utc": started_at,
        "input_files": [str(args.task_manifest), str(args.drop_in)],
        "output_files": [str(args.qa_json)], "total_items": 4, "processed_items": 0,
        "success_count": 0, "failure_count": 0, "skipped_count": 0,
        "errors_tail": [], "message": "Auditing the successor control-plane restart incident.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(args.progress_json, base_progress)
    journal = ssh(
        args,
        "journalctl -u {} --since {} --no-pager -o json".format(
            args.service_name, json.dumps(args.journal_since)
        ),
    )
    records = []
    for line in journal.splitlines():
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    summary = summarize_messages(records)
    properties_text = ssh(
        args,
        f"systemctl show {args.service_name} -p ActiveState -p SubState -p Result -p NRestarts -p ExecMainStatus --no-pager",
    )
    properties = dict(line.split("=", 1) for line in properties_text.splitlines() if "=" in line)
    tasks = read_rows(args.task_manifest)
    if len(tasks) != 1:
        raise RuntimeError("GRIDSERVE incident audit requires the exact one-task manifest.")
    task = tasks[0]
    route_qa_path = REPO_ROOT / task["route_qa_json"]
    route_progress_path = REPO_ROOT / task["route_progress_json"]
    route_qa = json.loads(route_qa_path.read_text(encoding="utf-8"))
    route_progress = json.loads(route_progress_path.read_text(encoding="utf-8"))
    errors = []
    if summary["start_post_timeout_count"] <= 0 or summary["readiness_syntax_error_count"] <= 0:
        errors.append("journal_does_not_prove_readiness_quote_failure")
    if summary["historical_restart_counter_max"] <= 0:
        errors.append("journal_does_not_prove_restart_loop")
    if properties.get("ActiveState") != "inactive" or properties.get("NRestarts") != "0":
        errors.append("service_not_stably_stopped_and_reset")
    if route_qa.get("status") != "completed" or int(route_qa.get("error_count") or 0) != 0:
        errors.append("route_qa_not_clean_completed")
    if int(route_qa.get("candidate_rows") or 0) != 2000 or int(route_qa.get("candidate_success_rows") or 0) != 2000:
        errors.append("route_candidate_accounting_mismatch")
    if route_progress.get("status") != "completed" or int(route_progress.get("processed_items") or 0) != 2000:
        errors.append("route_progress_not_terminal")
    if "wait_for_scheduler_readiness.py" not in args.drop_in.read_text(encoding="utf-8"):
        errors.append("local_drop_in_not_repaired_with_helper")
    qa = {
        "schema_version": "1.0", "task_id": base_progress["task_id"],
        "stage": "route_control_incident_audit", "country_code": "GBR",
        "region_group": "Non_EU_European_countries", "station_type": "EV",
        "status": "completed" if not errors else "failed", "created_at_utc": timestamp_utc(),
        "input_files": [str(args.task_manifest), str(args.drop_in), task["route_progress_json"], task["route_qa_json"]],
        "output_files": [], "input_row_count": 1, "output_row_count": 1,
        "required_columns_present": True, "missing_required_columns": [],
        "invalid_coordinate_count": 0, "duplicate_count": 0,
        "warning_count": 1 if not errors else 0, "error_count": len(errors),
        "incident_type": "systemd_execstartpost_readiness_quote_failure",
        "resolved": not errors, "paid_route_result_affected": False,
        **summary, "terminal_service_properties": properties,
        "route_progress_sha256": sha256_file(route_progress_path),
        "route_qa_sha256": sha256_file(route_qa_path),
        "candidate_rows": int(route_qa.get("candidate_rows") or 0),
        "candidate_success_rows": int(route_qa.get("candidate_success_rows") or 0),
        "cache_hit_count": int(route_qa.get("cache_hit_count") or 0),
        "cache_miss_count": int(route_qa.get("cache_miss_count") or 0),
        "runtime_disabled_key_count": int(route_qa.get("runtime_disabled_key_count") or 0),
        "errors": errors, "exec_plan_path": args.exec_plan_path,
        "notes": [
            "The route task completed once with immutable terminal task files; subsequent scheduler starts reconstructed the completed state and did not rerun the paid task.",
            "The service, gate timer, and watchdog timer were stopped; reset-failed cleared the live restart counter after the historical maximum was captured from journald.",
            "The inline shell/Python readiness expression was replaced by a tested argv-based helper.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(args.progress_json, {
        **base_progress, "status": qa["status"], "updated_at_utc": timestamp_utc(),
        "processed_items": 4, "success_count": 4 if not errors else 3,
        "failure_count": 0 if not errors else 1, "elapsed_sec": round(time.monotonic() - started, 3),
        "errors_tail": [{"issue": item} for item in errors],
        "message": "Successor control incident audited and resolved." if not errors else "Successor control incident audit failed.",
    })
    if errors:
        raise RuntimeError(";".join(errors))
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
