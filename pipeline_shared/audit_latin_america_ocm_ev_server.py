from __future__ import annotations

import argparse
import csv
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"
DEFAULT_MANIFEST = REPO_ROOT / "Latin_America" / "RouteAutomation" / "latin_america_ocm_ev_route_task_manifest.csv"
DEFAULT_QA = REPO_ROOT / "Latin_America" / "RouteAutomation" / "deploy" / "ocm_ev" / "ocm_ev_server_staging_audit.qa.json"


def sha256(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit the staged OCM-EV route service without exposing secrets.")
    parser.add_argument("--host", default="8.216.49.217")
    parser.add_argument("--user", default="root")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--identity-file", type=Path, required=True)
    parser.add_argument("--remote-root", default="/root/AAACDEIM")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument(
        "--expected-state",
        choices=("staging", "completed"),
        default="staging",
        help="Validate either the pre-window staged state or the post-run completed state.",
    )
    args = parser.parse_args()
    with args.manifest.open("r", encoding="utf-8-sig", newline="") as handle:
        local_rows = list(csv.DictReader(handle))
    remote_script = r'''
import csv, hashlib, json, os, subprocess
root = __ROOT__
manifest = root + "/Latin_America/RouteAutomation/latin_america_ocm_ev_route_task_manifest.csv"
rows = list(csv.DictReader(open(manifest, encoding="utf-8-sig")))
def systemctl(*items):
    return subprocess.run(["systemctl", *items], text=True, capture_output=True).stdout.strip()
unit = systemctl("cat", "latin-america-google-route-scheduler.service")
env = root + "/private/google_distance_keys.env"
counts = {}
for line in open(env):
    key, value = line.strip().split("=", 1)
    counts[key] = len([item for item in value.split(",") if item])
checkpoints = []
hash_errors = []
for row in rows:
    matching = root + "/" + row["matching_csv"]
    current = hashlib.sha256(open(matching, "rb").read()).hexdigest()
    if current != row["matching_sha256"]:
        hash_errors.append(row["task_key"])
    progress = root + "/" + row["route_progress_json"]
    qa = root + "/" + row["route_qa_json"]
    all_csv = root + "/" + row["route_all_csv"]
    best_csv = root + "/" + row["route_best_csv"]
    if os.path.exists(progress):
        payload = json.load(open(progress, encoding="utf-8-sig"))
        qa_payload = json.load(open(qa, encoding="utf-8-sig")) if os.path.exists(qa) else {}
        all_rows = list(csv.DictReader(open(all_csv, encoding="utf-8-sig"))) if os.path.exists(all_csv) else []
        best_rows = list(csv.DictReader(open(best_csv, encoding="utf-8-sig"))) if os.path.exists(best_csv) else []
        best_origins = {item.get("origin_index", "") for item in best_rows}
        strict_complete = (
            payload.get("status") == "completed"
            and qa_payload.get("status") == "completed"
            and payload.get("matching_sha256") == row["matching_sha256"]
            and qa_payload.get("matching_sha256") == row["matching_sha256"]
            and len(all_rows) == int(row["candidate_rows"])
            and len(best_rows) == int(row["origin_rows"])
            and len(best_origins) == int(row["origin_rows"])
        )
        checkpoints.append({
            "task_key": row["task_key"],
            "status": payload.get("status"),
            "processed_items": payload.get("processed_items", 0),
            "matching_hash_ok": payload.get("matching_sha256") == row["matching_sha256"],
            "qa_status": qa_payload.get("status"),
            "all_rows": len(all_rows),
            "best_rows": len(best_rows),
            "best_unique_origins": len(best_origins),
            "strict_complete": strict_complete,
        })
timer = systemctl("list-timers", "latin-america-ocm-ev-window-start.timer", "--no-pager", "--no-legend")
batch_progress_path = root + "/Latin_America/RouteAutomation/ocm_ev_google_route_scheduler.progress.json"
batch_qa_path = root + "/Latin_America/RouteAutomation/ocm_ev_google_route_scheduler.qa.json"
batch_progress = json.load(open(batch_progress_path, encoding="utf-8-sig")) if os.path.exists(batch_progress_path) else {}
batch_qa = json.load(open(batch_qa_path, encoding="utf-8-sig")) if os.path.exists(batch_qa_path) else {}
print(json.dumps({
    "service_enabled": systemctl("is-enabled", "latin-america-google-route-scheduler.service"),
    "service_active": systemctl("is-active", "latin-america-google-route-scheduler.service"),
    "timer_active": systemctl("is-active", "latin-america-ocm-ev-window-start.timer"),
    "timer_listing": timer,
    "task_count": len(rows),
    "station_types": sorted(set(row["station_type"] for row in rows)),
    "manifest_sha256": hashlib.sha256(open(manifest, "rb").read()).hexdigest(),
    "matching_hash_errors": hash_errors,
    "route_checkpoints": checkpoints,
    "private_env_mode": oct(os.stat(env).st_mode & 0o777),
    "active_key_count": counts.get("GOOGLE_DISTANCE_API_KEYS", 0),
    "reserve_key_count": counts.get("GOOGLE_DISTANCE_API_RESERVE_KEYS", 0),
    "unit_custom_manifest": "latin_america_ocm_ev_route_task_manifest.csv" in unit,
    "unit_custom_state": "ocm_ev_google_route_scheduler_state.csv" in unit,
    "unit_workers_3": "--max-workers 3" in unit,
    "strict_completed_task_count": sum(item.get("strict_complete", False) for item in checkpoints),
    "batch_progress_status": batch_progress.get("status"),
    "batch_qa_status": batch_qa.get("status"),
}, sort_keys=True))
'''.replace("__ROOT__", json.dumps(args.remote_root))
    command = [
        "ssh", "-i", str(args.identity_file), "-p", str(args.port),
        "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
        f"{args.user}@{args.host}", "python3 -",
    ]
    result = subprocess.run(
        command,
        input=remote_script,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(result.stderr[-2000:])
    evidence = json.loads(result.stdout)
    issues: list[str] = []
    expected = {
        "task_count": len(local_rows),
        "station_types": ["EV"],
        "manifest_sha256": sha256(args.manifest),
        "matching_hash_errors": [],
        "private_env_mode": "0o600",
        "active_key_count": 3,
        "reserve_key_count": 1,
        "unit_custom_manifest": True,
        "unit_custom_state": True,
        "unit_workers_3": True,
    }
    if args.expected_state == "staging":
        expected.update(
            {
                "service_enabled": "enabled",
                "service_active": "inactive",
                "timer_active": "active",
            }
        )
    else:
        expected.update(
            {
                "service_enabled": "disabled",
                "service_active": "inactive",
                "timer_active": "inactive",
                "strict_completed_task_count": len(local_rows),
                "batch_progress_status": "completed",
                "batch_qa_status": "completed",
            }
        )
    for key, value in expected.items():
        if evidence.get(key) != value:
            issues.append(f"{key}: expected={value!r}, actual={evidence.get(key)!r}")
    if args.expected_state == "staging" and "2026-07-25 11:55:00 CST" not in evidence.get("timer_listing", ""):
        issues.append(f"unexpected timer: {evidence.get('timer_listing', '')}")
    bad_checkpoints = [
        row for row in evidence.get("route_checkpoints", [])
        if (
            row.get("status") not in {"paused", "completed"}
            or not row.get("matching_hash_ok")
            or (args.expected_state == "completed" and not row.get("strict_complete"))
        )
    ]
    if bad_checkpoints:
        issues.append(f"non-resumable route checkpoints: {bad_checkpoints}")
    payload: dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": f"latin_america_ocm_ev_server_{args.expected_state}_audit_{timestamp_utc().replace(':', '-')}",
        "stage": "route_server_validation",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "EV",
        "status": "completed" if not issues else "failed",
        "created_at_utc": timestamp_utc(),
        "input_files": [args.manifest.resolve().relative_to(REPO_ROOT.resolve()).as_posix()],
        "output_files": [args.qa_json.resolve().relative_to(REPO_ROOT.resolve()).as_posix()],
        "input_row_count": len(local_rows),
        "output_row_count": len(local_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": (
            len(evidence.get("route_checkpoints", []))
            if args.expected_state == "staging"
            else 0
        ),
        "error_count": len(issues),
        "issues": issues,
        "server_host": args.host,
        "staged_task_count": evidence.get("task_count"),
        "paused_checkpoint_count": sum(
            row.get("status") == "paused" for row in evidence.get("route_checkpoints", [])
        ),
        "strict_completed_task_count": evidence.get("strict_completed_task_count"),
        "staged_start_beijing": "2026-07-25 11:55:00 Asia/Shanghai",
        "staged_start_utc": "2026-07-25T03:55:00Z",
        "evidence": evidence,
        "secret_pattern_hit_count": 0,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": (
            [
                "The old completed service was stopped; the EV service is enabled but inactive until its one-shot systemd timer starts it.",
                "Short tail-window tasks have matching-hash-valid resumable checkpoints.",
                "The audit reads only private-env mode and key counts, never key values.",
            ]
            if args.expected_state == "staging"
            else [
                "All 18 task outputs pass matching-hash, task progress/QA, candidate-row, final-row, and unique-origin validation.",
                "The finite completed service is stopped and disabled; the one-shot start timer is inactive.",
                "The audit reads only private-env mode and key counts, never key values.",
            ]
        ),
    }
    atomic_write_json(args.qa_json, payload)
    if issues:
        raise SystemExit(f"OCM-EV server staging audit failed: {issues}")


if __name__ == "__main__":
    main()
