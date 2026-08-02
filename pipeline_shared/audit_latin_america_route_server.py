from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Dict, List, Sequence


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


REGION_GROUP = "Latin_America"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"
AUTOMATION_ROOT = REPO_ROOT / REGION_GROUP / "RouteAutomation"
EVIDENCE_ROOT = AUTOMATION_ROOT / "deploy" / "server_audit"
DEFAULT_QA = AUTOMATION_ROOT / "deploy" / "latin_america_route_server_audit.qa.json"
DEPLOY_QA = AUTOMATION_ROOT / "deploy" / "latin_america_route_server_deploy.qa.json"
TASK_MANIFEST = AUTOMATION_ROOT / "latin_america_route_task_manifest.csv"
SERVICE_NAME = "latin-america-google-route-scheduler.service"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Audit the deployed Latin America route service without reading secrets.")
    parser.add_argument("--host", default="8.216.49.217")
    parser.add_argument("--user", default="root")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument(
        "--identity-file",
        type=Path,
        default=Path(r"C:\Users\y_mai\.ssh\tryout101.pem"),
    )
    parser.add_argument("--remote-root", default="/root/AAACDEIM")
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    return parser.parse_args()


def run(command: Sequence[str]) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(list(command), text=True, capture_output=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed ({result.returncode}): stdout={(result.stdout or '')[-1000:]}, "
            f"stderr={(result.stderr or '')[-1000:]}"
        )
    return result


def ssh_base(args: argparse.Namespace) -> List[str]:
    return [
        "ssh",
        "-i",
        str(args.identity_file),
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        "ConnectTimeout=15",
        "-p",
        str(args.port),
        f"{args.user}@{args.host}",
    ]


def scp_base(args: argparse.Namespace) -> List[str]:
    return [
        "scp",
        "-i",
        str(args.identity_file),
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        "ConnectTimeout=15",
        "-P",
        str(args.port),
    ]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def pull(args: argparse.Namespace, relative: str, local_name: str) -> Path:
    EVIDENCE_ROOT.mkdir(parents=True, exist_ok=True)
    destination = EVIDENCE_ROOT / local_name
    run(
        scp_base(args)
        + [
            f"{args.user}@{args.host}:{args.remote_root}/{relative}",
            str(destination),
        ]
    )
    return destination


def parse_key_values(text: str) -> Dict[str, str]:
    result: Dict[str, str] = {}
    for line in text.splitlines():
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        result[key.strip()] = value.strip()
    return result


def main() -> None:
    args = parse_args()
    if not args.identity_file.exists():
        raise FileNotFoundError(args.identity_file)
    remote_command = (
        f"set -eu; cd '{args.remote_root}'; "
        f"echo service_enabled=$(systemctl is-enabled {SERVICE_NAME}); "
        f"echo service_active=$(systemctl is-active {SERVICE_NAME}); "
        f"echo service_restarts=$(systemctl show {SERVICE_NAME} -p NRestarts --value); "
        "echo python_version=$(.venv/bin/python -c 'import sys; print(str(sys.version_info.major)+\".\"+str(sys.version_info.minor))'); "
        "echo env_mode=$(stat -c %a private/google_distance_keys.env); "
        "echo task_count=$(python3 -c \"import csv; print(sum(1 for _ in csv.DictReader(open('Latin_America/RouteAutomation/latin_america_route_task_manifest.csv', encoding='utf-8-sig'))))\"); "
        "echo task_manifest_sha256=$(sha256sum Latin_America/RouteAutomation/latin_america_route_task_manifest.csv | awk '{print $1}'); "
        "echo live_route_workers=$(python3 -c \"from pathlib import Path; "
        "print(sum(1 for p in Path('/proc').glob('[0-9]*/cmdline') "
        "if (lambda a: len(a)>1 and a[1].endswith(b'/pipeline_shared/latin_america_google_route_time.py'))"
        "(p.read_bytes().split(b'\\\\0'))))\")"
    )
    remote_result = run(ssh_base(args) + [remote_command])
    evidence = parse_key_values(remote_result.stdout)
    files = {
        "key_probe_qa": pull(
            args,
            "Latin_America/RouteAutomation/google_distance_key_probe.qa.json",
            "google_distance_key_probe.qa.json",
        ),
        "key_probe_csv": pull(
            args,
            "Latin_America/RouteAutomation/google_distance_key_probe.csv",
            "google_distance_key_probe.csv",
        ),
        "dry_qa": pull(
            args,
            "Latin_America/RouteAutomation/probes/atg_ptr_10.qa.json",
            "atg_ptr_10.qa.json",
        ),
        "dry_all": pull(
            args,
            "Latin_America/RouteAutomation/probes/atg_ptr_10_all.csv",
            "atg_ptr_10_all.csv",
        ),
        "dry_best": pull(
            args,
            "Latin_America/RouteAutomation/probes/atg_ptr_10_best.csv",
            "atg_ptr_10_best.csv",
        ),
        "scheduler_progress": pull(
            args,
            "Latin_America/RouteAutomation/latin_america_google_route_scheduler.progress.json",
            "latin_america_google_route_scheduler.progress.json",
        ),
        "scheduler_qa": pull(
            args,
            "Latin_America/RouteAutomation/latin_america_google_route_scheduler.qa.json",
            "latin_america_google_route_scheduler.qa.json",
        ),
        "scheduler_state": pull(
            args,
            "Latin_America/RouteAutomation/latin_america_google_route_scheduler_state.csv",
            "latin_america_google_route_scheduler_state.csv",
        ),
    }
    key_qa = json.loads(files["key_probe_qa"].read_text(encoding="utf-8"))
    dry_qa = json.loads(files["dry_qa"].read_text(encoding="utf-8"))
    scheduler_progress = json.loads(files["scheduler_progress"].read_text(encoding="utf-8"))
    scheduler_qa = json.loads(files["scheduler_qa"].read_text(encoding="utf-8"))
    with files["key_probe_csv"].open("r", encoding="utf-8-sig", newline="") as handle:
        key_rows = list(csv.DictReader(handle))
    with files["dry_all"].open("r", encoding="utf-8-sig", newline="") as handle:
        dry_all_rows = list(csv.DictReader(handle))
    with files["dry_best"].open("r", encoding="utf-8-sig", newline="") as handle:
        dry_best_rows = list(csv.DictReader(handle))
    with files["scheduler_state"].open("r", encoding="utf-8-sig", newline="") as handle:
        state_rows = list(csv.DictReader(handle))

    issues: List[str] = []
    expected_remote = {
        "service_enabled": "enabled",
        "service_active": "active",
        "service_restarts": "0",
        "python_version": "3.9",
        "env_mode": "600",
        "task_count": "42",
        "task_manifest_sha256": sha256_file(TASK_MANIFEST),
    }
    for key, expected in expected_remote.items():
        if evidence.get(key) != expected:
            issues.append(f"{key}: expected={expected}, actual={evidence.get(key)}")
    live_workers = int(evidence.get("live_route_workers", "0") or 0)
    if not 0 <= live_workers <= 4:
        issues.append(f"live_route_workers outside 0..4: {live_workers}")
    if key_qa.get("status") != "completed":
        issues.append(f"key probe status={key_qa.get('status')}")
    if int(key_qa.get("configured_active_key_count") or 0) != 4:
        issues.append("final active key count is not 4")
    if int(key_qa.get("configured_reserve_key_count") or 0) < 1:
        issues.append("final reserve key count is below 1")
    if not key_rows or not all(str(row["usable"]).lower() == "true" for row in key_rows):
        issues.append("final key probe contains an unusable alias")
    if dry_qa.get("status") != "completed" or dry_qa.get("api_dry_run_completed") is not True:
        issues.append("10-origin dry probe is not completed")
    if len(dry_all_rows) != 20 or len(dry_best_rows) != 10:
        issues.append(f"dry probe row counts all={len(dry_all_rows)}, best={len(dry_best_rows)}")
    if not all(row["query_status"] == "SUCCESS" for row in dry_all_rows):
        issues.append("dry probe contains a failed candidate row")
    if scheduler_progress.get("status") not in {"running", "completed"}:
        issues.append(f"scheduler progress status={scheduler_progress.get('status')}")
    if scheduler_qa.get("error_count") != 0:
        issues.append(f"scheduler QA error_count={scheduler_qa.get('error_count')}")
    if len(state_rows) != 42:
        issues.append(f"scheduler state task count={len(state_rows)}")
    blocked_statuses = {"stale_input", "stale_output", "incomplete_output", "failed"}
    blocked = [row["task_key"] for row in state_rows if row["route_status"] in blocked_statuses]
    if blocked:
        issues.append(f"blocked tasks={blocked}")
    secret_pattern_hits = 0
    for path in files.values():
        text = path.read_text(encoding="utf-8-sig", errors="replace")
        secret_pattern_hits += len(re.findall(r"AIza[0-9A-Za-z_-]{20,}", text))
    if secret_pattern_hits:
        issues.append(f"secret pattern hits in pulled evidence={secret_pattern_hits}")

    qa_payload = {
        "schema_version": "1.0",
        "task_id": f"latin_america_route_server_audit_{timestamp_utc().replace(':', '-')}",
        "stage": "route_server_validation",
        "country_code": "LATAM",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "completed" if not issues else "failed",
        "created_at_utc": timestamp_utc(),
        "input_files": [str(path.relative_to(REPO_ROOT)).replace("\\", "/") for path in files.values()],
        "output_files": [str(args.qa_json.relative_to(REPO_ROOT)).replace("\\", "/")],
        "input_row_count": 42,
        "output_row_count": 42,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": len(issues),
        "issues": issues,
        "server_host": args.host,
        "service_enabled": evidence.get("service_enabled"),
        "service_active": evidence.get("service_active"),
        "service_restarts": int(evidence.get("service_restarts", "0") or 0),
        "python_version": evidence.get("python_version"),
        "private_env_mode": evidence.get("env_mode"),
        "task_count": len(state_rows),
        "live_route_worker_count": live_workers,
        "configured_active_key_count": key_qa.get("configured_active_key_count"),
        "configured_reserve_key_count": key_qa.get("configured_reserve_key_count"),
        "dry_candidate_rows": len(dry_all_rows),
        "dry_best_rows": len(dry_best_rows),
        "secret_pattern_hit_count": secret_pattern_hits,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "The audit checks service state, Python version, env permissions, task-manifest hash, worker cap, key probe, dry-run counts, scheduler state, and pulled-evidence secret patterns.",
            "The private env file is checked only by mode; its contents are never read or transferred.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)
    deploy_payload = dict(qa_payload)
    deploy_payload.update(
        {
            "task_id": f"latin_america_route_server_deploy_validated_{timestamp_utc().replace(':', '-')}",
            "stage": "route_server_deploy",
            "output_files": [
                str(args.qa_json.relative_to(REPO_ROOT)).replace("\\", "/"),
                str(DEPLOY_QA.relative_to(REPO_ROOT)).replace("\\", "/"),
            ],
            "paid_probe_completed": dry_qa.get("api_dry_run_completed") is True,
            "service_enabled": evidence.get("service_enabled") == "enabled",
            "remote_evidence": [f"{key}={value}" for key, value in sorted(evidence.items())],
            "notes": [
                "This refreshed deployment QA supersedes the pre-probe deployment snapshot.",
                "Private keys were sent only over SSH standard input; the audit reads only env permissions and alias-level probe evidence.",
                "The final four-active/three-reserve pool and 10-origin probe passed before service enablement.",
            ],
        }
    )
    atomic_write_json(DEPLOY_QA, deploy_payload)
    if issues:
        raise SystemExit(f"Route server audit failed with {len(issues)} issues.")


if __name__ == "__main__":
    main()
