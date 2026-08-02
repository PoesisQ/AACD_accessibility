from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path, PurePosixPath
from typing import Dict, Iterable, List, Sequence


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


AUTOMATION_REL = Path("pipeline_shared/route_automation/multi_region_20260730")
TASK_MANIFEST = REPO_ROOT / AUTOMATION_REL / "multi_region_route_task_manifest.csv"
RETURN_ROOT = REPO_ROOT / AUTOMATION_REL / "server_return"
PROGRESS_JSON = RETURN_ROOT / "multi_region_route_return.progress.json"
QA_JSON = RETURN_ROOT / "multi_region_route_return.qa.json"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
REMOTE_AUTOMATION_REL = "pipeline_shared/route_automation/multi_region_20260730"
ROUTE_COLUMNS = ("route_all_csv", "route_best_csv", "route_progress_json", "route_qa_json")
DEFAULT_REMOTE_TASK_MANIFEST = "multi_region_route_task_manifest.csv"
DEFAULT_REMOTE_SCHEDULER_PROGRESS = "multi_region_google_route_scheduler.progress.json"
DEFAULT_REMOTE_SCHEDULER_QA = "multi_region_google_route_scheduler.qa.json"
DEFAULT_REMOTE_STATE = "multi_region_google_route_scheduler_state.csv"
DEFAULT_REMOTE_WATCHDOG_PROGRESS = "multi_region_route_watchdog.progress.json"
DEFAULT_REMOTE_WATCHDOG_QA = "multi_region_route_watchdog.qa.json"
DEFAULT_REMOTE_WATCHDOG_INCIDENTS = "multi_region_route_watchdog_incidents.csv"
DEFAULT_REMOTE_SCHEDULER_SERVICE = (
    "aaacdeim-multi-region-google-route-scheduler.service"
)
DEFAULT_REMOTE_WATCHDOG_TIMER = (
    "aaacdeim-multi-region-google-route-scheduler-watchdog.timer"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Pull a terminal multi-region route run with exact file-list and SHA-256 validation."
    )
    parser.add_argument("--host", default="8.216.49.217")
    parser.add_argument("--user", default="root")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument(
        "--identity-file",
        type=Path,
        default=Path(r"C:\Users\y_mai\.ssh\tryout101.pem"),
    )
    parser.add_argument("--remote-root", default="/root/AAACDEIM_multi_region_20260730")
    parser.add_argument("--task-manifest", type=Path, default=TASK_MANIFEST)
    parser.add_argument("--return-root", type=Path, default=RETURN_ROOT)
    parser.add_argument("--progress-json", type=Path, default=PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=QA_JSON)
    parser.add_argument("--run-tag", default="multi_region")
    parser.add_argument("--remote-task-manifest-name", default=DEFAULT_REMOTE_TASK_MANIFEST)
    parser.add_argument(
        "--remote-scheduler-progress-name", default=DEFAULT_REMOTE_SCHEDULER_PROGRESS
    )
    parser.add_argument("--remote-scheduler-qa-name", default=DEFAULT_REMOTE_SCHEDULER_QA)
    parser.add_argument("--remote-state-name", default=DEFAULT_REMOTE_STATE)
    parser.add_argument(
        "--remote-watchdog-progress-name", default=DEFAULT_REMOTE_WATCHDOG_PROGRESS
    )
    parser.add_argument("--remote-watchdog-qa-name", default=DEFAULT_REMOTE_WATCHDOG_QA)
    parser.add_argument(
        "--remote-watchdog-incidents-name", default=DEFAULT_REMOTE_WATCHDOG_INCIDENTS
    )
    parser.add_argument(
        "--remote-scheduler-service-name",
        default=DEFAULT_REMOTE_SCHEDULER_SERVICE,
        help="Exact systemd scheduler unit recorded in terminal evidence.",
    )
    parser.add_argument(
        "--remote-watchdog-timer-name",
        default=DEFAULT_REMOTE_WATCHDOG_TIMER,
        help="Exact systemd watchdog timer recorded in terminal evidence.",
    )
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def safe_filename(value: str) -> str:
    path = PurePosixPath(value)
    if path.is_absolute() or len(path.parts) != 1 or path.name in {"", ".", ".."}:
        raise ValueError(f"Remote control filename must be a basename: {value!r}")
    return path.name


def safe_tag(value: str) -> str:
    tag = re.sub(r"[^A-Za-z0-9_.-]+", "_", value.strip()).strip("._")
    if not tag:
        raise ValueError(f"Unsafe empty return tag derived from {value!r}")
    return tag


def safe_systemd_unit(value: str, suffix: str) -> str:
    unit = value.strip()
    if not unit.endswith(suffix) or not re.fullmatch(r"[A-Za-z0-9_.@:-]+", unit):
        raise ValueError(f"Unsafe systemd unit name: {value!r}")
    return unit


def remote_control_files(args: argparse.Namespace) -> tuple[str, ...]:
    return (
        args.remote_scheduler_progress_name,
        args.remote_scheduler_qa_name,
        args.remote_state_name,
        args.remote_watchdog_progress_name,
        args.remote_watchdog_qa_name,
        args.remote_watchdog_incidents_name,
    )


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


def run(
    command: Sequence[str],
    *,
    input_text: str | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        list(command),
        input=input_text,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=False,
    )
    if check and result.returncode != 0:
        raise RuntimeError(
            f"Command failed ({result.returncode}): "
            f"stdout={(result.stdout or '')[-2000:]}; stderr={(result.stderr or '')[-2000:]}"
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
        "ConnectTimeout=20",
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
        "ConnectTimeout=20",
        "-P",
        str(args.port),
    ]


def load_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def build_progress(
    *,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    args: argparse.Namespace,
    total_items: int,
    processed_items: int,
    status: str,
    message: str,
    errors_tail: Iterable[Dict[str, object]] = (),
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_result_transport",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.qa_json)],
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": processed_items if status != "failed" else 0,
        "failure_count": 1 if status == "failed" else 0,
        "skipped_count": 0,
        "last_processed_id": "" if not processed_items else "route_transport",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": None,
        "estimated_remaining_sec": 0 if status == "completed" else None,
        "checkpoint_files": [],
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def remote_builder_script(args: argparse.Namespace) -> str:
    remote_root = json.dumps(args.remote_root)
    expected_task_count = int(args.expected_task_count)
    task_manifest_name = json.dumps(args.remote_task_manifest_name)
    scheduler_progress_name = json.dumps(args.remote_scheduler_progress_name)
    state_name = json.dumps(args.remote_state_name)
    watchdog_incidents_name = json.dumps(args.remote_watchdog_incidents_name)
    scheduler_service_name = json.dumps(args.remote_scheduler_service_name)
    watchdog_timer_name = json.dumps(args.remote_watchdog_timer_name)
    control_files = remote_control_files(args)
    terminal_evidence_name = f"{args.run_tag}_route_server_terminal_evidence.json"
    transport_manifest_name = f"{args.run_tag}_route_return_manifest.csv"
    transport_archive_name = f"{args.run_tag}_route_return_transport.tar.gz"
    return f"""
import csv, datetime, hashlib, json, pathlib, shutil, subprocess, tarfile
root = pathlib.Path({remote_root})
auto = root / {json.dumps(REMOTE_AUTOMATION_REL)}
manifest_path = auto / {task_manifest_name}
progress_path = auto / {scheduler_progress_name}
state_path = auto / {state_name}
progress = json.loads(progress_path.read_text(encoding="utf-8"))
with state_path.open(encoding="utf-8-sig", newline="") as handle:
    state_rows = list(csv.DictReader(handle))
if len(state_rows) != {expected_task_count}:
    raise SystemExit(f"state row count is {{len(state_rows)}}, expected {expected_task_count}")
terminal = progress.get("status") == "completed" and all(row.get("route_status") == "completed" for row in state_rows)
if not terminal:
    counts = {{}}
    for row in state_rows:
        counts[row.get("route_status", "")] = counts.get(row.get("route_status", ""), 0) + 1
    raise SystemExit(f"scheduler is not terminal: status={{progress.get('status')}}, counts={{counts}}")
with manifest_path.open(encoding="utf-8-sig", newline="") as handle:
    tasks = list(csv.DictReader(handle))
if len(tasks) != {expected_task_count}:
    raise SystemExit(f"task manifest row count is {{len(tasks)}}, expected {expected_task_count}")
state_keys = [str(row.get("task_key", "")).strip() for row in state_rows]
task_keys = [str(row.get("task_key", "")).strip() for row in tasks]
if not all(state_keys) or len(set(state_keys)) != len(state_keys):
    raise SystemExit("scheduler state contains blank or duplicate task keys")
if not all(task_keys) or len(set(task_keys)) != len(task_keys):
    raise SystemExit("task manifest contains blank or duplicate task keys")
if set(state_keys) != set(task_keys):
    raise SystemExit("scheduler state task keys differ from the remote task manifest")
paths = set()
for row in tasks:
    for column in {ROUTE_COLUMNS!r}:
        value = str(row.get(column, "")).strip().replace("\\\\", "/")
        if value:
            paths.add(value)
for name in {control_files!r}:
    paths.add({json.dumps(REMOTE_AUTOMATION_REL)} + "/" + name)
return_dir = auto / "server_return_transport"
return_dir.mkdir(parents=True, exist_ok=True)
def unit_properties(unit, properties):
    command = ["systemctl", "show", unit]
    for prop in properties:
        command.extend(["-p", prop])
    result = subprocess.run(command, text=True, capture_output=True, check=False)
    values = {{}}
    for line in result.stdout.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    values["systemctl_returncode"] = result.returncode
    return values
incident_path = auto / {watchdog_incidents_name}
if incident_path.exists():
    with incident_path.open(encoding="utf-8-sig", newline="") as handle:
        incident_rows = list(csv.DictReader(handle))
else:
    incident_rows = []
    with incident_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=[
                "checked_at_utc",
                "scheduler_status",
                "heartbeat_age_sec",
                "scheduler_process_count",
                "state_row_count",
                "disk_free_bytes",
                "issues",
            ],
        )
        writer.writeheader()
scheduler_process_count = 0
expected_manifest = str(manifest_path.resolve())
for cmdline in pathlib.Path("/proc").glob("[0-9]*/cmdline"):
    try:
        command = cmdline.read_bytes().replace(b"\\0", b" ").decode("utf-8", errors="replace")
    except OSError:
        continue
    if "latin_america_google_route_scheduler.py" in command and expected_manifest in command:
        scheduler_process_count += 1
terminal_evidence = return_dir / {json.dumps(terminal_evidence_name)}
terminal_payload = {{
    "created_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z"),
    "remote_root": str(root),
    "terminal": terminal,
    "scheduler_status": progress.get("status"),
    "scheduler_total_items": progress.get("total_items"),
    "scheduler_success_count": progress.get("success_count"),
    "scheduler_failure_count": progress.get("failure_count"),
    "scope_kind": progress.get("scope_kind"),
    "source_scheduler_task_count": progress.get("source_scheduler_task_count"),
    "source_task_manifest_sha256": progress.get("source_task_manifest_sha256"),
    "source_scheduler_state_sha256": progress.get("source_scheduler_state_sha256"),
    "scheduler_process_count": scheduler_process_count,
    "configured_active_key_count": progress.get("configured_active_key_count"),
    "configured_reserve_key_count": progress.get("configured_reserve_key_count"),
    "watchdog_incident_count": len(incident_rows),
    "watchdog_incidents": incident_rows,
    "scheduler_service_name": {scheduler_service_name},
    "watchdog_timer_name": {watchdog_timer_name},
    "scheduler_service": unit_properties(
        {scheduler_service_name},
        ["ActiveState", "SubState", "NRestarts", "ExecMainStatus", "Result", "ActiveEnterTimestamp", "InactiveEnterTimestamp"],
    ),
    "watchdog_timer": unit_properties(
        {watchdog_timer_name},
        ["ActiveState", "SubState", "LastTriggerUSec", "NextElapseUSecRealtime"],
    ),
    "disk_usage": dict(zip(["total_bytes", "used_bytes", "free_bytes"], shutil.disk_usage(root))),
}}
terminal_evidence.write_text(json.dumps(terminal_payload, ensure_ascii=False, indent=2) + "\\n", encoding="utf-8")
paths.add(
    {json.dumps(REMOTE_AUTOMATION_REL)}
    + {json.dumps("/server_return_transport/" + terminal_evidence_name)}
)
file_manifest = return_dir / {json.dumps(transport_manifest_name)}
archive = return_dir / {json.dumps(transport_archive_name)}
rows = []
def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()
for relative in sorted(paths):
    pure = pathlib.PurePosixPath(relative)
    if pure.is_absolute() or ".." in pure.parts:
        raise SystemExit(f"unsafe path in manifest: {{relative}}")
    path = root / pathlib.Path(*pure.parts)
    if not path.is_file() or path.stat().st_size <= 0:
        raise SystemExit(f"missing or empty return file: {{relative}}")
    rows.append({{"relative_path": relative, "size_bytes": path.stat().st_size, "sha256": digest(path)}})
with file_manifest.open("w", encoding="utf-8-sig", newline="") as handle:
    writer = csv.DictWriter(handle, fieldnames=["relative_path", "size_bytes", "sha256"])
    writer.writeheader()
    writer.writerows(rows)
with tarfile.open(archive, "w:gz") as tf:
    for row in rows:
        tf.add(root / pathlib.Path(*pathlib.PurePosixPath(row["relative_path"]).parts), arcname=row["relative_path"], recursive=False)
    tf.add(file_manifest, arcname={json.dumps(REMOTE_AUTOMATION_REL + "/server_return_transport/" + transport_manifest_name)}, recursive=False)
print(json.dumps({{
    "terminal": terminal,
    "scheduler_status": progress.get("status"),
    "task_count": len(tasks),
    "file_count": len(rows),
    "archive": str(archive),
    "archive_size_bytes": archive.stat().st_size,
    "archive_sha256": digest(archive),
    "manifest": str(file_manifest),
    "manifest_sha256": digest(file_manifest),
    "task_manifest_sha256": digest(manifest_path),
}}, sort_keys=True))
"""


def safe_members(tf: tarfile.TarFile) -> List[tarfile.TarInfo]:
    members = tf.getmembers()
    for member in members:
        pure = PurePosixPath(member.name)
        if member.isdir() or member.issym() or member.islnk():
            raise RuntimeError(f"Unsupported archive member type: {member.name}")
        if pure.is_absolute() or ".." in pure.parts:
            raise RuntimeError(f"Unsafe archive member path: {member.name}")
    return members


def install_files(
    *,
    extracted_root: Path,
    manifest_rows: Sequence[Dict[str, str]],
    backup_root: Path,
) -> tuple[int, int, List[str]]:
    installed = 0
    identical = 0
    backups: List[str] = []
    for row in manifest_rows:
        relative = str(row["relative_path"])
        if relative.startswith(f"{REMOTE_AUTOMATION_REL}/"):
            continue
        source = extracted_root / Path(*PurePosixPath(relative).parts)
        destination = REPO_ROOT / Path(*PurePosixPath(relative).parts)
        expected = str(row["sha256"])
        if destination.exists():
            if sha256_file(destination) == expected:
                identical += 1
                continue
            backup = backup_root / Path(*PurePosixPath(relative).parts)
            backup.parent.mkdir(parents=True, exist_ok=True)
            if backup.exists() and sha256_file(backup) != sha256_file(destination):
                raise RuntimeError(f"Backup target already exists with different content: {repo_rel(backup)}")
            shutil.copy2(destination, backup)
            backups.append(repo_rel(backup))
        destination.parent.mkdir(parents=True, exist_ok=True)
        temp_destination = destination.with_suffix(destination.suffix + ".return_tmp")
        shutil.copy2(source, temp_destination)
        if sha256_file(temp_destination) != expected:
            raise RuntimeError(f"Staged destination hash mismatch: {relative}")
        temp_destination.replace(destination)
        installed += 1
    return installed, identical, backups


def main() -> None:
    args = parse_args()
    args.run_tag = safe_tag(args.run_tag)
    for attribute in (
        "remote_task_manifest_name",
        "remote_scheduler_progress_name",
        "remote_scheduler_qa_name",
        "remote_state_name",
        "remote_watchdog_progress_name",
        "remote_watchdog_qa_name",
        "remote_watchdog_incidents_name",
    ):
        setattr(args, attribute, safe_filename(getattr(args, attribute)))
    args.remote_scheduler_service_name = safe_systemd_unit(
        args.remote_scheduler_service_name, ".service"
    )
    args.remote_watchdog_timer_name = safe_systemd_unit(
        args.remote_watchdog_timer_name, ".timer"
    )
    if not args.identity_file.is_file():
        raise FileNotFoundError(args.identity_file)
    task_rows = load_csv(args.task_manifest)
    if not task_rows:
        raise RuntimeError("Local task manifest is empty.")
    args.expected_task_count = len(task_rows)
    forbidden = {"USA", "PRK"}
    present_forbidden = sorted({row["country_code"].upper() for row in task_rows} & forbidden)
    if present_forbidden:
        raise RuntimeError(f"Forbidden route countries present: {present_forbidden}")

    task_id = f"multi_region_route_return_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    args.return_root.mkdir(parents=True, exist_ok=True)
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            args=args,
            total_items=len(task_rows),
            processed_items=0,
            status="running",
            message="Checking terminal server state and preparing exact transport.",
        ),
    )

    archive_local = args.return_root / f"{args.run_tag}_route_return_transport.tar.gz"
    remote_manifest_local = args.return_root / f"{args.run_tag}_route_return_manifest.csv"
    transport_meta: Dict[str, object] = {}
    errors: List[Dict[str, object]] = []
    try:
        remote_result = run(ssh_base(args) + ["python3", "-"], input_text=remote_builder_script(args))
        transport_meta = json.loads(remote_result.stdout.strip().splitlines()[-1])
        if sha256_file(args.task_manifest) != transport_meta["task_manifest_sha256"]:
            raise RuntimeError(
                "Remote task-manifest SHA-256 differs from the exact local pull scope."
            )
        remote_archive = str(transport_meta["archive"])
        remote_manifest = str(transport_meta["manifest"])
        run(
            scp_base(args)
            + [
                f"{args.user}@{args.host}:{remote_archive}",
                str(archive_local),
            ]
        )
        run(
            scp_base(args)
            + [
                f"{args.user}@{args.host}:{remote_manifest}",
                str(remote_manifest_local),
            ]
        )
        if sha256_file(archive_local) != transport_meta["archive_sha256"]:
            raise RuntimeError("Transport archive SHA-256 differs between server and local copy.")
        if sha256_file(remote_manifest_local) != transport_meta["manifest_sha256"]:
            raise RuntimeError("Transport manifest SHA-256 differs between server and local copy.")

        file_rows = load_csv(remote_manifest_local)
        expected_paths = {row["relative_path"] for row in file_rows}
        expected_manifest_member = (
            f"{REMOTE_AUTOMATION_REL}/server_return_transport/"
            f"{args.run_tag}_route_return_manifest.csv"
        )
        with tempfile.TemporaryDirectory(prefix="aaacdeim_route_return_") as temp_name:
            temp_root = Path(temp_name)
            with tarfile.open(archive_local, "r:gz") as tf:
                members = safe_members(tf)
                member_names = {member.name for member in members}
                expected_members = expected_paths | {expected_manifest_member}
                if member_names != expected_members:
                    raise RuntimeError(
                        f"Archive membership mismatch: expected={len(expected_members)}, "
                        f"actual={len(member_names)}"
                    )
                tf.extractall(temp_root, members=members)
            embedded_manifest = (
                temp_root / Path(*PurePosixPath(expected_manifest_member).parts)
            )
            if sha256_file(embedded_manifest) != sha256_file(remote_manifest_local):
                raise RuntimeError(
                    "The transport archive's embedded file manifest differs from the "
                    "independently copied sidecar manifest."
                )
            for row in file_rows:
                relative = row["relative_path"]
                path = temp_root / Path(*PurePosixPath(relative).parts)
                if path.stat().st_size != int(row["size_bytes"]):
                    raise RuntimeError(f"Returned file size mismatch: {relative}")
                if sha256_file(path) != row["sha256"]:
                    raise RuntimeError(f"Returned file SHA-256 mismatch: {relative}")

            secret_hits = 0
            for row in file_rows:
                if row["relative_path"].lower().endswith((".csv", ".json")):
                    relative = row["relative_path"]
                    path = temp_root / Path(*PurePosixPath(relative).parts)
                    text = path.read_text(encoding="utf-8-sig", errors="replace")
                    secret_hits += text.count("AIza")
            if secret_hits:
                raise RuntimeError(f"Google key-shaped token found in returned evidence: {secret_hits}")

            backup_root = REPO_ROOT / ".agent/backups/20260730_multi_region_route_return"
            installed, identical, backups = install_files(
                extracted_root=temp_root,
                manifest_rows=file_rows,
                backup_root=backup_root,
            )
            control_root = args.return_root / "control"
            control_root.mkdir(parents=True, exist_ok=True)
            for row in file_rows:
                relative = row["relative_path"]
                if not relative.startswith(f"{REMOTE_AUTOMATION_REL}/"):
                    continue
                source = temp_root / Path(*PurePosixPath(relative).parts)
                destination = control_root / PurePosixPath(relative).name
                shutil.copy2(source, destination)

        qa_payload = {
            "schema_version": "1.0",
            "task_id": task_id,
            "stage": "route_result_transport",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "MULTI",
            "status": "completed",
            "created_at_utc": timestamp_utc(),
            "updated_at_utc": timestamp_utc(),
            "input_files": [repo_rel(args.task_manifest), repo_rel(remote_manifest_local)],
            "output_files": [repo_rel(args.qa_json)],
            "input_row_count": len(task_rows),
            "output_row_count": len(task_rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "terminal_server_state": bool(transport_meta.get("terminal")),
            "scheduler_status": transport_meta.get("scheduler_status"),
            "transport_file_count": len(file_rows),
            "transport_archive_size_bytes": archive_local.stat().st_size,
            "transport_archive_sha256": sha256_file(archive_local),
            "transport_manifest_sha256": sha256_file(remote_manifest_local),
            "task_manifest_sha256": sha256_file(args.task_manifest),
            "remote_scheduler_service_name": args.remote_scheduler_service_name,
            "remote_watchdog_timer_name": args.remote_watchdog_timer_name,
            "installed_file_count": installed,
            "identical_existing_file_count": identical,
            "backup_file_count": len(backups),
            "backup_files": backups,
            "secret_pattern_hits": secret_hits,
            "exec_plan_path": args.exec_plan_path,
            "notes": [
                "The gzip tar is a temporary exact-file transport, not a user delivery bundle.",
                "Canonical route files are installed only after a terminal exact-manifest state and per-file SHA-256 validation.",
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
                processed_items=len(task_rows),
                status="completed",
                message="Returned route evidence passed membership, size, SHA-256, and secret scans.",
            ),
        )
        archive_local.unlink()
        cleanup_command = (
            f"rm -f -- {json.dumps(str(transport_meta['archive']))}"
        )
        run(ssh_base(args) + [cleanup_command])
        print(json.dumps(qa_payload, ensure_ascii=False, indent=2))
    except Exception as exc:
        errors.append({"message": str(exc)})
        atomic_write_json(
            args.progress_json,
            build_progress(
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                args=args,
                total_items=len(task_rows),
                processed_items=0,
                status="failed",
                message="Route result return failed before canonical completion.",
                errors_tail=errors,
            ),
        )
        raise


if __name__ == "__main__":
    main()
