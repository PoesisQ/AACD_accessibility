from __future__ import annotations

import argparse
import csv
import hashlib
import json
import signal
import subprocess
import sys
import time
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from threading import Event
from typing import Dict, List, Sequence
from zoneinfo import ZoneInfo


SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.google_api_keys import load_google_key_pool


REGION_GROUP = "Latin_America"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"
AUTOMATION_ROOT = REPO_ROOT / REGION_GROUP / "RouteAutomation"
DEFAULT_TASK_MANIFEST = AUTOMATION_ROOT / "latin_america_route_task_manifest.csv"
DEFAULT_PROGRESS = AUTOMATION_ROOT / "latin_america_google_route_scheduler.progress.json"
DEFAULT_QA = AUTOMATION_ROOT / "latin_america_google_route_scheduler.qa.json"
DEFAULT_STATE_MANIFEST = AUTOMATION_ROOT / "latin_america_google_route_scheduler_state.csv"
TASK_SCRIPT = SCRIPT_DIR / "latin_america_google_route_time.py"
EXCLUDED_COUNTRIES = {"PRK", "USA"}

STATE_FIELDS = [
    "task_key",
    "region_group",
    "country_code",
    "station_type",
    "timezone_name",
    "window_start_local",
    "window_end_local",
    "window_state",
    "local_now_iso",
    "local_window_start_iso",
    "local_window_end_iso",
    "next_window_start_utc",
    "route_status",
    "completion_detail",
    "processed_candidate_rows",
    "success_candidate_rows",
    "failure_candidate_rows",
    "total_candidate_rows",
    "worker_slot",
    "pid",
    "matching_sha256",
    "current_matching_sha256",
    "matching_csv",
    "route_all_csv",
    "route_best_csv",
    "route_progress_json",
    "route_qa_json",
    "notes",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run explicit Google route tasks only in each country's local window."
    )
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_TASK_MANIFEST)
    parser.add_argument("--max-workers", type=int, default=4)
    parser.add_argument("--poll-sec", type=int, default=60)
    parser.add_argument("--pause-sec", type=float, default=0.10)
    parser.add_argument("--retry-max", type=int, default=5)
    parser.add_argument("--retry-base-sleep", type=float, default=0.8)
    parser.add_argument(
        "--min-launch-window-sec",
        type=int,
        default=1800,
        help="Do not start a new paid worker in the final tail of a local window.",
    )
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--state-manifest-csv", type=Path, default=DEFAULT_STATE_MANIFEST)
    parser.add_argument("--countries", nargs="*", default=[])
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--no-launch", action="store_true")
    parser.add_argument("--now-utc", default="", help="Deterministic ISO UTC time for --once --no-launch validation.")
    parser.add_argument(
        "--region-group",
        default=REGION_GROUP,
        help="Batch region label; use MULTI for a manifest containing several region groups.",
    )
    parser.add_argument(
        "--exec-plan-path",
        default=EXEC_PLAN_PATH,
        help="Repository-relative active or completed ExecPlan path.",
    )
    parser.add_argument(
        "--task-script",
        type=Path,
        default=TASK_SCRIPT,
        help="Route worker script; defaults to the hash-safe Google worker.",
    )
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def repo_path(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else REPO_ROOT / path


def read_json(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def count_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def parse_hhmm(value: str) -> dt_time:
    parsed = datetime.strptime(value.strip(), "%H:%M")
    return dt_time(hour=parsed.hour, minute=parsed.minute)


def parse_utc(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def load_tasks(path: Path, countries: Sequence[str]) -> List[Dict[str, object]]:
    selected = {item.strip().upper() for item in countries if item.strip()}
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    required = {
        "task_key",
        "country_code",
        "station_type",
        "timezone_name",
        "window_start_local",
        "window_end_local",
        "queue_order",
        "origin_rows",
        "candidate_rows",
        "matching_csv",
        "matching_sha256",
        "route_all_csv",
        "route_best_csv",
        "route_progress_json",
        "route_qa_json",
        "status",
    }
    missing = sorted(required - set(rows[0].keys() if rows else []))
    if missing:
        raise KeyError(f"Task manifest missing columns: {missing}")
    tasks: List[Dict[str, object]] = []
    seen = set()
    for row in rows:
        country_code = row["country_code"].strip().upper()
        if selected and country_code not in selected:
            continue
        if country_code in EXCLUDED_COUNTRIES:
            raise ValueError(
                f"Explicitly excluded country entered scheduler manifest: {country_code}"
            )
        task_key = row["task_key"].strip()
        if task_key in seen:
            raise ValueError(f"Duplicate task key: {task_key}")
        seen.add(task_key)
        if row["status"] != "completed":
            raise ValueError(f"Matching manifest row is not completed: {task_key}")
        try:
            timezone_obj = ZoneInfo(row["timezone_name"])
        except Exception as exc:
            raise ValueError(f"Invalid IANA timezone for {task_key}: {row['timezone_name']}") from exc
        matching_csv = repo_path(row["matching_csv"])
        if not matching_csv.exists():
            raise FileNotFoundError(matching_csv)
        tasks.append(
            {
                **row,
                "region_group": (row.get("region_group") or REGION_GROUP).strip(),
                "country_code": country_code,
                "task_key": task_key,
                "station_type": row["station_type"].strip().upper(),
                "timezone_obj": timezone_obj,
                "window_start_time": parse_hhmm(row["window_start_local"]),
                "window_end_time": parse_hhmm(row["window_end_local"]),
                "queue_order": int(row["queue_order"]),
                "origin_rows": int(row["origin_rows"]),
                "candidate_rows": int(row["candidate_rows"]),
                "matching_csv_path": matching_csv,
                "route_all_csv_path": repo_path(row["route_all_csv"]),
                "route_best_csv_path": repo_path(row["route_best_csv"]),
                "route_progress_json_path": repo_path(row["route_progress_json"]),
                "route_qa_json_path": repo_path(row["route_qa_json"]),
            }
        )
    if not tasks:
        raise RuntimeError("The explicit scheduler manifest resolved to zero tasks.")
    return sorted(tasks, key=lambda item: (int(item["queue_order"]), str(item["task_key"])))


def local_window_info(task: Dict[str, object], now_utc: datetime) -> Dict[str, object]:
    tz = task["timezone_obj"]
    local_now = now_utc.astimezone(tz)
    start_local = datetime.combine(local_now.date(), task["window_start_time"], tzinfo=tz)
    end_local = datetime.combine(local_now.date(), task["window_end_time"], tzinfo=tz)
    if end_local <= start_local:
        end_local += timedelta(days=1)
        if local_now < start_local and local_now < end_local - timedelta(days=1):
            start_local -= timedelta(days=1)
            end_local -= timedelta(days=1)
    if local_now < start_local:
        state = "before_window"
        next_start = start_local
    elif local_now >= end_local:
        state = "after_window"
        next_start = start_local + timedelta(days=1)
    else:
        state = "active"
        next_start = start_local + timedelta(days=1)
    return {
        "window_state": state,
        "local_now": local_now,
        "local_window_start": start_local,
        "local_window_end": end_local,
        "next_window_start_utc": next_start.astimezone(timezone.utc),
        "window_end_utc": end_local.astimezone(timezone.utc),
        "elapsed_in_window_sec": max((local_now - start_local).total_seconds(), 0.0) if state == "active" else 0.0,
        "remaining_in_window_sec": max(
            (end_local - local_now).total_seconds(), 0.0
        )
        if state == "active"
        else 0.0,
    }


def inspect_task(task: Dict[str, object]) -> Dict[str, object]:
    matching_path = Path(task["matching_csv_path"])
    current_matching_sha = sha256_file(matching_path)
    if current_matching_sha != task["matching_sha256"]:
        return {
            "status": "stale_input",
            "detail": "Current matching SHA-256 differs from the explicit task manifest.",
            "current_matching_sha256": current_matching_sha,
            "processed": 0,
            "success": 0,
            "failure": 0,
        }
    progress = read_json(Path(task["route_progress_json_path"]))
    qa = read_json(Path(task["route_qa_json_path"]))
    processed = int(progress.get("processed_items") or 0)
    success = int(progress.get("success_count") or 0)
    failure = int(progress.get("failure_count") or 0)
    status = str(progress.get("status") or "not_started")
    detail = ""
    if progress and progress.get("matching_sha256") != current_matching_sha:
        status = "stale_output"
        detail = "Route progress was produced from another matching SHA-256."
    elif status == "completed":
        all_path = Path(task["route_all_csv_path"])
        best_path = Path(task["route_best_csv_path"])
        if not all_path.exists() or not best_path.exists():
            status = "incomplete_output"
            detail = "Completed progress is missing a route output table."
        elif count_rows(all_path) != int(task["candidate_rows"]):
            status = "incomplete_output"
            detail = "All-candidate route row count differs from the manifest."
        elif count_rows(best_path) != int(task["origin_rows"]):
            status = "incomplete_output"
            detail = "Best-route row count differs from the manifest origin count."
        elif qa.get("status") != "completed" or qa.get("matching_sha256") != current_matching_sha:
            status = "incomplete_output"
            detail = "Route QA is not completed or its matching hash differs."
        elif int(qa.get("candidate_rows") or -1) != int(task["candidate_rows"]):
            status = "incomplete_output"
            detail = "Route QA candidate count differs from the manifest."
        else:
            detail = "Strict completion checks passed."
    elif status == "running":
        status = "paused"
        detail = "Progress says running but no live child is registered after scheduler startup."
    return {
        "status": status,
        "detail": detail,
        "current_matching_sha256": current_matching_sha,
        "processed": processed,
        "success": success,
        "failure": failure,
    }


def launch_task(
    task: Dict[str, object],
    args: argparse.Namespace,
    worker_slot: int,
    stop_after_utc: datetime,
) -> subprocess.Popen[str]:
    command = [
        sys.executable,
        str(TASK_SCRIPT),
        "--matching-csv",
        str(task["matching_csv_path"]),
        "--expected-matching-sha256",
        str(task["matching_sha256"]),
        "--output-all-csv",
        str(task["route_all_csv_path"]),
        "--output-best-csv",
        str(task["route_best_csv_path"]),
        "--progress-json",
        str(task["route_progress_json_path"]),
        "--qa-json",
        str(task["route_qa_json_path"]),
        "--pause-sec",
        str(args.pause_sec),
        "--retry-max",
        str(args.retry_max),
        "--retry-base-sleep",
        str(args.retry_base_sleep),
        "--stop-after-utc",
        stop_after_utc.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "--key-offset",
        str(worker_slot),
        "--key-stride",
        str(args.max_workers),
        "--region-group",
        str(task["region_group"]),
        "--exec-plan-path",
        EXEC_PLAN_PATH,
    ]
    command[1] = str(args.task_script)
    return subprocess.Popen(command, cwd=REPO_ROOT, text=True)


def state_rows(
    tasks: Sequence[Dict[str, object]],
    now_utc: datetime,
    running: Dict[str, Dict[str, object]],
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for task in tasks:
        window = local_window_info(task, now_utc)
        inspection = inspect_task(task)
        task_key = str(task["task_key"])
        runtime = running.get(task_key, {})
        route_status = str(inspection["status"])
        completion_detail = str(inspection["detail"])
        notes = ""
        if runtime:
            route_status = "running"
            completion_detail = (
                "Live child registered by the current scheduler "
                f"in worker slot {runtime.get('worker_slot', '')} "
                f"with PID {runtime.get('pid', '')}."
            )
        if route_status in {"stale_input", "stale_output", "incomplete_output"}:
            notes = "blocked_from_paid_launch"
        rows.append(
            {
                "task_key": task_key,
                "region_group": task["region_group"],
                "country_code": task["country_code"],
                "station_type": task["station_type"],
                "timezone_name": task["timezone_name"],
                "window_start_local": task["window_start_local"],
                "window_end_local": task["window_end_local"],
                "window_state": window["window_state"],
                "local_now_iso": window["local_now"].isoformat(),
                "local_window_start_iso": window["local_window_start"].isoformat(),
                "local_window_end_iso": window["local_window_end"].isoformat(),
                "next_window_start_utc": window["next_window_start_utc"].isoformat().replace("+00:00", "Z"),
                "route_status": route_status,
                "completion_detail": completion_detail,
                "processed_candidate_rows": inspection["processed"],
                "success_candidate_rows": inspection["success"],
                "failure_candidate_rows": inspection["failure"],
                "total_candidate_rows": task["candidate_rows"],
                "worker_slot": runtime.get("worker_slot", ""),
                "pid": runtime.get("pid", ""),
                "matching_sha256": task["matching_sha256"],
                "current_matching_sha256": inspection["current_matching_sha256"],
                "matching_csv": task["matching_csv"],
                "route_all_csv": task["route_all_csv"],
                "route_best_csv": task["route_best_csv"],
                "route_progress_json": task["route_progress_json"],
                "route_qa_json": task["route_qa_json"],
                "notes": notes,
            }
        )
    return rows


def write_progress(
    *,
    path: Path,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    tasks: Sequence[Dict[str, object]],
    rows: Sequence[Dict[str, object]],
    running: Dict[str, Dict[str, object]],
    status: str,
    message: str,
    last_task: str,
    errors_tail: Sequence[Dict[str, object]],
    key_counts: Dict[str, int],
) -> None:
    completed = sum(1 for row in rows if row["route_status"] == "completed")
    failed = sum(
        1
        for row in rows
        if row["route_status"] in {"failed", "stale_input", "stale_output", "incomplete_output"}
    )
    elapsed = max(time.time() - started_monotonic, 0.0)
    rate = completed / elapsed * 60.0 if elapsed > 0 else 0.0
    remaining = max(len(tasks) - completed - failed, 0)
    eta = int(remaining / (completed / elapsed)) if completed and elapsed > 0 else None
    atomic_write_json(
        path,
        {
            "schema_version": "1.0",
            "task_id": task_id,
            "stage": "route_time_scheduler",
            "country_code": "MULTI",
            "region_group": REGION_GROUP,
            "station_type": "MULTI",
            "status": status,
            "started_at_utc": started_at_utc,
            "input_files": [repo_rel(DEFAULT_TASK_MANIFEST)],
            "output_files": [repo_rel(DEFAULT_STATE_MANIFEST), repo_rel(DEFAULT_QA)],
            "total_items": len(tasks),
            "processed_items": completed + failed,
            "success_count": completed,
            "failure_count": failed,
            "skipped_count": 0,
            "last_processed_id": last_task,
            "last_origin_index": None,
            "last_station_id": "",
            "elapsed_sec": round(elapsed, 2),
            "rate_per_min": round(rate, 3),
            "estimated_remaining_sec": eta,
            "checkpoint_files": [
                repo_rel(Path(task["route_progress_json_path"]))
                for task in tasks
                if str(task["task_key"]) in running
            ],
            "errors_tail": list(errors_tail)[-10:],
            "message": message,
            "running_task_count": len(running),
            "configured_active_key_count": key_counts["active"],
            "configured_reserve_key_count": key_counts["reserve"],
            "max_workers": key_counts["workers"],
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )


def write_qa(
    path: Path,
    task_id: str,
    tasks: Sequence[Dict[str, object]],
    rows: Sequence[Dict[str, object]],
    key_counts: Dict[str, int],
    no_launch: bool,
    min_launch_window_sec: int,
) -> None:
    blocked = [
        row
        for row in rows
        if row["route_status"] in {"stale_input", "stale_output", "incomplete_output"}
    ]
    atomic_write_json(
        path,
        {
            "schema_version": "1.0",
            "task_id": task_id,
            "stage": "route_time_scheduler",
            "country_code": "MULTI",
            "region_group": REGION_GROUP,
            "station_type": "MULTI",
            "status": "completed" if no_launch else "running",
            "created_at_utc": timestamp_utc(),
            "input_files": [repo_rel(DEFAULT_TASK_MANIFEST)],
            "output_files": [repo_rel(DEFAULT_STATE_MANIFEST)],
            "input_row_count": len(tasks),
            "output_row_count": len(rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": len(blocked),
            "error_count": 0,
            "configured_active_key_count": key_counts["active"],
            "configured_reserve_key_count": key_counts["reserve"],
            "max_workers": key_counts["workers"],
            "blocked_task_count": len(blocked),
            "minimum_launch_window_seconds": min_launch_window_sec,
            "exec_plan_path": EXEC_PLAN_PATH,
            "notes": [
                "The scheduler reads only the explicit task manifest; directory discovery cannot expand paid scope.",
                "Each task runs from local 01:00 inclusive to 05:00 exclusive using an IANA timezone and zoneinfo DST rules.",
                "Queue order is earliest UTC window end, then greatest elapsed local-window time, then explicit queue_order and task key.",
                "A task is complete only when matching hash, progress, QA, all-candidate count, and best-origin count agree.",
                "{} active worker slots are permitted; reserve keys remain outside normal worker selection.".format(
                    key_counts["workers"]
                ),
            ],
        },
    )


def main() -> None:
    global REGION_GROUP, EXEC_PLAN_PATH, DEFAULT_TASK_MANIFEST, DEFAULT_PROGRESS
    global DEFAULT_QA, DEFAULT_STATE_MANIFEST, TASK_SCRIPT
    args = parse_args()
    REGION_GROUP = str(args.region_group)
    EXEC_PLAN_PATH = str(args.exec_plan_path).replace("\\", "/")
    DEFAULT_TASK_MANIFEST = args.task_manifest
    DEFAULT_PROGRESS = args.progress_json
    DEFAULT_QA = args.qa_json
    DEFAULT_STATE_MANIFEST = args.state_manifest_csv
    TASK_SCRIPT = args.task_script
    if args.max_workers < 1:
        raise ValueError("--max-workers must be positive.")
    if args.min_launch_window_sec < 0:
        raise ValueError("--min-launch-window-sec cannot be negative.")
    if args.once and not args.no_launch:
        raise ValueError("--once requires --no-launch so a one-shot parent cannot orphan paid workers.")
    tasks = load_tasks(args.task_manifest, args.countries)
    key_pool = load_google_key_pool("distance", api_md_path=REPO_ROOT / "API.md")
    key_counts = {
        "active": len(key_pool["active_keys"]),
        "reserve": len(key_pool["reserve_keys"]),
        "workers": args.max_workers,
    }
    if key_counts["active"] < args.max_workers:
        raise RuntimeError(
            f"At least {args.max_workers} active distance keys are required, found {key_counts['active']}."
        )
    if key_counts["reserve"] < 1:
        raise RuntimeError("At least one reserve distance key is required outside normal workers.")
    task_id = f"google_route_scheduler_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    running: Dict[str, Dict[str, object]] = {}
    errors_tail: List[Dict[str, object]] = []
    retry_after: Dict[str, datetime] = {}
    failure_attempts: Dict[str, int] = {}
    stop_requested = Event()

    def stop_handler(_signum: int, _frame: object) -> None:
        stop_requested.set()

    signal.signal(signal.SIGTERM, stop_handler)
    signal.signal(signal.SIGINT, stop_handler)

    def pause_and_stop() -> None:
        for runtime in running.values():
            runtime["process"].terminate()
        deadline = time.time() + 25
        for runtime in running.values():
            remaining = max(deadline - time.time(), 0.0)
            try:
                runtime["process"].wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                runtime["process"].kill()
        final_rows = state_rows(tasks, datetime.now(timezone.utc), {})
        write_csv(args.state_manifest_csv, STATE_FIELDS, final_rows)
        write_progress(
            path=args.progress_json,
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            tasks=tasks,
            rows=final_rows,
            running={},
            status="paused",
            message="Scheduler stopped cleanly; child tasks checkpointed or were terminated for resume.",
            last_task="",
            errors_tail=errors_tail,
            key_counts=key_counts,
        )

    while True:
        if stop_requested.is_set():
            pause_and_stop()
            return
        now_utc = parse_utc(args.now_utc) if args.now_utc else datetime.now(timezone.utc)
        for task_key, runtime in list(running.items()):
            process = runtime["process"]
            task = runtime["task"]
            window = local_window_info(task, now_utc)
            return_code = process.poll()
            if return_code is None and window["window_state"] != "active":
                process.terminate()
                try:
                    process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=10)
                return_code = process.returncode
            if return_code is not None:
                if return_code != 0:
                    attempts = failure_attempts.get(task_key, 0) + 1
                    failure_attempts[task_key] = attempts
                    delay_seconds = min(900, 60 * (5 ** min(attempts - 1, 2)))
                    retry_after[task_key] = now_utc + timedelta(seconds=delay_seconds)
                    errors_tail.append(
                        {
                            "task_key": task_key,
                            "return_code": return_code,
                            "retry_after_utc": retry_after[task_key].isoformat().replace("+00:00", "Z"),
                        }
                    )
                running.pop(task_key, None)

        rows = state_rows(tasks, now_utc, running)
        write_csv(args.state_manifest_csv, STATE_FIELDS, rows)

        used_slots = {int(runtime["worker_slot"]) for runtime in running.values()}
        free_slots = [slot for slot in range(args.max_workers) if slot not in used_slots]
        eligible: List[Dict[str, object]] = []
        rows_by_key = {str(row["task_key"]): row for row in rows}
        for task in tasks:
            task_key = str(task["task_key"])
            if task_key in running:
                continue
            row = rows_by_key[task_key]
            if row["route_status"] == "completed":
                continue
            if row["route_status"] in {"stale_input", "stale_output", "incomplete_output"}:
                continue
            if retry_after.get(task_key, datetime.min.replace(tzinfo=timezone.utc)) > now_utc:
                continue
            window = local_window_info(task, now_utc)
            if window["window_state"] != "active":
                continue
            if (
                float(window["remaining_in_window_sec"])
                < args.min_launch_window_sec
            ):
                continue
            eligible.append({**task, "_window": window})
        eligible.sort(
            key=lambda task: (
                task["_window"]["window_end_utc"],
                -float(task["_window"]["elapsed_in_window_sec"]),
                int(task["queue_order"]),
                str(task["task_key"]),
            )
        )
        if not args.no_launch:
            for worker_slot, task in zip(free_slots, eligible):
                process = launch_task(
                    task,
                    args,
                    worker_slot,
                    task["_window"]["window_end_utc"],
                )
                running[str(task["task_key"])] = {
                    "task": task,
                    "process": process,
                    "worker_slot": worker_slot,
                    "pid": process.pid,
                }

        rows = state_rows(tasks, now_utc, running)
        write_csv(args.state_manifest_csv, STATE_FIELDS, rows)
        completed = sum(1 for row in rows if row["route_status"] == "completed")
        message = (
            f"Completed {completed}/{len(tasks)} tasks; running={len(running)}; "
            f"eligible_waiting={max(len(eligible) - len(free_slots), 0)}."
        )
        write_progress(
            path=args.progress_json,
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            tasks=tasks,
            rows=rows,
            running=running,
            status="completed" if args.once else "running",
            message=message,
            last_task=str(eligible[0]["task_key"]) if eligible else "",
            errors_tail=errors_tail,
            key_counts=key_counts,
        )
        write_qa(
            args.qa_json,
            task_id,
            tasks,
            rows,
            key_counts,
            args.no_launch and args.once,
            args.min_launch_window_sec,
        )

        if completed == len(tasks):
            write_progress(
                path=args.progress_json,
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                tasks=tasks,
                rows=rows,
                running=running,
                status="completed",
                message=f"All {len(tasks)} explicit route tasks completed strict validation.",
                last_task=str(tasks[-1]["task_key"]),
                errors_tail=errors_tail,
                key_counts=key_counts,
            )
            write_qa(
                args.qa_json,
                task_id,
                tasks,
                rows,
                key_counts,
                True,
                args.min_launch_window_sec,
            )
            return
        if args.once:
            return
        if stop_requested.is_set():
            pause_and_stop()
            return
        stop_requested.wait(max(5, min(args.poll_sec, 60)))


if __name__ == "__main__":
    main()
