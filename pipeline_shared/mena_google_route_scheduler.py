from __future__ import annotations

import argparse
import csv
import json
import re
import signal
import subprocess
import sys
import time
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo


SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[0]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, write_csv


REGION_GROUP = "MiddleEast_NorthAfrica"
LOG_DIR = SCRIPT_DIR / "logs"
TASK_SCRIPT = SCRIPT_DIR / "mena_google_route_time.py"
TIME_DIFFERENCE_MD = REPO_ROOT / REGION_GROUP / "TimeDifference.md"
COUNTRY_TIMEZONES = {
    "DZA": "Africa/Algiers",
    "ESH": "Africa/El_Aaiun",
    "LBY": "Africa/Tripoli",
    "MAR": "Africa/Casablanca",
    "TUN": "Africa/Tunis",
    "ARE": "Asia/Dubai",
    "BHR": "Asia/Bahrain",
    "EGY": "Africa/Cairo",
    "IRN": "Asia/Tehran",
    "IRQ": "Asia/Baghdad",
    "ISR": "Asia/Jerusalem",
    "JOR": "Asia/Amman",
    "KWT": "Asia/Kuwait",
    "LBN": "Asia/Beirut",
    "OMN": "Asia/Muscat",
    "PSE": "Asia/Gaza",
    "QAT": "Asia/Qatar",
    "SAU": "Asia/Riyadh",
    "SYR": "Asia/Damascus",
    "TUR": "Europe/Istanbul",
    "YEM": "Asia/Aden",
}
MANIFEST_FIELDS = [
    "task_key",
    "country_code",
    "station_type",
    "scenario_subdir",
    "timezone_name",
    "declared_utc_offset",
    "window_state",
    "local_now_iso",
    "local_window_start_iso",
    "local_window_end_iso",
    "next_window_start_utc",
    "route_status",
    "processed_candidate_rows",
    "success_candidate_rows",
    "failure_candidate_rows",
    "total_candidate_rows",
    "worker_slot",
    "pid",
    "matching_csv",
    "output_all_csv",
    "output_best_csv",
    "progress_json",
    "qa_json",
    "notes",
]


def timestamp_utc() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run timezone-aware Google route jobs with a fixed local-time window and limited concurrency.")
    parser.add_argument("--countries", nargs="*", default=[])
    parser.add_argument("--max-workers", type=int, default=4)
    parser.add_argument("--window-start-hour", type=int, default=1)
    parser.add_argument("--window-end-hour", type=int, default=5)
    parser.add_argument("--poll-sec", type=int, default=60)
    parser.add_argument("--pause-sec", type=float, default=0.10)
    parser.add_argument("--retry-max", type=int, default=5)
    parser.add_argument("--retry-base-sleep", type=float, default=0.8)
    parser.add_argument("--time-difference-md", type=Path, default=TIME_DIFFERENCE_MD)
    parser.add_argument("--progress-json", type=Path, default=LOG_DIR / "mena_google_route_scheduler.progress.json")
    parser.add_argument("--qa-json", type=Path, default=LOG_DIR / "mena_google_route_scheduler.qa.json")
    parser.add_argument("--manifest-csv", type=Path, default=LOG_DIR / "mena_google_route_scheduler_manifest.csv")
    parser.add_argument("--once", action="store_true", help="Run one scheduling pass and exit.")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def read_json_if_exists(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def count_rows(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def load_time_difference_offsets(path: Path) -> Dict[str, str]:
    text = path.read_text(encoding="utf-8", errors="replace")
    offsets: Dict[str, str] = {}
    for line in text.splitlines():
        match = re.search(r"\b([A-Z]{3})\b.*?\b(UTC[+-]\d{1,2}(?::\d{2})?)\b", line)
        if match:
            offsets[match.group(1)] = match.group(2)
    return offsets


def resolve_countries(args: argparse.Namespace) -> List[str]:
    if args.countries:
        return [item.strip().upper() for item in args.countries if item.strip()]
    offsets = load_time_difference_offsets(args.time_difference_md)
    return sorted(offsets.keys())


def parse_fixed_offset(offset_text: str) -> timezone | None:
    text = offset_text.strip().upper()
    if not text.startswith("UTC"):
        return None
    body = text[3:]
    if not body:
        return None
    sign = 1
    if body.startswith("+"):
        body = body[1:]
    elif body.startswith("-"):
        sign = -1
        body = body[1:]
    if ":" in body:
        hours_text, minutes_text = body.split(":", 1)
    else:
        hours_text, minutes_text = body, "0"
    try:
        hours = int(hours_text)
        minutes = int(minutes_text)
    except ValueError:
        return None
    return timezone(sign * timedelta(hours=hours, minutes=minutes), name=offset_text)


def resolve_task_timezone(country_code: str, declared_offset: str) -> tuple[str, timezone | ZoneInfo] | None:
    timezone_name = COUNTRY_TIMEZONES.get(country_code, "")
    if timezone_name:
        try:
            return timezone_name, ZoneInfo(timezone_name)
        except Exception:
            pass
    fixed = parse_fixed_offset(declared_offset)
    if fixed is not None:
        return declared_offset, fixed
    return None


def build_tasks(countries: Sequence[str], declared_offsets: Dict[str, str]) -> List[Dict[str, object]]:
    tasks: List[Dict[str, object]] = []
    for country_code in [item.strip().upper() for item in countries if item.strip()]:
        resolved_timezone = resolve_task_timezone(country_code, declared_offsets.get(country_code, ""))
        if not resolved_timezone:
            continue
        timezone_name, timezone_obj = resolved_timezone
        country_root = REPO_ROOT / REGION_GROUP / country_code
        for station_type_dir in sorted(country_root.rglob("Matching")):
            station_root = station_type_dir.parent
            station_type = station_root.name
            if station_type not in {"PTR", "EV", "CNG", "HYD"}:
                continue
            scenario_subdir = station_root.parent.relative_to(country_root).as_posix() if station_root.parent != country_root else ""
            matching_csv = station_type_dir / f"nearest_{country_code.lower()}_{station_type.lower()}_two.csv"
            if not matching_csv.exists():
                continue
            candidate_rows = count_rows(matching_csv)
            if candidate_rows <= 0:
                continue
            route_dir = station_type_dir.parent / "RouteCal"
            task_key = f"{country_code}_{scenario_subdir.replace('/', '_') + '_' if scenario_subdir else ''}{station_type}"
            tasks.append(
                {
                    "task_key": task_key,
                    "country_code": country_code,
                    "station_type": station_type,
                    "scenario_subdir": scenario_subdir,
                    "timezone_name": timezone_name,
                    "timezone_obj": timezone_obj,
                    "declared_utc_offset": declared_offsets.get(country_code, ""),
                    "matching_csv": matching_csv,
                    "candidate_rows": candidate_rows,
                    "output_all_csv": route_dir / f"{country_code.lower()}_{station_type.lower()}_with_time_all.csv",
                    "output_best_csv": route_dir / f"{country_code.lower()}_{station_type.lower()}_best_time.csv",
                    "progress_json": route_dir / f"route_{country_code.lower()}_{station_type.lower()}_with_time.progress.json",
                    "qa_json": route_dir / f"route_{country_code.lower()}_{station_type.lower()}_with_time.qa.json",
                }
            )
    return sorted(tasks, key=lambda item: (str(item["country_code"]), str(item.get("scenario_subdir", "")), str(item["station_type"])))


def local_window_info(now_utc: datetime, tz: timezone | ZoneInfo, start_hour: int, end_hour: int) -> Dict[str, object]:
    local_now = now_utc.astimezone(tz)
    start_today = datetime.combine(local_now.date(), dt_time(hour=start_hour), tzinfo=tz)
    end_today = datetime.combine(local_now.date(), dt_time(hour=end_hour), tzinfo=tz)

    if local_now < start_today:
        state = "before_window"
        next_start_local = start_today
    elif local_now >= end_today:
        state = "after_window"
        next_start_local = start_today + timedelta(days=1)
    else:
        state = "active"
        next_start_local = start_today + timedelta(days=1)

    return {
        "window_state": state,
        "local_now": local_now,
        "local_window_start": start_today,
        "local_window_end": end_today,
        "next_window_start_utc": next_start_local.astimezone(timezone.utc),
        "window_end_utc": end_today.astimezone(timezone.utc),
    }


def task_is_completed(task: Dict[str, object]) -> bool:
    progress = read_json_if_exists(Path(task["progress_json"]))
    return progress.get("status") == "completed" and Path(task["output_all_csv"]).exists() and Path(task["output_best_csv"]).exists()


def launch_task(task: Dict[str, object], args: argparse.Namespace, worker_slot: int, stop_after_utc: datetime) -> subprocess.Popen[str]:
    cmd = [
        sys.executable,
        str(TASK_SCRIPT),
        "--matching-csv",
        str(task["matching_csv"]),
        "--output-all-csv",
        str(task["output_all_csv"]),
        "--output-best-csv",
        str(task["output_best_csv"]),
        "--progress-json",
        str(task["progress_json"]),
        "--qa-json",
        str(task["qa_json"]),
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
    ]
    return subprocess.Popen(cmd, cwd=REPO_ROOT, text=True)


def build_manifest_rows(
    tasks: Sequence[Dict[str, object]],
    now_utc: datetime,
    args: argparse.Namespace,
    running: Dict[str, Dict[str, object]],
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for task in tasks:
        window = local_window_info(now_utc, task["timezone_obj"], args.window_start_hour, args.window_end_hour)
        progress = read_json_if_exists(Path(task["progress_json"]))
        task_key = str(task["task_key"])
        runtime = running.get(task_key, {})
        route_status = str(progress.get("status") or "not_started")
        notes = ""
        if task_is_completed(task):
            route_status = "completed"
            notes = "completed"
        elif task_key in running:
            route_status = "running"
        elif route_status == "running":
            route_status = "paused"
            notes = "stale_running_progress_without_live_process"
        rows.append(
            {
                "task_key": task_key,
                "country_code": task["country_code"],
                "station_type": task["station_type"],
                "scenario_subdir": task.get("scenario_subdir", ""),
                "timezone_name": task["timezone_name"],
                "declared_utc_offset": task.get("declared_utc_offset", ""),
                "window_state": window["window_state"],
                "local_now_iso": window["local_now"].isoformat(),
                "local_window_start_iso": window["local_window_start"].isoformat(),
                "local_window_end_iso": window["local_window_end"].isoformat(),
                "next_window_start_utc": window["next_window_start_utc"].isoformat().replace("+00:00", "Z"),
                "route_status": route_status,
                "processed_candidate_rows": int(progress.get("processed_items") or 0),
                "success_candidate_rows": int(progress.get("success_count") or 0),
                "failure_candidate_rows": int(progress.get("failure_count") or 0),
                "total_candidate_rows": task["candidate_rows"],
                "worker_slot": runtime.get("worker_slot", ""),
                "pid": runtime.get("pid", ""),
                "matching_csv": repo_rel(Path(task["matching_csv"])),
                "output_all_csv": repo_rel(Path(task["output_all_csv"])),
                "output_best_csv": repo_rel(Path(task["output_best_csv"])),
                "progress_json": repo_rel(Path(task["progress_json"])),
                "qa_json": repo_rel(Path(task["qa_json"])),
                "notes": notes,
            }
        )
    return rows


def write_scheduler_progress(
    *,
    path: Path,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    tasks: Sequence[Dict[str, object]],
    manifest_rows: Sequence[Dict[str, object]],
    running: Dict[str, Dict[str, object]],
    message: str,
    status: str,
    errors_tail: Sequence[Dict[str, object]],
    last_processed_id: str,
) -> None:
    completed_count = sum(1 for row in manifest_rows if row["route_status"] == "completed")
    failed_count = sum(1 for row in manifest_rows if row["route_status"] == "failed")
    elapsed_sec = max(0.0, time.time() - started_monotonic)
    rate_per_min = (completed_count / elapsed_sec * 60.0) if elapsed_sec > 0 else 0.0
    remaining = max(len(tasks) - completed_count - failed_count, 0)
    estimated_remaining_sec = int(remaining / (completed_count / elapsed_sec)) if completed_count > 0 and elapsed_sec > 0 else None
    payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_time_scheduler",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(Path(task["matching_csv"])) for task in tasks],
        "output_files": [repo_rel(path.parent / "mena_google_route_scheduler_manifest.csv"), repo_rel(path.parent / "mena_google_route_scheduler.qa.json")],
        "total_items": len(tasks),
        "processed_items": completed_count + failed_count,
        "success_count": completed_count,
        "failure_count": failed_count,
        "skipped_count": 0,
        "last_processed_id": last_processed_id,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed_sec, 2),
        "rate_per_min": round(rate_per_min, 3),
        "estimated_remaining_sec": estimated_remaining_sec,
        "checkpoint_files": [repo_rel(Path(row["progress_json"])) for row in manifest_rows if row["task_key"] in running],
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
    }
    atomic_write_json(path, payload)


def write_scheduler_qa(path: Path, task_id: str, tasks: Sequence[Dict[str, object]], manifest_rows: Sequence[Dict[str, object]]) -> None:
    completed_count = sum(1 for row in manifest_rows if row["route_status"] == "completed")
    failed_count = sum(1 for row in manifest_rows if row["route_status"] == "failed")
    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_time_scheduler",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(task["matching_csv"])) for task in tasks],
        "output_files": [repo_rel(path.parent / "mena_google_route_scheduler_manifest.csv")],
        "input_row_count": len(tasks),
        "output_row_count": len(manifest_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": failed_count,
        "notes": [
            "Scheduler launches route tasks only during each country's local 01:00-05:00 window.",
            "Each task resumes from its existing partial CSV and progress JSON when re-entering the active window.",
            "Worker slots distribute Google distance keys using key_offset/key_stride to reduce same-key contention.",
        ],
        "completed_task_count": completed_count,
        "failed_task_count": failed_count,
    }
    atomic_write_json(path, qa_payload)


def main() -> None:
    args = parse_args()
    task_id = f"mena_google_route_scheduler_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    running: Dict[str, Dict[str, object]] = {}
    errors_tail: List[Dict[str, object]] = []
    last_processed_id = ""
    stop_requested = {"value": False}

    def handle_stop_signal(signum: int, _frame: object) -> None:
        stop_requested["value"] = True

    signal.signal(signal.SIGTERM, handle_stop_signal)
    signal.signal(signal.SIGINT, handle_stop_signal)

    while True:
        now_utc = datetime.now(timezone.utc)
        declared_offsets = load_time_difference_offsets(args.time_difference_md)
        tasks = build_tasks(resolve_countries(args), declared_offsets)

        finished_keys: List[str] = []
        for task_key, runtime in list(running.items()):
            process = runtime["process"]
            returncode = process.poll()
            if returncode is None:
                continue
            finished_keys.append(task_key)
            progress = read_json_if_exists(Path(runtime["progress_json"]))
            if returncode != 0 and progress.get("status") != "paused":
                errors_tail.append(
                    {
                        "task": task_key,
                        "error": f"route subprocess exited with code {returncode}",
                    }
                )
            last_processed_id = task_key

        for task_key in finished_keys:
            running.pop(task_key, None)

        manifest_rows = build_manifest_rows(tasks, now_utc, args, running)
        completed_count = sum(1 for row in manifest_rows if row["route_status"] == "completed")
        failed_count = sum(1 for row in manifest_rows if row["route_status"] == "failed")

        if stop_requested["value"]:
            for runtime in running.values():
                process = runtime["process"]
                if process.poll() is None:
                    process.terminate()
            deadline = time.time() + 20
            for runtime in running.values():
                process = runtime["process"]
                if process.poll() is None:
                    remaining = max(0.0, deadline - time.time())
                    try:
                        process.wait(timeout=remaining)
                    except subprocess.TimeoutExpired:
                        process.kill()
            running.clear()
            manifest_rows = build_manifest_rows(tasks, datetime.now(timezone.utc), args, running)
            write_csv(args.manifest_csv, MANIFEST_FIELDS, manifest_rows)
            write_scheduler_progress(
                path=args.progress_json,
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                tasks=tasks,
                manifest_rows=manifest_rows,
                running=running,
                message="Scheduler paused by external stop signal after terminating active route tasks.",
                status="paused",
                errors_tail=errors_tail,
                last_processed_id=last_processed_id,
            )
            return

        if args.once and completed_count + failed_count >= len(tasks):
            write_csv(args.manifest_csv, MANIFEST_FIELDS, manifest_rows)
            write_scheduler_progress(
                path=args.progress_json,
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                tasks=tasks,
                manifest_rows=manifest_rows,
                running=running,
                message=f"Completed one-pass scheduler run with {completed_count} finished tasks and {failed_count} failures.",
                status="completed",
                errors_tail=errors_tail,
                last_processed_id=last_processed_id,
            )
            write_scheduler_qa(args.qa_json, task_id, tasks, manifest_rows)
            return

        active_slots = {int(runtime["worker_slot"]) for runtime in running.values()}
        free_slots = [slot for slot in range(args.max_workers) if slot not in active_slots]
        eligible_tasks: List[Dict[str, object]] = []
        for task in tasks:
            task_key = str(task["task_key"])
            if task_key in running or task_is_completed(task):
                continue
            window = local_window_info(now_utc, task["timezone_obj"], args.window_start_hour, args.window_end_hour)
            if window["window_state"] != "active":
                continue
            task_copy = dict(task)
            task_copy["window_end_utc"] = window["window_end_utc"]
            task_copy["local_now"] = window["local_now"]
            eligible_tasks.append(task_copy)

        eligible_tasks.sort(
            key=lambda item: (
                item["window_end_utc"],
                -item["local_now"].hour,
                -item["local_now"].minute,
                str(item["country_code"]),
                str(item["station_type"]),
            )
        )

        for slot, task in zip(free_slots, eligible_tasks):
            process = launch_task(task, args, slot, task["window_end_utc"])
            running[str(task["task_key"])] = {
                "process": process,
                "worker_slot": slot,
                "pid": process.pid,
                "progress_json": str(task["progress_json"]),
            }

        manifest_rows = build_manifest_rows(tasks, now_utc, args, running)
        running_keys = sorted(running.keys())
        waiting_count = sum(1 for row in manifest_rows if row["window_state"] != "active" and row["route_status"] != "completed")
        write_csv(args.manifest_csv, MANIFEST_FIELDS, manifest_rows)
        write_scheduler_progress(
            path=args.progress_json,
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            tasks=tasks,
            manifest_rows=manifest_rows,
            running=running,
            message=(
                f"Scheduler heartbeat: {len(running_keys)} running, {completed_count} completed, "
                f"{failed_count} failed, {waiting_count} waiting for local window. "
                f"Known tasks: {len(tasks)}. Active tasks: {', '.join(running_keys) if running_keys else 'none'}."
            ),
            status="running",
            errors_tail=errors_tail,
            last_processed_id=last_processed_id,
        )
        write_scheduler_qa(args.qa_json, task_id, tasks, manifest_rows)

        if args.once:
            return
        time.sleep(max(5, args.poll_sec))


if __name__ == "__main__":
    main()
