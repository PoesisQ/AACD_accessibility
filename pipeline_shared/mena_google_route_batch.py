from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Sequence


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


REGION_GROUP = "MiddleEast_NorthAfrica"
LOG_DIR = REPO_ROOT / "Pipeline_shared" / "logs"
TASK_SCRIPT = REPO_ROOT / "Pipeline_shared" / "mena_google_route_time.py"

DEFAULT_COUNTRIES = ["BHR", "EGY", "IRN", "IRQ", "ISR", "JOR", "KWT", "LBN", "OMN", "QAT", "SAU", "SYR", "TUR", "ARE", "YEM"]
MANIFEST_FIELDS = [
    "country_code",
    "station_type",
    "mode",
    "status",
    "matching_csv",
    "output_all_csv",
    "output_best_csv",
    "progress_json",
    "qa_json",
    "candidate_rows",
    "notes",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Batch-run Google route-time jobs for MENA countries outside UTC+1 and UTC+2.")
    parser.add_argument("--countries", nargs="*", default=DEFAULT_COUNTRIES)
    parser.add_argument("--dry-run-origins", type=int, default=5)
    parser.add_argument("--run-full", action="store_true")
    parser.add_argument("--pause-sec", type=float, default=0.10)
    parser.add_argument("--retry-max", type=int, default=5)
    parser.add_argument("--retry-base-sleep", type=float, default=0.8)
    parser.add_argument("--batch-progress-json", type=Path, default=LOG_DIR / "mena_google_route_batch.progress.json")
    parser.add_argument("--batch-qa-json", type=Path, default=LOG_DIR / "mena_google_route_batch.qa.json")
    parser.add_argument("--batch-manifest-csv", type=Path, default=LOG_DIR / "mena_google_route_batch_manifest.csv")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def count_rows(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def read_json_if_exists(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def build_tasks(countries: Sequence[str]) -> List[Dict[str, object]]:
    tasks: List[Dict[str, object]] = []
    for country_code in [item.strip().upper() for item in countries if item.strip()]:
        for station_type_dir in sorted((REPO_ROOT / REGION_GROUP / country_code).glob("*/Matching")):
            station_type = station_type_dir.parent.name
            matching_csv = station_type_dir / f"nearest_{country_code.lower()}_{station_type.lower()}_two.csv"
            if not matching_csv.exists():
                continue
            candidate_rows = count_rows(matching_csv)
            if candidate_rows <= 0:
                continue
            route_dir = station_type_dir.parent / "RouteCal"
            tasks.append(
                {
                    "country_code": country_code,
                    "station_type": station_type,
                    "matching_csv": matching_csv,
                    "candidate_rows": candidate_rows,
                    "dry_output_all_csv": route_dir / f"{country_code.lower()}_{station_type.lower()}_with_time_all.dryrun.csv",
                    "dry_output_best_csv": route_dir / f"{country_code.lower()}_{station_type.lower()}_best_time.dryrun.csv",
                    "dry_progress_json": route_dir / f"route_{country_code.lower()}_{station_type.lower()}_with_time.dryrun.progress.json",
                    "dry_qa_json": route_dir / f"route_{country_code.lower()}_{station_type.lower()}_with_time.dryrun.qa.json",
                    "full_output_all_csv": route_dir / f"{country_code.lower()}_{station_type.lower()}_with_time_all.csv",
                    "full_output_best_csv": route_dir / f"{country_code.lower()}_{station_type.lower()}_best_time.csv",
                    "full_progress_json": route_dir / f"route_{country_code.lower()}_{station_type.lower()}_with_time.progress.json",
                    "full_qa_json": route_dir / f"route_{country_code.lower()}_{station_type.lower()}_with_time.qa.json",
                }
            )
    return sorted(tasks, key=lambda item: (str(item["country_code"]), str(item["station_type"])))


def write_batch_progress(path: Path, payload: Dict[str, object]) -> None:
    atomic_write_json(path, payload)


def run_task(task: Dict[str, object], *, dry_run_origins: int, run_full: bool, pause_sec: float, retry_max: int, retry_base_sleep: float) -> None:
    if dry_run_origins > 0:
        cmd = [
            sys.executable,
            str(TASK_SCRIPT),
            "--matching-csv",
            str(task["matching_csv"]),
            "--output-all-csv",
            str(task["dry_output_all_csv"]),
            "--output-best-csv",
            str(task["dry_output_best_csv"]),
            "--progress-json",
            str(task["dry_progress_json"]),
            "--qa-json",
            str(task["dry_qa_json"]),
            "--dry-run-origins",
            str(dry_run_origins),
            "--pause-sec",
            str(pause_sec),
            "--retry-max",
            str(retry_max),
            "--retry-base-sleep",
            str(retry_base_sleep),
        ]
        subprocess.run(cmd, check=True, cwd=REPO_ROOT)
    if run_full:
        cmd = [
            sys.executable,
            str(TASK_SCRIPT),
            "--matching-csv",
            str(task["matching_csv"]),
            "--output-all-csv",
            str(task["full_output_all_csv"]),
            "--output-best-csv",
            str(task["full_output_best_csv"]),
            "--progress-json",
            str(task["full_progress_json"]),
            "--qa-json",
            str(task["full_qa_json"]),
            "--pause-sec",
            str(pause_sec),
            "--retry-max",
            str(retry_max),
            "--retry-base-sleep",
            str(retry_base_sleep),
        ]
        subprocess.run(cmd, check=True, cwd=REPO_ROOT)


def main() -> None:
    args = parse_args()
    tasks = build_tasks(args.countries)
    batch_task_id = f"mena_google_route_batch_{timestamp_utc().replace(':', '-')}"
    manifest_rows: List[Dict[str, object]] = []
    progress = {
        "schema_version": "1.0",
        "task_id": batch_task_id,
        "stage": "route_time_batch",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(task["matching_csv"])) for task in tasks],
        "output_files": [repo_rel(args.batch_manifest_csv), repo_rel(args.batch_qa_json)],
        "total_items": len(tasks),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": f"Prepared {len(tasks)} MENA Google route tasks.",
    }
    started = time.time()
    write_batch_progress(args.batch_progress_json, progress)

    for index, task in enumerate(tasks, start=1):
        full_progress = read_json_if_exists(Path(task["full_progress_json"]))
        full_output = Path(task["full_output_all_csv"])
        if args.run_full and full_progress.get("status") == "completed" and full_output.exists():
            manifest_rows.append(
                {
                    "country_code": task["country_code"],
                    "station_type": task["station_type"],
                    "mode": "resume_or_skip_full",
                    "status": "completed",
                    "matching_csv": repo_rel(Path(task["matching_csv"])),
                    "output_all_csv": repo_rel(full_output),
                    "output_best_csv": repo_rel(Path(task["full_output_best_csv"])),
                    "progress_json": repo_rel(Path(task["full_progress_json"])),
                    "qa_json": repo_rel(Path(task["full_qa_json"])),
                    "candidate_rows": task["candidate_rows"],
                    "notes": "reused_existing_completed_output",
                }
            )
            progress["processed_items"] = index
            progress["success_count"] = int(progress["success_count"]) + 1
            progress["message"] = f"Skipped already-completed task {task['country_code']}_{task['station_type']}."
            progress["last_processed_id"] = f"{task['country_code']}_{task['station_type']}"
            write_batch_progress(args.batch_progress_json, progress)
            write_csv(args.batch_manifest_csv, MANIFEST_FIELDS, manifest_rows)
            continue
        try:
            run_task(
                task,
                dry_run_origins=args.dry_run_origins,
                run_full=args.run_full,
                pause_sec=args.pause_sec,
                retry_max=args.retry_max,
                retry_base_sleep=args.retry_base_sleep,
            )
            manifest_rows.append(
                {
                    "country_code": task["country_code"],
                    "station_type": task["station_type"],
                    "mode": "dry_run_and_full" if args.run_full else "dry_run_only",
                    "status": "completed",
                    "matching_csv": repo_rel(Path(task["matching_csv"])),
                    "output_all_csv": repo_rel(Path(task["full_output_all_csv"] if args.run_full else task["dry_output_all_csv"])),
                    "output_best_csv": repo_rel(Path(task["full_output_best_csv"] if args.run_full else task["dry_output_best_csv"])),
                    "progress_json": repo_rel(Path(task["full_progress_json"] if args.run_full else task["dry_progress_json"])),
                    "qa_json": repo_rel(Path(task["full_qa_json"] if args.run_full else task["dry_qa_json"])),
                    "candidate_rows": task["candidate_rows"],
                    "notes": "",
                }
            )
            progress["processed_items"] = index
            progress["success_count"] = index
            progress["message"] = f"Completed {index}/{len(tasks)} route tasks."
            progress["last_processed_id"] = f"{task['country_code']}_{task['station_type']}"
        except Exception as exc:
            manifest_rows.append(
                {
                    "country_code": task["country_code"],
                    "station_type": task["station_type"],
                    "mode": "dry_run_and_full" if args.run_full else "dry_run_only",
                    "status": "failed",
                    "matching_csv": repo_rel(Path(task["matching_csv"])),
                    "output_all_csv": "",
                    "output_best_csv": "",
                    "progress_json": "",
                    "qa_json": "",
                    "candidate_rows": task["candidate_rows"],
                    "notes": str(exc),
                }
            )
            progress["processed_items"] = index
            progress["failure_count"] = int(progress["failure_count"]) + 1
            progress["message"] = f"Failed on {task['country_code']}_{task['station_type']}: {exc}"
            progress["errors_tail"] = list(progress.get("errors_tail", [])) + [{"task": f"{task['country_code']}_{task['station_type']}", "error": str(exc)}]
            write_batch_progress(args.batch_progress_json, progress)
            write_csv(args.batch_manifest_csv, MANIFEST_FIELDS, manifest_rows)
            raise
        write_batch_progress(args.batch_progress_json, progress)
        write_csv(args.batch_manifest_csv, MANIFEST_FIELDS, manifest_rows)

    elapsed = max(0.0, time.time() - started)
    progress.update(
        {
            "status": "completed",
            "elapsed_sec": round(elapsed, 2),
            "rate_per_min": round((len(tasks) / elapsed * 60.0) if elapsed > 0 else 0.0, 3),
            "message": f"Completed {len(tasks)} MENA Google route tasks.",
        }
    )
    write_batch_progress(args.batch_progress_json, progress)
    write_csv(args.batch_manifest_csv, MANIFEST_FIELDS, manifest_rows)

    qa_payload = {
        "schema_version": "1.0",
        "task_id": batch_task_id,
        "stage": "route_time_batch",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(task["matching_csv"])) for task in tasks],
        "output_files": [repo_rel(args.batch_manifest_csv)],
        "input_row_count": len(tasks),
        "output_row_count": len(manifest_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": int(progress["failure_count"]),
        "notes": [
            "Countries are selected from MiddleEast_NorthAfrica/TimeDifference.md excluding UTC+1 and UTC+2 groups.",
            "Dry run is executed before the full run when --run-full is supplied.",
        ],
    }
    atomic_write_json(args.batch_qa_json, qa_payload)


if __name__ == "__main__":
    main()
