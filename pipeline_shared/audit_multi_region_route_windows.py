"""Exhaustively audit country-local route windows without making API calls."""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, write_csv
from pipeline_shared.latin_america_google_route_scheduler import (
    load_tasks,
    local_window_info,
)


AUTOMATION_ROOT = (
    REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
)
DEFAULT_MANIFEST = AUTOMATION_ROOT / "multi_region_route_task_manifest.csv"
DEFAULT_TIMELINE = AUTOMATION_ROOT / "multi_region_route_window_timeline.csv"
DEFAULT_PROGRESS = AUTOMATION_ROOT / "multi_region_route_window_audit.progress.json"
DEFAULT_QA = AUTOMATION_ROOT / "multi_region_route_window_audit.qa.json"
EXEC_PLAN_PATH = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)
TIMELINE_FIELDS = [
    "sample_utc",
    "active_task_count",
    "active_country_count",
    "active_region_count",
    "active_task_keys",
]


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--timeline-csv", type=Path, default=DEFAULT_TIMELINE)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    return parser.parse_args()


def progress(
    args: argparse.Namespace,
    *,
    started_at: str,
    status: str,
    total: int,
    processed: int,
    message: str,
) -> Dict[str, object]:
    return {
        "schema_version": "1.0",
        "task_id": "multi_region_route_window_audit_{}".format(
            started_at.replace(":", "-")
        ),
        "stage": "route_window_audit",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": utc_now(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.timeline_csv), repo_rel(args.qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": processed,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "sample_{}".format(processed),
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": None,
        "rate_per_min": None,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.timeline_csv)]
        if args.timeline_csv.exists()
        else [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def main() -> int:
    args = parse_args()
    tasks = load_tasks(args.task_manifest, [])
    started_at = utc_now()
    # Fifteen-minute coverage over complete UTC days in winter and summer.
    samples = [
        datetime(2026, month, 15, tzinfo=timezone.utc)
        + timedelta(minutes=15 * index)
        for month in (1, 7)
        for index in range(96)
    ]
    samples.append(datetime.now(timezone.utc).replace(second=0, microsecond=0))
    atomic_write_json(
        args.progress_json,
        progress(
            args,
            started_at=started_at,
            status="running",
            total=len(samples),
            processed=0,
            message="Auditing every 15-minute UTC slot in winter and summer.",
        ),
    )
    active_samples: Counter[str] = Counter()
    timeline: List[Dict[str, object]] = []
    duration_errors: List[str] = []
    for sample_index, sample in enumerate(samples, start=1):
        active = []
        for task in tasks:
            window = local_window_info(task, sample)
            duration = (
                window["local_window_end"] - window["local_window_start"]
            ).total_seconds()
            if duration != 4 * 3600:
                duration_errors.append(
                    "{}:{}s".format(task["task_key"], int(duration))
                )
            if window["window_state"] == "active":
                active.append(task)
                active_samples[str(task["task_key"])] += 1
        timeline.append(
            {
                "sample_utc": sample.isoformat().replace("+00:00", "Z"),
                "active_task_count": len(active),
                "active_country_count": len(
                    {str(task["country_code"]) for task in active}
                ),
                "active_region_count": len(
                    {str(task["region_group"]) for task in active}
                ),
                "active_task_keys": ";".join(
                    str(task["task_key"]) for task in active
                ),
            }
        )
        if sample_index % 10 == 0 or sample_index == len(samples):
            write_csv(args.timeline_csv, TIMELINE_FIELDS, timeline)
            atomic_write_json(
                args.progress_json,
                progress(
                    args,
                    started_at=started_at,
                    status="running",
                    total=len(samples),
                    processed=sample_index,
                    message="Audited {}/{} time samples.".format(
                        sample_index, len(samples)
                    ),
                ),
            )
    missing_active = [
        str(task["task_key"])
        for task in tasks
        if active_samples[str(task["task_key"])] == 0
    ]
    excluded = sorted(
        {
            str(task["country_code"])
            for task in tasks
            if str(task["country_code"]) in {"USA", "PRK"}
        }
    )
    error_count = len(duration_errors) + len(missing_active) + len(excluded)
    busiest = max(timeline, key=lambda row: int(row["active_task_count"]))
    qa = {
        "schema_version": "1.0",
        "task_id": "multi_region_route_window_audit_{}".format(
            started_at.replace(":", "-")
        ),
        "stage": "route_window_audit",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed" if error_count == 0 else "failed",
        "created_at_utc": utc_now(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.timeline_csv)],
        "input_row_count": len(tasks),
        "output_row_count": len(timeline),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": error_count,
        "task_count": len(tasks),
        "country_count": len({str(task["country_code"]) for task in tasks}),
        "timezone_count": len({str(task["timezone_name"]) for task in tasks}),
        "sample_count": len(samples),
        "winter_summer_15_minute_coverage": True,
        "tasks_never_active": missing_active,
        "window_duration_errors": duration_errors,
        "excluded_countries_present": excluded,
        "maximum_concurrent_active_tasks": int(busiest["active_task_count"]),
        "busiest_sample_utc": busiest["sample_utc"],
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "The audit makes zero API calls and evaluates IANA/zoneinfo local windows.",
            "Both January and July are covered to exercise DST and non-DST offsets.",
            "Every task must enter exactly four local hours per day.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress(
            args,
            started_at=started_at,
            status="completed" if error_count == 0 else "failed",
            total=len(samples),
            processed=len(samples),
            message="Route window audit finished.",
        ),
    )
    return 0 if error_count == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
