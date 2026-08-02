from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Dict, List, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.mena_prepare_stage2_stage3 import (
    MATCH_FIELDS,
    REGION_GROUP,
    count_csv_rows,
    load_positive_station_tasks,
    load_road_map,
    parse_point_count_override,
    parse_variant_subdir_map,
    prepare_country_states,
    validate_matching_rows,
)


LOG_DIR = REPO_ROOT / "Pipeline_shared" / "logs"
DEFAULT_SUMMARY = LOG_DIR / "mena_matching_integrity_summary.csv"
DEFAULT_ISSUES = LOG_DIR / "mena_matching_integrity_issues.csv"
DEFAULT_QA = LOG_DIR / "mena_matching_integrity.qa.json"

SUMMARY_FIELDS = [
    "country_code",
    "station_type",
    "scenario_subdir",
    "expected_point_count",
    "station_rows",
    "expected_candidate_rows",
    "actual_candidate_rows",
    "qa_candidate_rows",
    "progress_status",
    "status",
    "matching_csv",
]

ISSUE_FIELDS = [
    "country_code",
    "station_type",
    "scenario_subdir",
    "issue_type",
    "detail",
    "matching_csv",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate MENA nearest-matching outputs before route-time upload.")
    parser.add_argument("--countries", nargs="*", help="Optional ISO3 filters.")
    parser.add_argument("--variant-subdir-map", nargs="*", default=[], help="Optional ISO3=subdir mappings such as SAU=5000.")
    parser.add_argument("--point-count-override", nargs="*", default=[], help="Optional ISO3=count mappings such as SAU=5000.")
    parser.add_argument("--summary-csv", type=Path, default=DEFAULT_SUMMARY)
    parser.add_argument("--issues-csv", type=Path, default=DEFAULT_ISSUES)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    return parser.parse_args()


def load_json(path: Path) -> Dict[str, object]:
    return json.loads(path.read_text(encoding="utf-8"))


def read_matching_rows(path: Path) -> List[Dict[str, object]]:
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        for field in ("origin_index", "candidate_rank"):
            row[field] = int(str(row[field]))
        for field in ("origin_lon", "origin_lat", "candidate_station_lon", "candidate_station_lat", "straight_line_distance_km"):
            row[field] = float(str(row[field]))
    return rows


def add_issue(issues: List[Dict[str, object]], task: Dict[str, object], issue_type: str, detail: str) -> None:
    issues.append(
        {
            "country_code": str(task["country_code"]),
            "station_type": str(task["station_type"]),
            "scenario_subdir": str(task.get("variant_subdir", "")),
            "issue_type": issue_type,
            "detail": detail,
            "matching_csv": str(task["matching_csv"]),
        }
    )


def main() -> None:
    args = parse_args()
    variant_subdir_map = parse_variant_subdir_map(args.variant_subdir_map)
    point_count_overrides = parse_point_count_override(args.point_count_override)
    road_map = load_road_map()
    task_rows, country_rows = load_positive_station_tasks(args.countries, variant_subdir_map)
    country_states = prepare_country_states(country_rows, road_map, timestamp_utc(), point_count_overrides)

    summaries: List[Dict[str, object]] = []
    issues: List[Dict[str, object]] = []

    for task in task_rows:
        country_code = str(task["country_code"])
        station_type = str(task["station_type"])
        variant_subdir = str(task.get("variant_subdir", ""))
        country_state = country_states[country_code]
        expected_point_count = int(country_state["point_count_final"])
        station_rows = int(task["station_rows"])
        expected_candidates = expected_point_count * min(2, station_rows)
        matching_csv = Path(task["matching_csv"])
        progress_json = Path(task["matching_progress_json"])
        qa_json = Path(task["matching_qa_json"])

        row_status = "ok"
        actual_rows = 0
        qa_candidate_rows = ""
        progress_status = ""

        if not matching_csv.exists():
            row_status = "issue"
            add_issue(issues, task, "missing_matching_csv", f"Missing {matching_csv}")
        if not progress_json.exists():
            row_status = "issue"
            add_issue(issues, task, "missing_progress_json", f"Missing {progress_json}")
        if not qa_json.exists():
            row_status = "issue"
            add_issue(issues, task, "missing_qa_json", f"Missing {qa_json}")

        progress_payload: Dict[str, object] = {}
        qa_payload: Dict[str, object] = {}
        if progress_json.exists():
            progress_payload = load_json(progress_json)
            progress_status = str(progress_payload.get("status", ""))
            if progress_status != "completed":
                row_status = "issue"
                add_issue(issues, task, "progress_not_completed", f"{progress_json} status={progress_status}")
        if qa_json.exists():
            qa_payload = load_json(qa_json)
            qa_candidate_rows = qa_payload.get("candidate_rows", "")

        if matching_csv.exists():
            actual_rows = count_csv_rows(matching_csv)
            if actual_rows != expected_candidates:
                row_status = "issue"
                add_issue(
                    issues,
                    task,
                    "candidate_row_count_mismatch",
                    f"Expected {expected_candidates} rows from {expected_point_count} origins and {station_rows} stations, found {actual_rows}.",
                )
            rows = read_matching_rows(matching_csv)
            validation_errors = validate_matching_rows(
                rows,
                expected_origin_rows=expected_point_count,
                station_count=station_rows,
                expected_points_table=str(Path(country_state["simpoints_csv"]).relative_to(REPO_ROOT)).replace("\\", "/"),
                expected_station_table=str(Path(task["stations_csv"]).relative_to(REPO_ROOT)).replace("\\", "/"),
            )
            if validation_errors:
                row_status = "issue"
                for detail in validation_errors:
                    add_issue(issues, task, "matching_validation_error", detail)

        summaries.append(
            {
                "country_code": country_code,
                "station_type": station_type,
                "scenario_subdir": variant_subdir,
                "expected_point_count": expected_point_count,
                "station_rows": station_rows,
                "expected_candidate_rows": expected_candidates,
                "actual_candidate_rows": actual_rows,
                "qa_candidate_rows": qa_candidate_rows,
                "progress_status": progress_status,
                "status": row_status,
                "matching_csv": str(matching_csv),
            }
        )

    write_csv(args.summary_csv, SUMMARY_FIELDS, summaries)
    write_csv(args.issues_csv, ISSUE_FIELDS, issues)

    qa_payload = {
        "schema_version": "1.0",
        "task_id": f"validate_mena_matching_integrity_{timestamp_utc().replace(':', '-')}",
        "stage": "nearest_matching_validation",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": timestamp_utc(),
        "input_files": [str(task["matching_csv"]) for task in task_rows],
        "output_files": [str(args.summary_csv), str(args.issues_csv)],
        "input_row_count": len(task_rows),
        "output_row_count": len(summaries),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": len(issues),
        "notes": [
            "Validation checks candidate row counts, per-origin candidate limits, source table lineage, and progress/QA completion state.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)

    if issues:
        raise SystemExit(f"Matching integrity validation failed with {len(issues)} issues.")


if __name__ == "__main__":
    main()
