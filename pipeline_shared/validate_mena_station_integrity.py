from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Dict, List, Tuple

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


REGION_GROUP = "MiddleEast_NorthAfrica"
LOG_DIR = REPO_ROOT / "Pipeline_shared" / "logs"
DEFAULT_OSM_COUNTS_CSV = LOG_DIR / "mena_osm_station_counts.csv"
DEFAULT_OSM_COUNTS_SUBSET_CSV = LOG_DIR / "mena_osm_station_counts_subset.csv"
DEFAULT_SUMMARY_CSV = LOG_DIR / "mena_station_integrity_summary.csv"
DEFAULT_ISSUES_CSV = LOG_DIR / "mena_station_integrity_issues.csv"
DEFAULT_QA_JSON = LOG_DIR / "mena_station_integrity.qa.json"

COUNTRY_NAMES = {
    "DZA": "Algeria",
    "LBY": "Libya",
    "MAR": "Morocco",
    "TUN": "Tunisia",
    "ESH": "Western Sahara",
    "BHR": "Bahrain",
    "EGY": "Egypt",
    "IRN": "Iran",
    "IRQ": "Iraq",
    "ISR": "Israel",
    "JOR": "Jordan",
    "KWT": "Kuwait",
    "LBN": "Lebanon",
    "OMN": "Oman",
    "PSE": "Palestine",
    "QAT": "Qatar",
    "SAU": "Saudi Arabia",
    "SYR": "Syria",
    "TUR": "Turkey",
    "ARE": "United Arab Emirates",
    "YEM": "Yemen",
}

STATION_TYPES = ("PTR", "EV", "CNG", "HYD")

SUMMARY_FIELDS = [
    "country_code",
    "country_name",
    "station_type",
    "expected_osm_rows",
    "actual_osm_rows",
    "merged_total_rows",
    "merged_osm_trace_rows",
    "status",
]

ISSUE_FIELDS = [
    "country_code",
    "country_name",
    "station_type",
    "issue_type",
    "detail",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate MENA station-source integrity between OSM count manifests, source files, and merged standardized tables.")
    parser.add_argument("--osm-counts-csv", type=Path, default=DEFAULT_OSM_COUNTS_CSV)
    parser.add_argument("--summary-csv", type=Path, default=DEFAULT_SUMMARY_CSV)
    parser.add_argument("--issues-csv", type=Path, default=DEFAULT_ISSUES_CSV)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA_JSON)
    return parser.parse_args()


def count_csv_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def count_merged_osm_trace_rows(path: Path) -> int:
    if not path.exists():
        return 0
    count = 0
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            source_name = str(row.get("source_name", ""))
            source_table = str(row.get("source_station_table", ""))
            if "OSM" in source_name.split(" | ") or source_table.startswith("OSM/"):
                count += 1
    return count


def load_expected_counts(path: Path) -> Dict[Tuple[str, str], int]:
    expected: Dict[Tuple[str, str], int] = {}
    candidate_paths = [path]
    if path == DEFAULT_OSM_COUNTS_CSV and DEFAULT_OSM_COUNTS_SUBSET_CSV.exists():
        candidate_paths.append(DEFAULT_OSM_COUNTS_SUBSET_CSV)
    for candidate_path in candidate_paths:
        if not candidate_path.exists():
            continue
        is_subset_manifest = candidate_path.name.endswith("_subset.csv")
        with candidate_path.open("r", newline="", encoding="utf-8-sig") as handle:
            for row in csv.DictReader(handle):
                country_code = str(row.get("country_code", "")).strip()
                station_type = str(row.get("station_type", "")).strip()
                if country_code not in COUNTRY_NAMES or station_type not in STATION_TYPES:
                    continue
                if is_subset_manifest:
                    try:
                        raw_rows = int(str(row.get("raw_rows", "0") or "0"))
                        deduped_rows = int(str(row.get("deduped_rows", "0") or "0"))
                    except ValueError:
                        raw_rows = 0
                        deduped_rows = 0
                    if raw_rows == 0 and deduped_rows == 0:
                        continue
                try:
                    expected[(country_code, station_type)] = int(str(row.get("deduped_rows", "0") or "0"))
                except ValueError:
                    expected[(country_code, station_type)] = 0
    return expected


def osm_path(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_osm_standardized.csv"


def merged_path(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"


def main() -> None:
    args = parse_args()
    expected_counts = load_expected_counts(args.osm_counts_csv)
    summary_rows: List[Dict[str, object]] = []
    issue_rows: List[Dict[str, object]] = []

    for country_code, country_name in COUNTRY_NAMES.items():
        for station_type in STATION_TYPES:
            expected_osm_rows = expected_counts.get((country_code, station_type), 0)
            actual_osm_rows = count_csv_rows(osm_path(country_code, station_type))
            merged_total_rows = count_csv_rows(merged_path(country_code, station_type))
            merged_osm_trace_rows = count_merged_osm_trace_rows(merged_path(country_code, station_type))

            status = "ok"
            if expected_osm_rows != actual_osm_rows:
                status = "osm_count_mismatch"
                issue_rows.append(
                    {
                        "country_code": country_code,
                        "country_name": country_name,
                        "station_type": station_type,
                        "issue_type": "osm_count_mismatch",
                        "detail": f"expected_osm_rows={expected_osm_rows}, actual_osm_rows={actual_osm_rows}, path={osm_path(country_code, station_type).relative_to(REPO_ROOT).as_posix()}",
                    }
                )
            elif actual_osm_rows > 0 and merged_osm_trace_rows == 0:
                status = "osm_missing_from_merged"
                issue_rows.append(
                    {
                        "country_code": country_code,
                        "country_name": country_name,
                        "station_type": station_type,
                        "issue_type": "osm_missing_from_merged",
                        "detail": f"actual_osm_rows={actual_osm_rows}, merged_total_rows={merged_total_rows}, merged_path={merged_path(country_code, station_type).relative_to(REPO_ROOT).as_posix()}",
                    }
                )

            summary_rows.append(
                {
                    "country_code": country_code,
                    "country_name": country_name,
                    "station_type": station_type,
                    "expected_osm_rows": expected_osm_rows,
                    "actual_osm_rows": actual_osm_rows,
                    "merged_total_rows": merged_total_rows,
                    "merged_osm_trace_rows": merged_osm_trace_rows,
                    "status": status,
                }
            )

    write_csv(args.summary_csv, SUMMARY_FIELDS, summary_rows)
    write_csv(args.issues_csv, ISSUE_FIELDS, issue_rows)
    atomic_write_json(
        args.qa_json,
        {
            "schema_version": "1.0",
            "task_id": f"mena_station_integrity_{timestamp_utc().replace(':', '-')}",
            "stage": "station_integrity_validation",
            "country_code": "MENA",
            "region_group": REGION_GROUP,
            "station_type": "PTR|EV|CNG|HYD",
            "created_at_utc": timestamp_utc(),
            "input_files": [str(args.osm_counts_csv)],
            "output_files": [str(args.summary_csv), str(args.issues_csv)],
            "input_row_count": len(expected_counts),
            "output_row_count": len(summary_rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": len(issue_rows),
            "error_count": 0,
            "notes": [
                "This validator compares the canonical OSM counts manifest against actual per-country OSM standardized files.",
                "It also checks whether OSM remains traceable in the final merged standardized table when OSM source rows exist.",
            ],
        },
    )


if __name__ == "__main__":
    main()
