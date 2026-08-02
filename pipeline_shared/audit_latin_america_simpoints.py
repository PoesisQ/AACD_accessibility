from __future__ import annotations

import csv
import json
import time
from pathlib import Path
from typing import Any, Dict, List

from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    utc_now,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Latin_America"
CONFIG_DIR = REGION_ROOT / "StationAcquisition" / "config"
SIMPOINT_ROOT = REGION_ROOT / "SimulatedPoints"
MANIFEST_PATH = SIMPOINT_ROOT / "latin_america_simpoints_manifest.csv"
PROGRESS_PATH = SIMPOINT_ROOT / "latin_america_simpoints_audit.progress.json"
QA_PATH = SIMPOINT_ROOT / "latin_america_simpoints_audit.qa.json"
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-24_latin-america-source-geocode-simpoints.md"
)
REQUIRED_COLUMNS = [
    "task_id",
    "country_name",
    "country_code",
    "origin_index",
    "origin_lon",
    "origin_lat",
    "origin_region_name",
    "origin_region_code",
    "origin_road_type",
    "road_km_reference",
    "source_pbf",
    "sample_domain_method",
]


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT).as_posix()


def write_progress(
    *,
    status: str,
    started_at: str,
    started_monotonic: float,
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    last_processed_id: str,
    errors: List[str],
) -> None:
    elapsed = max(0.0, time.monotonic() - started_monotonic)
    atomic_write_json(
        PROGRESS_PATH,
        {
            "schema_version": "1.0",
            "task_id": "latin_america_simpoints_independent_audit",
            "stage": "simulated_points_audit",
            "country_code": "MULTI",
            "region_group": "Latin_America",
            "station_type": "ALL",
            "status": status,
            "started_at_utc": started_at,
            "updated_at_utc": utc_now(),
            "input_files": [repo_rel(MANIFEST_PATH)],
            "output_files": [repo_rel(QA_PATH)] if status == "completed" else [],
            "total_items": total_items,
            "processed_items": processed_items,
            "success_count": success_count,
            "failure_count": failure_count,
            "skipped_count": 0,
            "last_processed_id": last_processed_id or None,
            "last_origin_index": None,
            "last_station_id": None,
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": (
                round(processed_items / elapsed * 60.0, 3) if elapsed else 0.0
            ),
            "estimated_remaining_sec": None,
            "checkpoint_files": [],
            "errors_tail": errors[-20:],
            "message": (
                "Independent CSV, schema, coordinate, count, and ADM0 audit."
            ),
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )


def audit() -> Dict[str, Any]:
    started_at = utc_now()
    started_monotonic = time.monotonic()
    errors: List[str] = []
    country_results: List[Dict[str, Any]] = []
    write_progress(
        status="running",
        started_at=started_at,
        started_monotonic=started_monotonic,
        total_items=33,
        processed_items=0,
        success_count=0,
        failure_count=0,
        last_processed_id="",
        errors=errors,
    )

    with MANIFEST_PATH.open("r", encoding="utf-8-sig", newline="") as handle:
        manifest_rows = list(csv.DictReader(handle))
    config = load_config(CONFIG_DIR)
    manifest_codes = [str(row.get("country_code", "")).strip() for row in manifest_rows]
    configured_codes = list(config.countries)
    if len(manifest_rows) != len(configured_codes):
        errors.append(
            "Manifest country count mismatch: expected {}, got {}.".format(
                len(configured_codes), len(manifest_rows)
            )
        )
    if set(manifest_codes) != set(configured_codes):
        errors.append("Manifest country set differs from configured country set.")

    total_rows = 0
    total_outside = 0
    total_invalid = 0
    total_duplicates = 0
    for position, row in enumerate(manifest_rows, start=1):
        code = str(row.get("country_code", "")).strip()
        country_errors: List[str] = []
        expected = int(row.get("point_count_final") or 0)
        output_path = (REPO_ROOT / str(row.get("output_path", ""))).resolve()
        qa_path = (REPO_ROOT / str(row.get("qa_path", ""))).resolve()
        if code not in config.countries:
            country_errors.append("Country is not present in countries.yaml.")
            boundary = None
        else:
            boundary = load_boundary(config.countries[code].boundary_path)
        if not output_path.is_file():
            country_errors.append("Missing simulated-point CSV.")
            csv_rows: List[Dict[str, str]] = []
            fieldnames: List[str] = []
        else:
            with output_path.open("r", encoding="utf-8-sig", newline="") as handle:
                reader = csv.DictReader(handle)
                fieldnames = list(reader.fieldnames or [])
                csv_rows = list(reader)
        missing = [column for column in REQUIRED_COLUMNS if column not in fieldnames]
        if missing:
            country_errors.append("Missing columns: {}.".format(", ".join(missing)))
        if "origin_lon" in fieldnames and "origin_lat" in fieldnames:
            if fieldnames.index("origin_lon") > fieldnames.index("origin_lat"):
                country_errors.append("origin_lon must precede origin_lat.")
        if len(csv_rows) != expected:
            country_errors.append(
                "CSV row count mismatch: expected {}, got {}.".format(
                    expected, len(csv_rows)
                )
            )

        invalid = 0
        outside = 0
        seen_indices = set()
        duplicate_indices = 0
        prepared = prep(boundary) if boundary is not None else None
        last_update = time.monotonic()
        for point_position, point_row in enumerate(csv_rows, start=1):
            try:
                lon = float(point_row["origin_lon"])
                lat = float(point_row["origin_lat"])
            except (KeyError, TypeError, ValueError):
                invalid += 1
                continue
            if not (-180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0):
                invalid += 1
                continue
            if prepared is not None and not prepared.covers(Point(lon, lat)):
                outside += 1
            origin_index = str(point_row.get("origin_index", ""))
            if origin_index in seen_indices:
                duplicate_indices += 1
            seen_indices.add(origin_index)
            if (
                point_position % 100 == 0
                or time.monotonic() - last_update >= 30.0
            ):
                write_progress(
                    status="running",
                    started_at=started_at,
                    started_monotonic=started_monotonic,
                    total_items=len(configured_codes),
                    processed_items=position - 1,
                    success_count=sum(
                        not result["errors"] for result in country_results
                    ),
                    failure_count=sum(
                        bool(result["errors"]) for result in country_results
                    ),
                    last_processed_id=code,
                    errors=errors + country_errors,
                )
                last_update = time.monotonic()

        if invalid:
            country_errors.append("{} invalid coordinate rows.".format(invalid))
        if outside:
            country_errors.append("{} points outside ADM0.".format(outside))
        if duplicate_indices:
            country_errors.append(
                "{} duplicate origin_index values.".format(duplicate_indices)
            )
        if len(seen_indices) != len(csv_rows):
            country_errors.append("origin_index is not unique for every row.")

        if not qa_path.is_file():
            country_errors.append("Missing country QA JSON.")
        else:
            with qa_path.open("r", encoding="utf-8") as handle:
                country_qa = json.load(handle)
            if int(country_qa.get("output_row_count", -1)) != len(csv_rows):
                country_errors.append("Country QA output_row_count is stale.")
            if int(country_qa.get("points_outside_boundary_count", -1)) != outside:
                country_errors.append("Country QA outside count is stale.")
            if country_qa.get("status") != "completed":
                country_errors.append("Country QA status is not completed.")

        errors.extend("{}: {}".format(code, item) for item in country_errors)
        total_rows += len(csv_rows)
        total_outside += outside
        total_invalid += invalid
        total_duplicates += duplicate_indices
        country_results.append(
            {
                "country_code": code,
                "expected_count": expected,
                "actual_count": len(csv_rows),
                "invalid_coordinate_count": invalid,
                "outside_boundary_count": outside,
                "duplicate_origin_index_count": duplicate_indices,
                "errors": country_errors,
            }
        )
        write_progress(
            status="running",
            started_at=started_at,
            started_monotonic=started_monotonic,
            total_items=len(configured_codes),
            processed_items=position,
            success_count=sum(not result["errors"] for result in country_results),
            failure_count=sum(bool(result["errors"]) for result in country_results),
            last_processed_id=code,
            errors=errors,
        )

    qa = {
        "schema_version": "1.0",
        "task_id": "latin_america_simpoints_independent_audit",
        "stage": "simulated_points_audit",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "ALL",
        "status": "completed" if not errors else "failed",
        "created_at_utc": utc_now(),
        "input_files": [
            repo_rel(MANIFEST_PATH),
            *[
                str(row.get("output_path", ""))
                for row in manifest_rows
                if row.get("output_path")
            ],
        ],
        "output_files": [repo_rel(QA_PATH)],
        "input_row_count": len(manifest_rows),
        "output_row_count": len(country_results),
        "required_columns_present": not any(
            "Missing columns" in error for error in errors
        ),
        "missing_required_columns": [],
        "invalid_coordinate_count": total_invalid,
        "duplicate_count": total_duplicates,
        "warning_count": 0,
        "error_count": len(errors),
        "completed_country_count": sum(
            not result["errors"] for result in country_results
        ),
        "total_simulated_point_count": total_rows,
        "outside_boundary_point_count": total_outside,
        "country_results": country_results,
        "errors": errors,
        "notes": [
            "This audit reloads each CSV and local ADM0 geometry independently of the generator QA."
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(QA_PATH, qa)
    write_progress(
        status=qa["status"],
        started_at=started_at,
        started_monotonic=started_monotonic,
        total_items=len(configured_codes),
        processed_items=len(country_results),
        success_count=sum(not result["errors"] for result in country_results),
        failure_count=sum(bool(result["errors"]) for result in country_results),
        last_processed_id=manifest_codes[-1] if manifest_codes else "",
        errors=errors,
    )
    return qa


def main() -> int:
    try:
        qa = audit()
    except Exception as exc:
        started_at = utc_now()
        atomic_write_json(
            PROGRESS_PATH,
            {
                "schema_version": "1.0",
                "task_id": "latin_america_simpoints_independent_audit",
                "stage": "simulated_points_audit",
                "country_code": "MULTI",
                "region_group": "Latin_America",
                "station_type": "ALL",
                "status": "failed",
                "started_at_utc": started_at,
                "updated_at_utc": started_at,
                "input_files": [repo_rel(MANIFEST_PATH)],
                "output_files": [],
                "total_items": 33,
                "processed_items": 0,
                "success_count": 0,
                "failure_count": 1,
                "skipped_count": 0,
                "last_processed_id": None,
                "last_origin_index": None,
                "last_station_id": None,
                "elapsed_sec": 0.0,
                "rate_per_min": 0.0,
                "estimated_remaining_sec": None,
                "checkpoint_files": [],
                "errors_tail": [str(exc)],
                "message": "Independent simulated-point audit failed.",
                "exec_plan_path": EXEC_PLAN_PATH,
            },
        )
        raise
    print(
        json.dumps(
            {
                "status": qa["status"],
                "countries": qa["output_row_count"],
                "points": qa["total_simulated_point_count"],
                "errors": qa["error_count"],
            },
            ensure_ascii=False,
        )
    )
    return 0 if qa["status"] == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
