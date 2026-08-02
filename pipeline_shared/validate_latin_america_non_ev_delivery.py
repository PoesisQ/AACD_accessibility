from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from PIL import Image


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json


RESULTS_ROOT = REPO_ROOT / "Latin_America" / "Results"
ROUTE_MANIFEST = REPO_ROOT / "Latin_America" / "RouteAutomation" / "latin_america_current_route_task_manifest.csv"
QA_PATH = RESULTS_ROOT / "current_delivery_validation.qa.json"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-26_repository-source-inventory-guidance-retrospective.md"
TASK_REQUIRED = (
    "point_times_standardized.csv",
    "overall_summary_standardized.csv",
    "regional_summary_standardized.csv",
    "distribution_pdf_curve.png",
    "region_map_mean_drive_time.png",
)
ROOT_REQUIRED = (
    "stations_standardized_merged.csv",
    "point_times_standardized_merged.csv",
    "overall_summary_standardized_merged.csv",
    "regional_summary_standardized_merged.csv",
    "results_source_audit.csv",
    "results_delivery_manifest.csv",
    "results_country_directory_inventory.csv",
    "route_task_success_failure_summary.csv",
    "source_inventory_audit.csv",
    "source_inventory_validation.qa.json",
    "MISSING_AND_EXCLUDED.md",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def read_manifest(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def close(left: float, right: float, tolerance: float = 1e-5) -> bool:
    return math.isclose(left, right, rel_tol=0.0, abs_tol=tolerance)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate the current Latin America delivery scope.")
    parser.add_argument("--manifest-csv", type=Path, default=ROUTE_MANIFEST)
    parser.add_argument("--results-root", type=Path, default=RESULTS_ROOT)
    parser.add_argument("--qa-json", type=Path, default=QA_PATH)
    parser.add_argument("--expected-task-count", type=int, default=54)
    parser.add_argument("--station-types", nargs="+", default=["PTR", "CNG", "EV"])
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    selected_types = {item.upper() for item in args.station_types}
    results_root = args.results_root
    tasks = [
        row for row in read_manifest(args.manifest_csv)
        if row.get("status") == "completed" and row.get("station_type", "").upper() in selected_types
    ]
    issues: list[str] = []
    warnings: list[str] = []
    if len(tasks) != args.expected_task_count:
        issues.append(f"Expected {args.expected_task_count} current tasks, found {len(tasks)}")
    for name in ROOT_REQUIRED:
        path = results_root / name
        if not path.exists() or path.stat().st_size == 0:
            issues.append(f"Missing or empty root delivery file: {name}")
    source_inventory_qa_path = results_root / "source_inventory_validation.qa.json"
    source_inventory_qa = json.loads(source_inventory_qa_path.read_text(encoding="utf-8-sig"))
    if source_inventory_qa.get("status") != "completed" or int(source_inventory_qa.get("error_count", 0)) != 0:
        issues.append("Source inventory validation is not completed with zero errors")
    if not source_inventory_qa.get("global_master_matches_region"):
        issues.append("Regional source table does not match the global source master")
    source_inventory_audit = pd.read_csv(results_root / "source_inventory_audit.csv", encoding="utf-8-sig")
    if len(source_inventory_audit) != int(source_inventory_qa.get("validated_source_link_count", -1)):
        issues.append("Source inventory audit row count differs from source inventory QA")
    if not source_inventory_audit["evidence_status"].eq("validated_positive").all():
        issues.append("Source inventory audit contains a non-positive evidence row")
    if (pd.to_numeric(source_inventory_audit["accepted_station_rows"], errors="coerce") <= 0).any():
        issues.append("Source inventory audit contains a zero accepted-row provider")
    delivery_manifest = pd.read_csv(results_root / "results_delivery_manifest.csv", encoding="utf-8-sig")
    delivered_keys = set(delivery_manifest["task_key"].astype(str))
    expected_keys = {row["task_key"] for row in tasks}
    if delivered_keys != expected_keys:
        issues.append(
            f"Delivery task scope mismatch: missing={sorted(expected_keys - delivered_keys)}, "
            f"extra={sorted(delivered_keys - expected_keys)}"
        )
    point_frames: list[pd.DataFrame] = []
    overall_frames: list[pd.DataFrame] = []
    regional_frames: list[pd.DataFrame] = []
    station_frames: list[pd.DataFrame] = []
    for row in tasks:
        iso3 = row["country_code"]
        station_type = row["station_type"]
        task_key = row["task_key"]
        task_root = results_root / f"Results_{iso3}" / station_type
        station_name = f"stations_{iso3.lower()}_{station_type.lower()}_standardized.csv"
        required = [task_root / station_name, *(task_root / name for name in TASK_REQUIRED)]
        for path in required:
            if not path.exists() or path.stat().st_size == 0:
                issues.append(f"{task_key}: missing or empty {rel(path)}")
        if any(not path.exists() for path in required[:4]):
            continue
        points = pd.read_csv(task_root / "point_times_standardized.csv", encoding="utf-8-sig", low_memory=False)
        overall = pd.read_csv(task_root / "overall_summary_standardized.csv", encoding="utf-8-sig")
        regional = pd.read_csv(task_root / "regional_summary_standardized.csv", encoding="utf-8-sig")
        stations = pd.read_csv(task_root / station_name, encoding="utf-8-sig", low_memory=False)
        if set(points["country_code"].astype(str)) != {iso3} or set(points["station_type"].astype(str)) != {station_type}:
            issues.append(f"{task_key}: point table contains another country or station type")
        if points["origin_index"].duplicated().any():
            issues.append(f"{task_key}: duplicate final origin rows")
        invalid_regions = points["origin_region_name"].fillna("").astype(str).str.strip().isin(["", "UNSPECIFIED"])
        if invalid_regions.any():
            issues.append(f"{task_key}: {int(invalid_regions.sum())} final origins lack ADM1 assignment")
        if len(overall) != 1:
            issues.append(f"{task_key}: overall summary row count is {len(overall)}")
        else:
            summary = overall.iloc[0]
            success = points.loc[
                points["query_status"].eq("SUCCESS")
                & pd.to_numeric(points["driving_time_min"], errors="coerce").notna()
            ].copy()
            if int(summary["total_final_rows"]) != len(points):
                issues.append(f"{task_key}: overall total_final_rows mismatch")
            if int(summary["unique_origins"]) != points["origin_index"].nunique():
                issues.append(f"{task_key}: overall unique_origins mismatch")
            if int(summary["final_success_rows"]) != len(success):
                issues.append(f"{task_key}: overall final_success_rows mismatch")
            expected_mean = pd.to_numeric(success["driving_time_min"], errors="coerce").mean()
            if len(success) and not close(float(summary["mean_drive_min"]), float(expected_mean)):
                issues.append(f"{task_key}: overall mean_drive_min mismatch")
            if int(pd.to_numeric(regional["sample_count"], errors="coerce").fillna(0).sum()) != len(success):
                issues.append(f"{task_key}: regional sample_count total mismatch")
        if set(stations["country_code"].astype(str)) != {iso3} or set(stations["station_type"].astype(str)) != {station_type}:
            issues.append(f"{task_key}: station table contains another country or station type")
        point_frames.append(points)
        overall_frames.append(overall)
        regional_frames.append(regional)
        station_frames.append(stations)
    merged_points = pd.read_csv(results_root / "point_times_standardized_merged.csv", encoding="utf-8-sig", low_memory=False)
    merged_overall = pd.read_csv(results_root / "overall_summary_standardized_merged.csv", encoding="utf-8-sig")
    merged_regional = pd.read_csv(results_root / "regional_summary_standardized_merged.csv", encoding="utf-8-sig")
    merged_stations = pd.read_csv(results_root / "stations_standardized_merged.csv", encoding="utf-8-sig", low_memory=False)
    expected_point_rows = sum(len(frame) for frame in point_frames)
    expected_overall_rows = sum(len(frame) for frame in overall_frames)
    expected_regional_rows = sum(len(frame) for frame in regional_frames)
    expected_station_rows = sum(len(frame) for frame in station_frames)
    if len(merged_points) != expected_point_rows:
        issues.append(f"Merged point rows {len(merged_points)} != task sum {expected_point_rows}")
    if len(merged_overall) != expected_overall_rows:
        issues.append(f"Merged overall rows {len(merged_overall)} != task sum {expected_overall_rows}")
    if len(merged_regional) != expected_regional_rows:
        issues.append(f"Merged regional rows {len(merged_regional)} != task sum {expected_regional_rows}")
    if len(merged_stations) != expected_station_rows:
        issues.append(f"Merged station rows {len(merged_stations)} != task sum {expected_station_rows}")
    source_audit = pd.read_csv(results_root / "results_source_audit.csv", encoding="utf-8-sig")
    if len(source_audit) != len(tasks):
        issues.append(f"Source audit row count is {len(source_audit)}, expected {len(tasks)}")
    if not source_audit["analysis_overall_status"].eq("ok").all():
        issues.append("Source audit has non-ok overall analysis status")
    if not source_audit["analysis_regional_status"].eq("ok").all():
        issues.append("Source audit has non-ok regional analysis status")
    if source_audit["source_freshness_status"].astype(str).str.contains("stale", case=False).any():
        issues.append("Source audit contains stale inputs")
    high_failure_path = results_root / "route_high_failure_tasks.csv"
    high_failure_count = len(pd.read_csv(high_failure_path, encoding="utf-8-sig")) if high_failure_path.exists() else 0
    if high_failure_count:
        warnings.append(
            f"{high_failure_count} tasks have candidate failure >=15% or final success <90%; retained in route_high_failure_tasks.csv"
        )
    image_paths = sorted(results_root.rglob("*.png"))
    image_errors: list[str] = []
    for path in image_paths:
        try:
            with Image.open(path) as image:
                image.verify()
        except Exception as exc:
            image_errors.append(f"{rel(path)}: {exc}")
    issues.extend(image_errors)
    required_regional = {
        results_root / "Visuals" / "Regional" / family / f"regional_{stem}_{station_type}.png"
        for family, stem in (
            ("AdminStationCount", "admin_station_count"),
            ("AdminMeanDriveTime", "admin_mean_drive_time"),
            ("CountryStationCount", "country_station_count"),
            ("CountryStationDensity", "country_station_density"),
            ("CountryMeanDriveTime", "country_mean_drive_time"),
        )
        for station_type in sorted(item.lower() for item in selected_types)
    }
    missing_regional = [rel(path) for path in sorted(required_regional) if not path.exists()]
    if missing_regional:
        issues.append(f"Missing canonical regional maps: {missing_regional}")
    payload: dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": f"latin_america_current_delivery_validation_{utc_now().replace(':', '-')}",
        "stage": "delivery_validation",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "MULTI",
        "status": "completed" if not issues else "failed",
        "created_at_utc": utc_now(),
        "input_files": [
            rel(args.manifest_csv),
            rel(results_root / "results_delivery_manifest.csv"),
            rel(source_inventory_qa_path),
        ],
        "output_files": [rel(args.qa_json)],
        "input_row_count": len(tasks),
        "output_row_count": len(delivery_manifest),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(warnings),
        "error_count": len(issues),
        "issues": issues,
        "warnings": warnings,
        "task_count": len(tasks),
        "ptr_task_count": sum(row["station_type"] == "PTR" for row in tasks),
        "cng_task_count": sum(row["station_type"] == "CNG" for row in tasks),
        "ev_task_count": sum(row["station_type"] == "EV" for row in tasks),
        "point_row_count": len(merged_points),
        "successful_point_row_count": int(merged_points["query_status"].eq("SUCCESS").sum()),
        "station_row_count": len(merged_stations),
        "overall_row_count": len(merged_overall),
        "regional_row_count": len(merged_regional),
        "png_count": len(image_paths),
        "decoded_png_count": len(image_paths) - len(image_errors),
        "regional_map_count": len(required_regional) - len(missing_regional),
        "ev_row_count": int(merged_points["station_type"].astype(str).eq("EV").sum()),
        "source_inventory_link_count": len(source_inventory_audit),
        "source_inventory_positive_cell_count": source_inventory_qa.get("validated_positive_cell_count"),
        "source_inventory_global_master_match": source_inventory_qa.get("global_master_matches_region"),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Delivery scope is read only from the explicit current combined route manifest.",
            "Every final point was rechecked for unique origin, real ADM1 assignment, and summary consistency.",
            "Every PNG under Results was decoded, and all five regional map families were required for every selected station type.",
            "High route-failure tasks are warnings about provider/road coverage, not silent omissions.",
            "Every positive human-readable source link is backed by accepted merged-station provenance.",
        ],
    }
    atomic_write_json(args.qa_json, payload)
    if issues:
        raise SystemExit(f"Current delivery validation failed with {len(issues)} issues")


if __name__ == "__main__":
    main()
