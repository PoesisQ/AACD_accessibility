"""Audit map, station-location, and visual assets for an explicit regional scope."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from geospatial_asset_utils import (
    backup_generated_file, read_csv_rows, repo_relative, scope_rows, source_table_paths, timestamp_utc,
    valid_coordinate, write_csv_resilient, write_json_resilient, write_text_resilient,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LOG_DIR = REPO_ROOT / "pipeline_shared" / "logs"
FIELDS = (
    "country_code", "country_name", "station_type", "country_dir_exists", "adm0_boundary_path", "adm0_feature_count",
    "adm0_metadata_path", "adm1_boundary_path", "adm1_feature_count", "adm1_metadata_path", "map_asset_manifest_path",
    "boundary_status", "boundary_notes", "station_table_path", "station_rows", "coordinate_rows", "invalid_coordinate_rows",
    "pending_geocode_path", "pending_geocode_rows", "source_standardized_table_count", "source_standardized_rows",
    "dedup_audit_path", "station_location_manifest_path", "legacy_station_root_source_file_count", "station_status",
    "country_distribution_curve_path", "country_mean_map_path", "country_station_count_map_path", "legacy_median_map_path",
    "legacy_max_map_path", "visual_status", "notes",
)


def find_asset(directory: Path, level: str, metadata: bool = False) -> Optional[Path]:
    suffix = "*.json" if metadata else "*.geojson"
    candidates = sorted(path for path in directory.glob(suffix) if level in path.name.lower() and ("metadata" in path.name.lower()) == metadata)
    return candidates[0] if candidates else None


def geojson_features(path: Optional[Path]) -> int:
    if not path:
        return 0
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, UnicodeDecodeError):
        return 0
    return len(payload.get("features", [])) if isinstance(payload, dict) else 0


def csv_count(path: Path) -> int:
    return len(read_csv_rows(path))


def coordinate_stats(path: Path) -> Tuple[int, int, int]:
    rows = read_csv_rows(path)
    valid = sum(1 for row in rows if valid_coordinate(row))
    invalid = sum(1 for row in rows if str(row.get("station_lon", "")).strip() or str(row.get("station_lat", "")).strip()) - valid
    return len(rows), valid, invalid


def nonempty(path: Path) -> Optional[Path]:
    return path if path.exists() and path.is_file() and path.stat().st_size > 0 else None


def asset_row(region_root: Path, task: Dict[str, str]) -> Dict[str, object]:
    country_code, station_type = task["country_code"], task["station_type"]
    country_root = region_root / country_code
    lower_iso, lower_type = country_code.lower(), station_type.lower()
    basemap = country_root / "MapData" / "Basemap"
    district = country_root / "MapData" / "DistrictEdge"
    adm0, adm1 = find_asset(basemap, "adm0"), find_asset(district, "adm1")
    exception = str(task.get("boundary_exception_status", "")).strip()
    boundary_notes = str(task.get("boundary_notes", "")).strip()
    boundary_status = "documented_exception" if exception else ("ok" if adm0 and adm1 else "missing_boundary")
    station_dir = country_root / station_type / "Stations"
    station_table = station_dir / f"stations_{lower_iso}_{lower_type}_standardized.csv"
    pending = station_dir / f"stations_{lower_iso}_{lower_type}_address_only_pending_geocode.csv"
    dedup = station_dir / "stations_dedup_audit.csv"
    location_manifest = station_dir / "stations_location_manifest.csv"
    station_rows, coordinate_rows, invalid_rows = coordinate_stats(station_table)
    source_paths = source_table_paths(station_dir, country_code, station_type)
    legacy_files = [path for path in station_dir.iterdir() if path.is_file() and path.suffix.lower() in {".csv", ".json", ".html", ".xlsx", ".xls", ".shp"}
                    and path.name not in {station_table.name, pending.name, dedup.name, location_manifest.name}
                    and not path.name.startswith(f"stations_{lower_iso}_{lower_type}_")] if station_dir.exists() else []
    if not station_table.exists():
        station_status = "missing_standardized_table"
    elif station_rows and not coordinate_rows:
        station_status = "no_coordinate_rows"
    elif invalid_rows:
        station_status = "invalid_coordinate_rows_present"
    elif not location_manifest.exists():
        station_status = "location_manifest_pending"
    else:
        station_status = "ok"
    visuals = region_root / "Results" / "Visuals" / "Countries" / country_code
    distribution = nonempty(visuals / station_type / "distribution_pdf_curve.png")
    mean_map = nonempty(visuals / station_type / "region_map_mean_drive_time.png")
    count_map = nonempty(visuals / "StationCount" / f"station_count_distribution_{lower_type}.png")
    median_map = nonempty(visuals / station_type / "region_map_median_drive_time.png")
    max_map = nonempty(visuals / station_type / "region_map_max_drive_time.png")
    visual_status = "canonical_complete" if distribution and mean_map and count_map else "canonical_incomplete_or_not_run"
    notes = []
    if boundary_notes:
        notes.append(boundary_notes)
    if legacy_files:
        notes.append(f"legacy_station_root_source_files={len(legacy_files)}")
    if median_map or max_map:
        notes.append("legacy_median_or_max_visual_present")
    return {
        "country_code": country_code, "country_name": str(task.get("country_name", "")).strip() or country_code,
        "station_type": station_type, "country_dir_exists": country_root.exists(),
        "adm0_boundary_path": repo_relative(adm0, REPO_ROOT) if adm0 else "", "adm0_feature_count": geojson_features(adm0),
        "adm0_metadata_path": repo_relative(find_asset(basemap, "adm0", True), REPO_ROOT) if find_asset(basemap, "adm0", True) else "",
        "adm1_boundary_path": repo_relative(adm1, REPO_ROOT) if adm1 else "", "adm1_feature_count": geojson_features(adm1),
        "adm1_metadata_path": repo_relative(find_asset(district, "adm1", True), REPO_ROOT) if find_asset(district, "adm1", True) else "",
        "map_asset_manifest_path": repo_relative(country_root / "MapData" / "map_asset_manifest.json", REPO_ROOT) if (country_root / "MapData" / "map_asset_manifest.json").exists() else "",
        "boundary_status": boundary_status, "boundary_notes": boundary_notes,
        "station_table_path": repo_relative(station_table, REPO_ROOT) if station_table.exists() else "", "station_rows": station_rows,
        "coordinate_rows": coordinate_rows, "invalid_coordinate_rows": invalid_rows,
        "pending_geocode_path": repo_relative(pending, REPO_ROOT) if pending.exists() else "", "pending_geocode_rows": csv_count(pending),
        "source_standardized_table_count": len(source_paths), "source_standardized_rows": sum(csv_count(path) for path in source_paths),
        "dedup_audit_path": repo_relative(dedup, REPO_ROOT) if dedup.exists() else "",
        "station_location_manifest_path": repo_relative(location_manifest, REPO_ROOT) if location_manifest.exists() else "",
        "legacy_station_root_source_file_count": len(legacy_files), "station_status": station_status,
        "country_distribution_curve_path": repo_relative(distribution, REPO_ROOT) if distribution else "",
        "country_mean_map_path": repo_relative(mean_map, REPO_ROOT) if mean_map else "",
        "country_station_count_map_path": repo_relative(count_map, REPO_ROOT) if count_map else "",
        "legacy_median_map_path": repo_relative(median_map, REPO_ROOT) if median_map else "",
        "legacy_max_map_path": repo_relative(max_map, REPO_ROOT) if max_map else "", "visual_status": visual_status,
        "notes": " | ".join(notes),
    }


def markdown(rows: Sequence[Dict[str, object]], inventory_path: Path) -> str:
    exceptions = sorted({str(row["country_code"]) for row in rows if row["boundary_status"] == "documented_exception"})
    missing = sorted({str(row["country_code"]) for row in rows if row["boundary_status"] == "missing_boundary"})
    incomplete = sum(1 for row in rows if row["visual_status"] != "canonical_complete")
    return "\n".join([
        "# Geospatial Assets: Missing and Legacy Status", "",
        "This generated report is derived from an explicit scope manifest and does not modify raw or canonical data.", "",
        f"Inventory: `{repo_relative(inventory_path, REPO_ROOT)}`", f"Country/type rows: `{len(rows)}`.", "",
        "## Boundary Coverage", "", f"- Missing non-exception ADM0/ADM1 assets: `{', '.join(missing) if missing else 'none'}`",
        f"- Documented boundary exceptions: `{', '.join(exceptions) if exceptions else 'none'}`", "",
        "## Station And Visual Coverage", "", f"- Missing merged standardized station tables: `{sum(1 for row in rows if row['station_status'] == 'missing_standardized_table')}`",
        f"- Country/type rows without a station-location manifest: `{sum(1 for row in rows if not row['station_location_manifest_path'])}`",
        f"- Country/type rows without all three canonical country visual outputs: `{incomplete}`", "",
        "## Follow-up Rules", "", "- Correct a missing boundary by adding a selected ADM0/ADM1 pair and metadata, then rerun this audit from the same explicit scope manifest.",
        "- Create or refresh station-location manifests only in a separately approved station-standardization run.",
        "- Archive legacy visuals only through an approved cleanup task; do not delete them automatically.", "",
    ])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Audit geospatial assets from an explicit country/type scope manifest.")
    parser.add_argument("--region-root", type=Path, required=True)
    parser.add_argument("--scope-manifest", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--write", action="store_true", help="Write inventory/report. Without this flag the command is a dry run.")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_LOG_DIR / "geospatial_asset_audit.progress.json")
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_LOG_DIR / "geospatial_asset_audit.qa.json")
    parser.add_argument("--exec-plan-path", default="")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    scope = scope_rows(args.scope_manifest)
    output_dir = args.output_dir or args.region_root / "GeospatialAssets"
    inventory_path, report_path = output_dir / "geospatial_asset_inventory.csv", output_dir / "MISSING_AND_LEGACY.md"
    started = time.time()
    plan_path = str(args.exec_plan_path).replace("\\", "/") if args.exec_plan_path else ""
    progress: Dict[str, object] = {"schema_version": "1.0", "task_id": f"geospatial_asset_audit_{timestamp_utc().replace(':', '-')}",
        "stage": "geospatial_asset_audit", "country_code": "MULTI", "region_group": args.region_root.name, "station_type": "MULTI",
        "status": "running", "started_at_utc": timestamp_utc(), "updated_at_utc": timestamp_utc(),
        "input_files": [repo_relative(args.region_root, REPO_ROOT), repo_relative(args.scope_manifest, REPO_ROOT)], "output_files": [],
        "total_items": len(scope), "processed_items": 0, "success_count": 0, "failure_count": 0, "skipped_count": 0,
        "last_processed_id": "", "last_origin_index": None, "last_station_id": "", "elapsed_sec": 0.0, "rate_per_min": 0.0,
        "estimated_remaining_sec": None, "checkpoint_files": [], "errors_tail": [], "message": "Starting geospatial asset audit dry run.",
        "dry_run": not args.write, "exec_plan_path": plan_path}
    write_json_resilient(args.progress_json, progress)
    rows: List[Dict[str, object]] = []
    for task in scope:
        try:
            rows.append(asset_row(args.region_root, task))
            progress["success_count"] += 1
        except (OSError, ValueError, UnicodeDecodeError) as exc:
            progress["failure_count"] += 1
            progress["errors_tail"].append(f"{task['country_code']}_{task['station_type']}: {exc}")
        progress["processed_items"] += 1
        progress["last_processed_id"] = f"{task['country_code']}_{task['station_type']}"
        progress["updated_at_utc"] = timestamp_utc()
        progress["elapsed_sec"] = round(time.time() - started, 2)
        progress["rate_per_min"] = round(progress["processed_items"] / max(progress["elapsed_sec"], 0.001) * 60.0, 3)
        write_json_resilient(args.progress_json, progress)
    if args.write:
        backup_generated_file(inventory_path, args.overwrite)
        backup_generated_file(report_path, args.overwrite)
        actual_inventory = write_csv_resilient(inventory_path, FIELDS, rows)
        actual_report = write_text_resilient(report_path, markdown(rows, actual_inventory))
        progress["output_files"] = [repo_relative(actual_inventory, REPO_ROOT), repo_relative(actual_report, REPO_ROOT)]
    else:
        progress["output_files"] = [repo_relative(inventory_path, REPO_ROOT), repo_relative(report_path, REPO_ROOT)]
    qa = {"schema_version": "1.0", "task_id": progress["task_id"], "stage": "geospatial_asset_audit", "country_code": "MULTI",
          "region_group": args.region_root.name, "station_type": "MULTI", "created_at_utc": timestamp_utc(), "input_files": progress["input_files"],
          "output_files": progress["output_files"], "input_row_count": len(rows), "output_row_count": len(rows), "required_columns_present": True,
          "missing_required_columns": [], "invalid_coordinate_count": sum(int(row["invalid_coordinate_rows"]) for row in rows), "duplicate_count": 0,
          "warning_count": sum(1 for row in rows if row["boundary_status"] != "ok" or row["station_status"] != "ok" or row["visual_status"] != "canonical_complete"),
          "error_count": progress["failure_count"], "dry_run": not args.write, "notes": ["No regional inventory/report was written because this was a dry run."] if not args.write else ["Audit does not modify raw, station, boundary, or visual files."],
          "exec_plan_path": plan_path}
    qa_path = write_json_resilient(args.qa_json, qa)
    progress.update({"status": "completed" if not progress["failure_count"] else "failed", "updated_at_utc": timestamp_utc(), "elapsed_sec": round(time.time() - started, 2),
                     "output_files": progress["output_files"] + [repo_relative(qa_path, REPO_ROOT)], "message": "Completed geospatial asset audit."})
    write_json_resilient(args.progress_json, progress)
    print(f"{'Planned' if not args.write else 'Wrote'} geospatial inventory for {len(rows)} scope rows; failures={progress['failure_count']}.")
    return 0 if not progress["failure_count"] else 1


if __name__ == "__main__":
    sys.exit(main())
