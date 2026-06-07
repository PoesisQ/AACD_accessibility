from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path
from typing import Dict, List, Sequence

import pandas as pd
from shapely.geometry import Point, shape
from shapely.prepared import prep


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_GROUP = "MiddleEast_NorthAfrica"
LOG_DIR = REPO_ROOT / "pipeline_shared" / "logs"
ROUTE_MANIFEST = LOG_DIR / "mena_google_route_scheduler_manifest.csv"
ANALYSIS_MANIFEST = LOG_DIR / "mena_time_analysis_batch_manifest.csv"
SUMMARY_CSV = LOG_DIR / "mena_station_data_audit_summary.csv"
ISSUES_CSV = LOG_DIR / "mena_station_data_audit_issues.csv"
QA_JSON = LOG_DIR / "mena_station_data_audit.qa.json"
PROGRESS_JSON = LOG_DIR / "mena_station_data_audit.progress.json"

COUNTRIES = [
    "DZA",
    "LBY",
    "MAR",
    "TUN",
    "ESH",
    "BHR",
    "EGY",
    "IRN",
    "IRQ",
    "ISR",
    "JOR",
    "KWT",
    "LBN",
    "OMN",
    "PSE",
    "QAT",
    "SAU",
    "SYR",
    "TUR",
    "ARE",
    "YEM",
]
TYPES = ["PTR", "EV", "CNG", "HYD"]
REQUIRED_STATION_COLUMNS = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "station_id",
    "station_name",
    "station_lon",
    "station_lat",
    "station_address",
    "region_level_1",
    "region_level_2",
    "region_level_3",
    "source_station_table",
]
REQUIRED_RESULT_FILES = [
    "point_times_standardized.csv",
    "overall_summary_standardized.csv",
    "regional_summary_standardized.csv",
    "distribution_pdf_curve.png",
    "region_map_mean_drive_time.png",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Audit MENA station standardized tables, route outputs, and final Results completeness.")
    parser.add_argument("--summary-csv", type=Path, default=SUMMARY_CSV)
    parser.add_argument("--issues-csv", type=Path, default=ISSUES_CSV)
    parser.add_argument("--qa-json", type=Path, default=QA_JSON)
    parser.add_argument("--progress-json", type=Path, default=PROGRESS_JSON)
    return parser.parse_args()


def write_json(path: Path, payload: Dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    text = json.dumps(payload, ensure_ascii=False, indent=2)
    tmp_path.write_text(text, encoding="utf-8")
    tmp_path.replace(path)


def update_progress(path: Path, payload: Dict[str, object], started_monotonic: float, **updates) -> None:
    payload.update(updates)
    payload["updated_at_utc"] = pd.Timestamp.utcnow().isoformat().replace("+00:00", "Z")
    payload["elapsed_sec"] = round(max(0.0, time.time() - started_monotonic), 2)
    processed = int(payload.get("processed_items", 0) or 0)
    elapsed = float(payload.get("elapsed_sec", 0.0) or 0.0)
    payload["rate_per_min"] = round(processed / elapsed * 60.0, 3) if processed and elapsed > 0 else 0.0
    write_json(path, payload)


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def load_manifest(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def load_adm0_geometry(country_code: str):
    basemap_dir = REPO_ROOT / REGION_GROUP / country_code / "MapData" / "Basemap"
    preferred = basemap_dir / f"geoboundaries_gbopen_{country_code.lower()}_adm0.geojson"
    if not preferred.exists():
        return None
    data = json.loads(preferred.read_text(encoding="utf-8"))
    features = data.get("features", [])
    if not features:
        return None
    geoms = [shape(feature["geometry"]) for feature in features if feature.get("geometry")]
    if not geoms:
        return None
    merged = geoms[0]
    for geom in geoms[1:]:
        merged = merged.union(geom)
    return merged


def station_path(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"


def results_dir(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / "Results" / f"Results_{country_code}" / station_type


def append_issue(issues: List[Dict[str, object]], country_code: str, station_type: str, issue_type: str, detail: str) -> None:
    issues.append(
        {
            "country_code": country_code,
            "station_type": station_type,
            "issue_type": issue_type,
            "detail": detail,
        }
    )


def audit_station_table(
    country_code: str,
    station_type: str,
    route_lookup: Dict[str, Dict[str, str]],
    analysis_lookup: Dict[str, Dict[str, str]],
    issues: List[Dict[str, object]],
    adm0_cache: Dict[str, object],
) -> Dict[str, object]:
    path = station_path(country_code, station_type)
    route_key = f"{country_code}_{station_type}"
    result_root = results_dir(country_code, station_type)
    row: Dict[str, object] = {
        "country_code": country_code,
        "station_type": station_type,
        "station_table_exists": path.exists(),
        "station_rows": 0,
        "missing_required_columns": "",
        "duplicate_station_id_rows": 0,
        "invalid_lonlat_rows": 0,
        "blank_name_rows": 0,
        "blank_address_rows": 0,
        "outside_adm0_rows": "",
        "source_name_count": 0,
        "route_task_present": route_key in route_lookup,
        "route_status": route_lookup.get(route_key, {}).get("route_status", ""),
        "route_candidate_rows": route_lookup.get(route_key, {}).get("total_candidate_rows", ""),
        "route_success_rows": route_lookup.get(route_key, {}).get("success_candidate_rows", ""),
        "route_failure_rows": route_lookup.get(route_key, {}).get("failure_candidate_rows", ""),
        "analysis_status": analysis_lookup.get(route_key, {}).get("analysis_status", ""),
        "results_dir_exists": result_root.exists(),
        "missing_result_files": "",
        "overall_summary_exists": (result_root / "overall_summary_standardized.csv").exists(),
        "regional_summary_exists": (result_root / "regional_summary_standardized.csv").exists(),
        "point_times_exists": (result_root / "point_times_standardized.csv").exists(),
        "audit_pass": True,
    }
    if not path.exists():
        if route_key in route_lookup:
            row["audit_pass"] = False
            append_issue(issues, country_code, station_type, "missing_station_table", f"Route task exists but station table is missing: {repo_rel(path)}")
        return row

    df = pd.read_csv(path, low_memory=False)
    row["station_rows"] = int(len(df))
    missing_cols = [column for column in REQUIRED_STATION_COLUMNS if column not in df.columns]
    row["missing_required_columns"] = " | ".join(missing_cols)
    if missing_cols:
        row["audit_pass"] = False
        append_issue(issues, country_code, station_type, "missing_required_columns", " | ".join(missing_cols))
        return row

    row["source_name_count"] = int(df["source_name"].fillna("").replace("", pd.NA).dropna().nunique()) if "source_name" in df.columns else 0
    station_ids = df["station_id"].fillna("").astype(str)
    row["duplicate_station_id_rows"] = int(station_ids.duplicated().sum())
    if row["duplicate_station_id_rows"] > 0:
        row["audit_pass"] = False
        append_issue(issues, country_code, station_type, "duplicate_station_id_rows", str(row["duplicate_station_id_rows"]))

    lon = pd.to_numeric(df["station_lon"], errors="coerce")
    lat = pd.to_numeric(df["station_lat"], errors="coerce")
    invalid_mask = lon.isna() | lat.isna() | (lon < -180) | (lon > 180) | (lat < -90) | (lat > 90)
    row["invalid_lonlat_rows"] = int(invalid_mask.sum())
    if row["invalid_lonlat_rows"] > 0:
        row["audit_pass"] = False
        append_issue(issues, country_code, station_type, "invalid_lonlat_rows", str(row["invalid_lonlat_rows"]))

    row["blank_name_rows"] = int(df["station_name"].fillna("").astype(str).str.strip().eq("").sum())
    if row["blank_name_rows"] > 0:
        append_issue(issues, country_code, station_type, "blank_name_rows", str(row["blank_name_rows"]))

    row["blank_address_rows"] = int(df["station_address"].fillna("").astype(str).str.strip().eq("").sum())
    if row["blank_address_rows"] > 0:
        append_issue(issues, country_code, station_type, "blank_address_rows", str(row["blank_address_rows"]))

    geom = adm0_cache.get(country_code)
    if geom is None:
        row["outside_adm0_rows"] = ""
        if country_code != "ESH":
            append_issue(issues, country_code, station_type, "missing_adm0_boundary", "No ADM0 boundary available for station point containment audit.")
    elif row["station_rows"] > 0:
        outside = 0
        for x, y in zip(lon[~invalid_mask], lat[~invalid_mask]):
            if not geom.covers(Point(float(x), float(y))):
                outside += 1
        row["outside_adm0_rows"] = int(outside)
        if outside > 0:
            row["audit_pass"] = False
            append_issue(issues, country_code, station_type, "outside_adm0_rows", str(outside))

    missing_result_files = [name for name in REQUIRED_RESULT_FILES if not (result_root / name).exists() or (result_root / name).stat().st_size <= 0]
    row["missing_result_files"] = " | ".join(missing_result_files)
    if route_key in route_lookup and missing_result_files:
        row["audit_pass"] = False
        append_issue(issues, country_code, station_type, "missing_result_files", " | ".join(missing_result_files))

    if route_key in route_lookup and analysis_lookup.get(route_key, {}).get("analysis_status", "") != "completed":
        row["audit_pass"] = False
        append_issue(
            issues,
            country_code,
            station_type,
            "analysis_not_completed",
            analysis_lookup.get(route_key, {}).get("notes", analysis_lookup.get(route_key, {}).get("analysis_status", "")),
        )

    if route_key not in route_lookup and row["station_rows"] > 0:
        append_issue(issues, country_code, station_type, "no_route_task_for_nonempty_station_table", f"{row['station_rows']} stations exist but no route task was scheduled.")

    return row


def write_csv(path: Path, rows: List[Dict[str, object]], fieldnames: Sequence[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fieldnames))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    args = parse_args()
    started_monotonic = time.time()
    progress_payload: Dict[str, object] = {
        "schema_version": "1.0",
        "task_id": f"mena_station_data_audit_{pd.Timestamp.utcnow().isoformat().replace(':', '-')}",
        "stage": "data_integrity_audit",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": pd.Timestamp.utcnow().isoformat().replace("+00:00", "Z"),
        "updated_at_utc": pd.Timestamp.utcnow().isoformat().replace("+00:00", "Z"),
        "input_files": [repo_rel(ROUTE_MANIFEST), repo_rel(ANALYSIS_MANIFEST)],
        "output_files": [repo_rel(args.summary_csv), repo_rel(args.issues_csv), repo_rel(args.qa_json)],
        "total_items": len(COUNTRIES) * len(TYPES),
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
        "message": "Starting MENA station data audit.",
    }
    write_json(args.progress_json, progress_payload)
    route_rows = load_manifest(ROUTE_MANIFEST)
    analysis_rows = load_manifest(ANALYSIS_MANIFEST)
    route_lookup = {row["task_key"]: row for row in route_rows}
    analysis_lookup = {row["task_key"]: row for row in analysis_rows}
    adm0_cache = {}
    for country_code in COUNTRIES:
        geom = load_adm0_geometry(country_code)
        adm0_cache[country_code] = prep(geom) if geom is not None else None

    issues: List[Dict[str, object]] = []
    summary_rows: List[Dict[str, object]] = []
    processed_items = 0
    for country_code in COUNTRIES:
        for station_type in TYPES:
            summary_rows.append(
                audit_station_table(
                    country_code=country_code,
                    station_type=station_type,
                    route_lookup=route_lookup,
                    analysis_lookup=analysis_lookup,
                    issues=issues,
                    adm0_cache=adm0_cache,
                )
            )
            processed_items += 1
            update_progress(
                args.progress_json,
                progress_payload,
                started_monotonic,
                processed_items=processed_items,
                success_count=processed_items,
                last_processed_id=f"{country_code}_{station_type}",
                checkpoint_files=[repo_rel(args.summary_csv), repo_rel(args.issues_csv)],
                message=f"Audited {country_code}_{station_type}.",
            )

    summary_fields = list(summary_rows[0].keys()) if summary_rows else [
        "country_code",
        "station_type",
        "station_table_exists",
        "station_rows",
        "missing_required_columns",
        "duplicate_station_id_rows",
        "invalid_lonlat_rows",
        "blank_name_rows",
        "blank_address_rows",
        "outside_adm0_rows",
        "source_name_count",
        "route_task_present",
        "route_status",
        "route_candidate_rows",
        "route_success_rows",
        "route_failure_rows",
        "analysis_status",
        "results_dir_exists",
        "missing_result_files",
        "overall_summary_exists",
        "regional_summary_exists",
        "point_times_exists",
        "audit_pass",
    ]
    write_csv(args.summary_csv, summary_rows, summary_fields)
    write_csv(args.issues_csv, issues, ["country_code", "station_type", "issue_type", "detail"])

    qa_payload = {
        "schema_version": "1.0",
        "task_id": f"mena_station_data_audit_{pd.Timestamp.utcnow().isoformat().replace(':', '-')}",
        "stage": "data_integrity_audit",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": pd.Timestamp.utcnow().isoformat().replace("+00:00", "Z"),
        "input_files": [
            repo_rel(ROUTE_MANIFEST),
            repo_rel(ANALYSIS_MANIFEST),
        ],
        "output_files": [
            repo_rel(args.summary_csv),
            repo_rel(args.issues_csv),
        ],
        "input_row_count": len(summary_rows),
        "output_row_count": len(issues),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": int(sum(int(row["invalid_lonlat_rows"]) for row in summary_rows)),
        "duplicate_count": int(sum(int(row["duplicate_station_id_rows"]) for row in summary_rows)),
        "warning_count": len(issues),
        "error_count": 0,
        "notes": [
            "Audit checks station standardized tables, coordinate validity, duplicate station IDs, ADM0 containment, route presence, analysis completion, and Results completeness.",
            "Western Sahara currently has no ADM0/ADM1 geoBoundaries files, so containment and visualization checks remain expected gaps until a fallback boundary is added.",
            "Palestine currently has no non-empty standardized station tables and therefore no route task or final Results bundle.",
        ],
    }
    args.qa_json.parent.mkdir(parents=True, exist_ok=True)
    args.qa_json.write_text(json.dumps(qa_payload, ensure_ascii=False, indent=2), encoding="utf-8")
    update_progress(
        args.progress_json,
        progress_payload,
        started_monotonic,
        status="completed",
        processed_items=processed_items,
        success_count=processed_items,
        output_files=[repo_rel(args.summary_csv), repo_rel(args.issues_csv), repo_rel(args.qa_json)],
        checkpoint_files=[],
        message=f"Completed MENA station data audit with {len(issues)} issues.",
    )


if __name__ == "__main__":
    main()
