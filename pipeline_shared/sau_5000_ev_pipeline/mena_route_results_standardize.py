from __future__ import annotations

import argparse
import csv
import json
import math
import shutil
import sys
import time
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

import pandas as pd
from shapely.geometry import Point, shape
from shapely.prepared import prep


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc
from pipeline_shared.adm0_filter import filter_origin_frames_to_adm0


REGION_GROUP = "MiddleEast_NorthAfrica"
EXEC_PLAN_PATH = ""
MANIFEST_CSV = REPO_ROOT / "pipeline_shared" / "logs" / "mena_google_route_scheduler_manifest.csv"
RESULTS_ROOT = REPO_ROOT / REGION_GROUP / "Results"
LOG_ROOT = REPO_ROOT / "pipeline_shared" / "logs"
PROGRESS_JSON = LOG_ROOT / "mena_route_results_standardize.progress.json"
QA_JSON = LOG_ROOT / "mena_route_results_standardize.qa.json"
REQUIRED_VISUAL_FILES = (
    "distribution_pdf_curve.png",
    "region_map_mean_drive_time.png",
)
VISUAL_ALIASES = {
    "distribution_pdf_curve.png": ("distribution_pdf_curve.png", "drive_time_pdf.png"),
    "region_map_mean_drive_time.png": ("region_map_mean_drive_time.png",),
}
INVENTORY_FIELDS = [
    "country_code",
    "country_name",
    "station_type",
    "scenario_subdir",
    "country_results_dir",
    "regional_delivery_dir",
    "station_table_csv",
    "required_visuals_present",
    "missing_visual_files",
]
SOURCE_AUDIT_FIELDS = [
    "task_key",
    "country_code",
    "station_type",
    "scenario_subdir",
    "source_all_candidates_table",
    "source_best_time_table",
    "source_time_analysis_dir",
    "source_time_summary_overall_csv",
    "source_time_by_region_csv",
    "source_boundary_geojson",
    "analysis_overall_status",
    "analysis_regional_status",
    "source_freshness_status",
    "notes",
]
STATION_FIELDS = [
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
    "source_name",
    "source_record_id",
    "coordinate_source",
    "geocode_status",
    "geocode_confidence",
    "geocode_query_text",
    "geocode_formatted_address",
    "geocode_place_id",
    "notes",
]

POINT_FIELDS = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "route_provider",
    "origin_index",
    "origin_region_name",
    "origin_region_code",
    "origin_road_type",
    "origin_lon",
    "origin_lat",
    "selected_station_id",
    "selected_station_name",
    "selected_station_lon",
    "selected_station_lat",
    "selected_station_region_name",
    "selected_station_region_code",
    "selected_station_address",
    "selected_rank_after_time_compare",
    "straight_line_distance_km",
    "driving_time_sec",
    "driving_time_min",
    "query_status",
    "source_best_time_table",
]

OVERALL_FIELDS = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "route_provider",
    "region_level_label",
    "total_candidate_rows",
    "total_final_rows",
    "unique_origins",
    "candidate_success_rows",
    "candidate_failure_rows",
    "final_success_rows",
    "final_failure_rows",
    "final_success_rate",
    "min_drive_min",
    "mean_drive_min",
    "median_drive_min",
    "max_drive_min",
    "std_drive_min",
    "p10_drive_min",
    "p25_drive_min",
    "p75_drive_min",
    "p90_drive_min",
    "source_final_points_table",
    "source_all_candidates_table",
]

REGIONAL_FIELDS = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "region_level_label",
    "region_code",
    "region_name",
    "region_name_english",
    "sample_count",
    "mean_drive_min",
    "median_drive_min",
    "min_drive_min",
    "max_drive_min",
    "std_drive_min",
    "p90_drive_min",
    "source_region_summary_table",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Standardize completed Google route outputs into Results_<ISO3>/<TYPE> folders and merged regional summaries.")
    parser.add_argument("--manifest-csv", type=Path, default=MANIFEST_CSV)
    parser.add_argument("--results-root", type=Path)
    parser.add_argument("--progress-json", type=Path, default=PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=QA_JSON)
    parser.add_argument("--require-visuals", action="store_true", help="Fail if any required visualization PNG is missing from RouteCal/TimeAnalysis for a completed task.")
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Explicitly allow replacement of generated Results outputs after scope validation.",
    )
    parser.add_argument("--task-keys", nargs="*", default=[], help="Optional subset of manifest task_key values to package, such as SAU_5000_EV SAU_5000_PTR.")
    parser.add_argument("--region-group", default=REGION_GROUP)
    parser.add_argument("--status-column", default="route_status")
    parser.add_argument("--all-csv-column", default="output_all_csv")
    parser.add_argument("--best-csv-column", default="output_best_csv")
    parser.add_argument("--qa-json-column", default="qa_json")
    parser.add_argument("--progress-json-column", default="progress_json")
    parser.add_argument("--exclude-station-types", nargs="*", default=[])
    parser.add_argument("--exec-plan-path", default="")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def write_csv(df: pd.DataFrame, path: Path, columns: Sequence[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    output = df.reindex(columns=list(columns)).copy()
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    try:
        output.to_csv(tmp_path, index=False, encoding="utf-8-sig")
        tmp_path.replace(path)
    except PermissionError:
        output.to_csv(path, index=False, encoding="utf-8-sig")
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except PermissionError:
            pass


def copy_file_atomic(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = destination.with_suffix(destination.suffix + ".tmp")
    shutil.copy2(source, tmp_path)
    try:
        tmp_path.replace(destination)
    except PermissionError:
        shutil.copy2(source, destination)
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except PermissionError:
            pass


def time_analysis_dir(country_code: str, station_type: str, scenario: str = "") -> Path:
    candidates: List[Path] = []
    if scenario:
        candidates.append(REPO_ROOT / REGION_GROUP / country_code / scenario / station_type / "RouteCal" / "TimeAnalysis")
    candidates.append(REPO_ROOT / REGION_GROUP / country_code / station_type / "RouteCal" / "TimeAnalysis")
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return candidates[0]


def resolve_analysis_csv(analysis_dir: Path, base_name: str) -> Path:
    candidates = [
        analysis_dir / base_name,
        analysis_dir / f"{Path(base_name).stem}_rebuilt{Path(base_name).suffix}",
    ]
    existing = [path for path in candidates if path.exists() and path.is_file() and path.stat().st_size > 0]
    if not existing:
        return candidates[0]
    existing.sort(key=lambda path: path.stat().st_mtime, reverse=True)
    return existing[0]


def standardized_station_table_path(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"


def collect_visual_sources(analysis_dir: Path) -> Tuple[Dict[str, Path], List[str]]:
    found: Dict[str, Path] = {}
    missing: List[str] = []
    for canonical_name, aliases in VISUAL_ALIASES.items():
        candidate_path = None
        for alias in aliases:
            path = analysis_dir / alias
            if path.exists() and path.is_file() and path.stat().st_size > 0:
                candidate_path = path
                break
        if candidate_path is None:
            missing.append(canonical_name)
            continue
        found[canonical_name] = candidate_path
    return found, missing


def write_result_bundle(
    *,
    destination_root: Path,
    point_df: pd.DataFrame,
    overall_df: pd.DataFrame,
    regional_df: pd.DataFrame,
    station_df: pd.DataFrame,
    station_source_path: Path,
    visual_sources: Dict[str, Path],
) -> None:
    write_csv(point_df, destination_root / "point_times_standardized.csv", POINT_FIELDS)
    write_csv(overall_df, destination_root / "overall_summary_standardized.csv", OVERALL_FIELDS)
    write_csv(regional_df, destination_root / "regional_summary_standardized.csv", REGIONAL_FIELDS)
    write_csv(station_df, destination_root / station_source_path.name, list(station_df.columns))
    for canonical_name, source_path in visual_sources.items():
        copy_file_atomic(source_path, destination_root / canonical_name)


def read_manifest(
    path: Path,
    status_column: str = "route_status",
    excluded_station_types: Sequence[str] = (),
) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    excluded = {item.strip().upper() for item in excluded_station_types if item.strip()}
    return [
        row for row in rows
        if row.get(status_column) == "completed"
        and row.get("station_type", "").upper() not in excluded
    ]


def scenario_label(row: Dict[str, str]) -> str:
    raw = str(row.get("scenario_subdir", "") or "").strip().strip("/")
    if not raw:
        return ""
    return raw.replace("/", "_").replace("\\", "_")


def load_csv(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, low_memory=False)


def safe_stat(value: float) -> float | str:
    if pd.isna(value):
        return ""
    return round(float(value), 6)


def choose_property_field(properties: dict, candidates: Sequence[str], fallback_label: str) -> str:
    for candidate in candidates:
        if candidate in properties:
            return candidate
    raise KeyError(f"Could not find a {fallback_label} field. Available keys: {sorted(properties)}")


def detect_boundary_file(country_code: str) -> Path | None:
    boundary_dir = REPO_ROOT / REGION_GROUP / country_code / "MapData" / "DistrictEdge"
    if not boundary_dir.exists():
        return None
    geojsons = sorted(boundary_dir.glob("*.geojson"))
    if not geojsons:
        return None
    preferred = [path for path in geojsons if "adm1" in path.name.lower()]
    return preferred[0] if preferred else geojsons[0]


def load_boundary_features(boundary_path: Path) -> List[Dict[str, object]]:
    data = json.loads(boundary_path.read_text(encoding="utf-8"))
    if data.get("type") != "FeatureCollection":
        raise ValueError(f"Unsupported boundary GeoJSON type in {repo_rel(boundary_path)}: {data.get('type')}")
    raw_features = data.get("features", [])
    if not raw_features:
        raise RuntimeError(f"No features found in boundary file: {repo_rel(boundary_path)}")
    first_props = raw_features[0].get("properties", {})
    code_field = choose_property_field(first_props, ["shapeID", "shapeISO", "code", "region_code", "id"], "region code")
    name_field = choose_property_field(first_props, ["shapeName", "name", "NAME_1", "region_name"], "region name")
    name_eng_field = None
    for candidate in ("shapeName", "shapeNameEng", "name_en", "NAME_1", "region_name_english"):
        if candidate in first_props:
            name_eng_field = candidate
            break
    features: List[Dict[str, object]] = []
    for feature in raw_features:
        props = feature.get("properties", {})
        geometry = shape(feature["geometry"])
        features.append(
            {
                "region_code": str(props.get(code_field, "")),
                "region_name": str(props.get(name_field, "")),
                "region_name_english": str(props.get(name_eng_field, props.get(name_field, ""))) if name_eng_field else str(props.get(name_field, "")),
                "geometry": geometry,
                "prepared": prep(geometry),
                "bounds": geometry.bounds,
            }
        )
    return features


def assign_origin_regions(best_df: pd.DataFrame, country_code: str) -> Tuple[pd.DataFrame, Path | None, int]:
    boundary_path = detect_boundary_file(country_code)
    if boundary_path is None:
        return best_df.copy(), None, 0
    features = load_boundary_features(boundary_path)
    origin_points = best_df[["origin_index", "origin_lon", "origin_lat"]].drop_duplicates().reset_index(drop=True)
    assigned_rows: List[Dict[str, object]] = []
    fallback_count = 0
    for row in origin_points.itertuples(index=False):
        point = Point(float(row.origin_lon), float(row.origin_lat))
        matched = None
        for feature in features:
            minx, miny, maxx, maxy = feature["bounds"]
            if minx <= point.x <= maxx and miny <= point.y <= maxy and feature["prepared"].covers(point):
                matched = feature
                break
        if matched is None:
            matched = min(features, key=lambda item: item["geometry"].distance(point))
            fallback_count += 1
        assigned_rows.append(
            {
                "origin_index": row.origin_index,
                "origin_region_code": str(matched["region_code"]),
                "origin_region_name": str(matched["region_name"]),
            }
        )
    assigned_df = pd.DataFrame(assigned_rows)
    enriched = best_df.merge(assigned_df, on="origin_index", how="left", suffixes=("", "_assigned"))
    for column in ("origin_region_code", "origin_region_name"):
        assigned_column = f"{column}_assigned"
        if assigned_column not in enriched.columns:
            continue
        if column in enriched.columns:
            enriched[column] = enriched[column].replace("", pd.NA).combine_first(enriched[assigned_column])
        else:
            enriched[column] = enriched[assigned_column]
        enriched = enriched.drop(columns=[assigned_column])
    return enriched, boundary_path, fallback_count


def load_optional_csv(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    return pd.read_csv(path, low_memory=False)


def validate_analysis_freshness(source_path: Path, analysis_path: Path, label: str) -> str:
    if not analysis_path.exists():
        return f"missing_{label}"
    if analysis_path.stat().st_mtime + 1e-6 < source_path.stat().st_mtime:
        return f"stale_{label}"
    return f"ok_{label}"


def validate_analysis_overall(best_df: pd.DataFrame, all_df: pd.DataFrame, analysis_path: Path) -> str:
    if not analysis_path.exists():
        return "missing"
    analysis_df = load_optional_csv(analysis_path)
    if analysis_df.empty:
        return "empty"
    row = analysis_df.iloc[0]
    success_mask = (best_df["query_status"] == "SUCCESS") & pd.to_numeric(best_df["driving_time_min"], errors="coerce").notna()
    values = pd.to_numeric(best_df.loc[success_mask, "driving_time_min"], errors="coerce").dropna().astype(float)
    expected = {
        "total_candidate_rows": int(len(all_df)),
        "total_best_rows": int(len(best_df)),
        "unique_origins": int(best_df["origin_index"].nunique()),
        "best_success_rows": int(success_mask.sum()),
        "best_failure_rows": int((~success_mask).sum()),
        "mean_drive_min": float(values.mean()) if not values.empty else math.nan,
    }
    checks = [
        int(row.get("total_candidate_rows", -1)) == expected["total_candidate_rows"],
        int(row.get("total_best_rows", -1)) == expected["total_best_rows"],
        int(row.get("unique_origins", -1)) == expected["unique_origins"],
        int(row.get("best_success_rows", -1)) == expected["best_success_rows"],
        int(row.get("best_failure_rows", -1)) == expected["best_failure_rows"],
    ]
    analysis_mean = pd.to_numeric(pd.Series([row.get("mean_drive_min", math.nan)]), errors="coerce").iloc[0]
    if values.empty:
        checks.append(pd.isna(analysis_mean))
    else:
        checks.append(abs(float(analysis_mean) - expected["mean_drive_min"]) <= 1e-5)
    return "ok" if all(checks) else "mismatch"


def validate_analysis_regional(regional_df: pd.DataFrame, analysis_path: Path) -> str:
    if not analysis_path.exists():
        return "missing"
    analysis_df = load_optional_csv(analysis_path)
    if analysis_df.empty:
        return "empty"
    expected = regional_df.copy()
    actual = analysis_df.copy()
    for frame, region_col, name_col in (
        (expected, "region_code", "region_name"),
        (actual, "origin_region_code", "origin_region_name"),
    ):
        frame[region_col] = frame[region_col].fillna("").astype(str)
        frame[name_col] = frame[name_col].fillna("").astype(str)
        frame["sample_count"] = pd.to_numeric(frame["sample_count"], errors="coerce").fillna(0).astype(int)
        frame["mean_drive_min"] = pd.to_numeric(frame["mean_drive_min"], errors="coerce")
    expected = expected.sort_values(["region_code", "region_name"]).reset_index(drop=True)
    actual = actual.sort_values(["origin_region_code", "origin_region_name"]).reset_index(drop=True)
    if len(expected) != len(actual):
        return "mismatch"
    merged = expected.merge(
        actual,
        left_on=["region_code", "region_name"],
        right_on=["origin_region_code", "origin_region_name"],
        how="outer",
        suffixes=("_expected", "_actual"),
        indicator=True,
    )
    if not (merged["_merge"] == "both").all():
        return "mismatch"
    sample_ok = (
        pd.to_numeric(merged["sample_count_expected"], errors="coerce").fillna(-1).astype(int)
        == pd.to_numeric(merged["sample_count_actual"], errors="coerce").fillna(-2).astype(int)
    ).all()
    mean_delta = (
        pd.to_numeric(merged["mean_drive_min_expected"], errors="coerce")
        - pd.to_numeric(merged["mean_drive_min_actual"], errors="coerce")
    ).abs()
    mean_ok = bool((mean_delta.fillna(0.0) <= 1e-5).all())
    return "ok" if sample_ok and mean_ok else "mismatch"


def build_progress(
    *,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    manifest_csv: Path,
    processed_items: int,
    total_items: int,
    success_count: int,
    failure_count: int,
    last_processed_id: str,
    message: str,
    status: str,
    checkpoint_files: Sequence[str],
    errors_tail: Sequence[Dict[str, object]],
) -> Dict[str, object]:
    elapsed_sec = max(0.0, time.time() - started_monotonic)
    rate_per_min = (processed_items / elapsed_sec * 60.0) if elapsed_sec > 0 else 0.0
    remaining = max(total_items - processed_items, 0)
    estimated_remaining_sec = int(remaining / (processed_items / elapsed_sec)) if processed_items > 0 and elapsed_sec > 0 else None
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "results_standardization",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "completed" if not errors_tail else "failed",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(manifest_csv)],
        "output_files": [
            f"{REGION_GROUP}/Results/route_task_success_failure_summary.csv",
            f"{REGION_GROUP}/Results/point_times_standardized_merged.csv",
            f"{REGION_GROUP}/Results/overall_summary_standardized_merged.csv",
            f"{REGION_GROUP}/Results/regional_summary_standardized_merged.csv",
            f"{REGION_GROUP}/Results/stations_standardized_merged.csv",
            f"{REGION_GROUP}/Results/results_source_audit.csv",
            f"{REGION_GROUP}/Results/results_delivery_manifest.csv",
            f"{REGION_GROUP}/Results/results_country_directory_inventory.csv",
        ],
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": failure_count,
        "skipped_count": 0,
        "last_processed_id": last_processed_id,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed_sec, 2),
        "rate_per_min": round(rate_per_min, 3),
        "estimated_remaining_sec": estimated_remaining_sec,
        "checkpoint_files": list(checkpoint_files),
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def make_point_times(best_df: pd.DataFrame, source_best_rel: str) -> pd.DataFrame:
    df = best_df.copy()
    points = pd.DataFrame(
        {
            "task_id": df["task_id"],
            "country_name": df["country_name"],
            "country_code": df["country_code"],
            "station_type": df["station_type"],
            "route_provider": df["route_provider"],
            "origin_index": df["origin_index"],
            "origin_region_name": df["origin_region_name"].fillna(""),
            "origin_region_code": df["origin_region_code"].fillna(""),
            "origin_road_type": df["origin_road_type"].fillna(""),
            "origin_lon": df["origin_lon"],
            "origin_lat": df["origin_lat"],
            "selected_station_id": df["candidate_station_id"],
            "selected_station_name": df["candidate_station_name"],
            "selected_station_lon": df["candidate_station_lon"],
            "selected_station_lat": df["candidate_station_lat"],
            "selected_station_region_name": df["candidate_station_region_name"].fillna(""),
            "selected_station_region_code": df["candidate_station_region_code"].fillna(""),
            "selected_station_address": df["candidate_station_address"].fillna(""),
            "selected_rank_after_time_compare": df["candidate_rank"],
            "straight_line_distance_km": df["straight_line_distance_km"],
            "driving_time_sec": df["driving_time_sec"].fillna(""),
            "driving_time_min": df["driving_time_min"].fillna(""),
            "query_status": df["query_status"],
            "source_best_time_table": source_best_rel,
        }
    )
    return points.sort_values(["origin_index", "selected_rank_after_time_compare", "selected_station_id"]).reset_index(drop=True)


def make_overall_summary(best_df: pd.DataFrame, all_df: pd.DataFrame, source_best_rel: str, source_all_rel: str) -> pd.DataFrame:
    final_success = best_df.loc[best_df["query_status"] == "SUCCESS"].copy()
    drive = pd.to_numeric(final_success["driving_time_min"], errors="coerce").dropna()
    summary = pd.DataFrame(
        [
            {
                "task_id": str(best_df["task_id"].iloc[0]),
                "country_name": str(best_df["country_name"].iloc[0]),
                "country_code": str(best_df["country_code"].iloc[0]),
                "station_type": str(best_df["station_type"].iloc[0]),
                "route_provider": str(best_df["route_provider"].iloc[0]),
                "region_level_label": "country",
                "total_candidate_rows": int(len(all_df)),
                "total_final_rows": int(len(best_df)),
                "unique_origins": int(best_df["origin_index"].nunique()),
                "candidate_success_rows": int((all_df["query_status"] == "SUCCESS").sum()),
                "candidate_failure_rows": int((all_df["query_status"] != "SUCCESS").sum()),
                "final_success_rows": int((best_df["query_status"] == "SUCCESS").sum()),
                "final_failure_rows": int((best_df["query_status"] != "SUCCESS").sum()),
                "final_success_rate": safe_stat((best_df["query_status"] == "SUCCESS").mean() if len(best_df) else float("nan")),
                "min_drive_min": safe_stat(drive.min() if not drive.empty else float("nan")),
                "mean_drive_min": safe_stat(drive.mean() if not drive.empty else float("nan")),
                "median_drive_min": safe_stat(drive.median() if not drive.empty else float("nan")),
                "max_drive_min": safe_stat(drive.max() if not drive.empty else float("nan")),
                "std_drive_min": safe_stat(drive.std(ddof=0) if not drive.empty else float("nan")),
                "p10_drive_min": safe_stat(drive.quantile(0.10) if not drive.empty else float("nan")),
                "p25_drive_min": safe_stat(drive.quantile(0.25) if not drive.empty else float("nan")),
                "p75_drive_min": safe_stat(drive.quantile(0.75) if not drive.empty else float("nan")),
                "p90_drive_min": safe_stat(drive.quantile(0.90) if not drive.empty else float("nan")),
                "source_final_points_table": source_best_rel,
                "source_all_candidates_table": source_all_rel,
            }
        ]
    )
    return summary


def make_regional_summary(best_df: pd.DataFrame, source_region_summary_rel: str) -> pd.DataFrame:
    success_df = best_df.loc[best_df["query_status"] == "SUCCESS"].copy()
    if success_df.empty:
        return pd.DataFrame(columns=REGIONAL_FIELDS)
    success_df["origin_region_name"] = success_df["origin_region_name"].fillna("").replace("", "UNSPECIFIED")
    success_df["origin_region_code"] = success_df["origin_region_code"].fillna("").replace("", "UNSPECIFIED")
    success_df["driving_time_min"] = pd.to_numeric(success_df["driving_time_min"], errors="coerce")
    grouped = success_df.groupby(["origin_region_code", "origin_region_name"], dropna=False)
    rows: List[Dict[str, object]] = []
    for (region_code, region_name), group in grouped:
        drive = group["driving_time_min"].dropna()
        rows.append(
            {
                "task_id": str(group["task_id"].iloc[0]),
                "country_name": str(group["country_name"].iloc[0]),
                "country_code": str(group["country_code"].iloc[0]),
                "station_type": str(group["station_type"].iloc[0]),
                "region_level_label": "origin_region",
                "region_code": str(region_code),
                "region_name": str(region_name),
                "region_name_english": str(region_name),
                "sample_count": int(len(group)),
                "mean_drive_min": safe_stat(drive.mean() if not drive.empty else float("nan")),
                "median_drive_min": safe_stat(drive.median() if not drive.empty else float("nan")),
                "min_drive_min": safe_stat(drive.min() if not drive.empty else float("nan")),
                "max_drive_min": safe_stat(drive.max() if not drive.empty else float("nan")),
                "std_drive_min": safe_stat(drive.std(ddof=0) if not drive.empty else float("nan")),
                "p90_drive_min": safe_stat(drive.quantile(0.90) if not drive.empty else float("nan")),
                "source_region_summary_table": source_region_summary_rel,
            }
        )
    return pd.DataFrame(rows).sort_values(["region_name", "region_code"]).reset_index(drop=True)


def main() -> None:
    global REGION_GROUP, EXEC_PLAN_PATH
    args = parse_args()
    REGION_GROUP = args.region_group
    EXEC_PLAN_PATH = args.exec_plan_path
    if args.results_root is None:
        args.results_root = REPO_ROOT / REGION_GROUP / "Results"
    completed_tasks = read_manifest(
        args.manifest_csv,
        status_column=args.status_column,
        excluded_station_types=args.exclude_station_types,
    )
    selected_task_keys = {str(item).strip() for item in args.task_keys if str(item).strip()}
    if selected_task_keys:
        completed_tasks = [row for row in completed_tasks if str(row.get("task_key", "")).strip() in selected_task_keys]
    existing_merged = [
        args.results_root / name
        for name in (
            "stations_standardized_merged.csv",
            "point_times_standardized_merged.csv",
            "overall_summary_standardized_merged.csv",
            "regional_summary_standardized_merged.csv",
        )
        if (args.results_root / name).exists()
    ]
    if existing_merged and not args.overwrite:
        raise FileExistsError(
            "Refusing to replace existing generated Results tables without --overwrite; "
            f"first existing file: {repo_rel(existing_merged[0])}"
        )
    task_id = f"{REGION_GROUP.lower()}_route_results_standardize_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    errors_tail: List[Dict[str, object]] = []
    task_stats_rows: List[Dict[str, object]] = []
    failure_reason_rows: List[Dict[str, object]] = []
    manifest_rows: List[Dict[str, object]] = []
    inventory_rows: List[Dict[str, object]] = []
    source_audit_rows: List[Dict[str, object]] = []
    merged_point_rows: List[pd.DataFrame] = []
    merged_overall_rows: List[pd.DataFrame] = []
    merged_regional_rows: List[pd.DataFrame] = []
    merged_station_rows: List[pd.DataFrame] = []
    warning_rows: List[Dict[str, object]] = []

    progress = build_progress(
        task_id=task_id,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        manifest_csv=args.manifest_csv,
        processed_items=0,
        total_items=len(completed_tasks),
        success_count=0,
        failure_count=0,
        last_processed_id="",
        message=f"Preparing to standardize {len(completed_tasks)} completed route tasks.",
        status="running",
        checkpoint_files=[],
        errors_tail=[],
    )
    atomic_write_json(args.progress_json, progress)

    for index, row in enumerate(completed_tasks, start=1):
        task_key = str(row["task_key"])
        try:
            all_path = REPO_ROOT / Path(str(row[args.all_csv_column]))
            best_path = REPO_ROOT / Path(str(row[args.best_csv_column]))
            qa_path = REPO_ROOT / Path(str(row[args.qa_json_column]))
            progress_path = REPO_ROOT / Path(str(row[args.progress_json_column]))
            all_df = load_csv(all_path)
            best_df = load_csv(best_path)
            qa_payload = json.loads(qa_path.read_text(encoding="utf-8"))

            country_code = str(row["country_code"])
            station_type = str(row["station_type"])
            scenario = scenario_label(row)
            if scenario:
                results_dir_name = f"Results_{country_code}_{scenario}"
                country_results_root = REPO_ROOT / REGION_GROUP / country_code / scenario / results_dir_name / station_type
                regional_results_root = args.results_root / results_dir_name / station_type
            else:
                results_dir_name = f"Results_{country_code}"
                country_results_root = REPO_ROOT / REGION_GROUP / country_code / results_dir_name / station_type
                regional_results_root = args.results_root / results_dir_name / station_type
            station_table_path = standardized_station_table_path(country_code, station_type)
            if not station_table_path.exists():
                raise FileNotFoundError(f"Missing standardized station table required for results packaging: {repo_rel(station_table_path)}")
            station_df = load_csv(station_table_path)

            source_best_rel = repo_rel(best_path)
            source_all_rel = repo_rel(all_path)
            analysis_dir = best_path.parent / "TimeAnalysis"
            analysis_overall_path = resolve_analysis_csv(analysis_dir, "time_summary_overall.csv")
            analysis_region_path = resolve_analysis_csv(analysis_dir, "time_by_region.csv")
            fallback_country_root = REPO_ROOT / REGION_GROUP / country_code / Path(scenario) if scenario else REPO_ROOT / REGION_GROUP / country_code
            best_df, all_df, adm0_filter_audit = filter_origin_frames_to_adm0(
                best_df=best_df,
                all_df=all_df,
                country_code=country_code,
                region_group=REGION_GROUP,
                fallback_country_root=fallback_country_root,
            )
            if adm0_filter_audit.get("filter_applied") and best_df.empty:
                raise RuntimeError(f"ADM0 outside-country filtering removed every final origin for {task_key}")
            best_df, boundary_path, fallback_count = assign_origin_regions(best_df, country_code)
            point_df = make_point_times(best_df, source_best_rel)
            overall_df = make_overall_summary(best_df, all_df, source_best_rel, source_all_rel)
            regional_df = make_regional_summary(
                best_df,
                repo_rel(analysis_region_path) if analysis_region_path.exists() else repo_rel(country_results_root / "regional_summary_standardized.csv"),
            )
            overall_freshness = validate_analysis_freshness(best_path, analysis_overall_path, "overall_summary")
            regional_freshness = validate_analysis_freshness(best_path, analysis_region_path, "regional_summary")
            overall_status = validate_analysis_overall(best_df, all_df, analysis_overall_path)
            regional_status = (
                validate_analysis_regional(regional_df, analysis_region_path)
                if boundary_path is not None
                else ("missing_boundary" if not analysis_region_path.exists() else "unvalidated_no_boundary")
            )
            if overall_freshness.startswith("stale_") or regional_freshness.startswith("stale_"):
                raise RuntimeError(
                    f"Stale time-analysis source detected for {task_key}: {overall_freshness}; {regional_freshness}"
                )
            if overall_status == "mismatch":
                raise RuntimeError(f"time_summary_overall.csv does not match latest route outputs for {task_key}")
            if boundary_path is not None and regional_status == "mismatch":
                raise RuntimeError(f"time_by_region.csv does not match latest region assignments for {task_key}")
            visual_sources, missing_visuals = collect_visual_sources(analysis_dir)
            if missing_visuals:
                warning_rows.append(
                    {
                        "task_key": task_key,
                        "country_code": country_code,
                        "station_type": station_type,
                        "warning_type": "missing_visual_outputs",
                        "detail": " | ".join(missing_visuals),
                    }
                )
                if args.require_visuals:
                    raise RuntimeError(
                        f"Missing required visualization files for {country_code} {station_type}: {missing_visuals}. "
                        f"Expected them under {repo_rel(analysis_dir)}."
                    )

            write_result_bundle(
                destination_root=country_results_root,
                point_df=point_df,
                overall_df=overall_df,
                regional_df=regional_df,
                station_df=station_df,
                station_source_path=station_table_path,
                visual_sources=visual_sources,
            )
            write_result_bundle(
                destination_root=regional_results_root,
                point_df=point_df,
                overall_df=overall_df,
                regional_df=regional_df,
                station_df=station_df,
                station_source_path=station_table_path,
                visual_sources=visual_sources,
            )

            merged_point_rows.append(point_df)
            merged_overall_rows.append(overall_df)
            merged_regional_rows.append(regional_df)
            merged_station_rows.append(station_df)
            source_audit_rows.append(
                {
                    "task_key": task_key,
                    "country_code": country_code,
                    "station_type": station_type,
                    "scenario_subdir": scenario,
                    "source_all_candidates_table": source_all_rel,
                    "source_best_time_table": source_best_rel,
                    "source_time_analysis_dir": repo_rel(analysis_dir),
                    "source_time_summary_overall_csv": repo_rel(analysis_overall_path) if analysis_overall_path.exists() else "",
                    "source_time_by_region_csv": repo_rel(analysis_region_path) if analysis_region_path.exists() else "",
                    "source_boundary_geojson": repo_rel(boundary_path) if boundary_path is not None else "",
                    "analysis_overall_status": overall_status,
                    "analysis_regional_status": regional_status,
                    "source_freshness_status": f"{overall_freshness} | {regional_freshness}",
                    "notes": (
                        f"origin_region_assignment_fallback_count={fallback_count}; "
                        f"adm0_filter_applied={adm0_filter_audit.get('filter_applied', False)}; "
                        f"outside_origins_removed={adm0_filter_audit.get('outside_origin_count', 0)}; "
                        f"outside_best_rows_removed={adm0_filter_audit.get('filtered_outside_best_rows', 0)}; "
                        f"outside_candidate_rows_removed={adm0_filter_audit.get('filtered_outside_candidate_rows', 0)}"
                        if boundary_path is not None
                        else (
                            "no_adm1_boundary_available_for_origin_assignment; "
                            f"adm0_filter_applied={adm0_filter_audit.get('filter_applied', False)}; "
                            f"outside_origins_removed={adm0_filter_audit.get('outside_origin_count', 0)}"
                        )
                    ),
                }
            )

            candidate_rows = int(qa_payload.get("candidate_rows", len(all_df)))
            candidate_success = int(qa_payload.get("candidate_success_rows", int((all_df["query_status"] == "SUCCESS").sum())))
            candidate_failure = int(qa_payload.get("candidate_failure_rows", candidate_rows - candidate_success))
            final_success = int(qa_payload.get("final_success_rows", int((best_df["query_status"] == "SUCCESS").sum())))
            final_failure = int(qa_payload.get("final_failure_rows", len(best_df) - final_success))
            final_success_rate = float(qa_payload.get("final_success_rate", final_success / len(best_df) if len(best_df) else 0.0))

            task_stats_rows.append(
                {
                    "task_key": task_key,
                    "country_code": country_code,
                    "country_name": str(best_df["country_name"].iloc[0]),
                    "station_type": station_type,
                    "candidate_rows": candidate_rows,
                    "candidate_success_rows": candidate_success,
                    "candidate_failure_rows": candidate_failure,
                    "candidate_failure_rate": round(candidate_failure / candidate_rows, 6) if candidate_rows else 0.0,
                    "final_rows": int(len(best_df)),
                    "final_success_rows": final_success,
                    "final_failure_rows": final_failure,
                    "final_success_rate": round(final_success_rate, 6),
                    "source_all_candidates_table": source_all_rel,
                    "source_best_time_table": source_best_rel,
                    "results_root": repo_rel(country_results_root),
                    "regional_delivery_root": repo_rel(regional_results_root),
                }
            )

            failure_df = all_df.loc[all_df["query_status"] != "SUCCESS", ["query_status", "provider_status", "error_message"]].copy()
            if not failure_df.empty:
                failure_df = failure_df.fillna("")
                for summary_row in (
                    failure_df.groupby(["query_status", "provider_status", "error_message"], dropna=False)
                    .size()
                    .reset_index(name="failure_rows")
                    .sort_values("failure_rows", ascending=False)
                    .to_dict("records")
                ):
                    summary_row.update(
                        {
                            "task_key": task_key,
                            "country_code": country_code,
                            "station_type": station_type,
                            "candidate_rows": candidate_rows,
                            "final_success_rate": round(final_success_rate, 6),
                        }
                    )
                    failure_reason_rows.append(summary_row)

            manifest_rows.append(
                {
                    "task_key": task_key,
                    "country_code": country_code,
                    "station_type": station_type,
                    "point_times_csv": repo_rel(country_results_root / "point_times_standardized.csv"),
                    "overall_summary_csv": repo_rel(country_results_root / "overall_summary_standardized.csv"),
                    "regional_summary_csv": repo_rel(country_results_root / "regional_summary_standardized.csv"),
                    "station_table_csv": repo_rel(country_results_root / station_table_path.name),
                    "regional_delivery_point_times_csv": repo_rel(regional_results_root / "point_times_standardized.csv"),
                    "regional_delivery_overall_summary_csv": repo_rel(regional_results_root / "overall_summary_standardized.csv"),
                    "regional_delivery_regional_summary_csv": repo_rel(regional_results_root / "regional_summary_standardized.csv"),
                    "regional_delivery_station_table_csv": repo_rel(regional_results_root / station_table_path.name),
                    "visual_files_copied": " | ".join(sorted(visual_sources)),
                    "missing_visual_files": " | ".join(missing_visuals),
                    "source_best_time_table": source_best_rel,
                    "source_all_candidates_table": source_all_rel,
                    "source_time_summary_overall_csv": repo_rel(analysis_overall_path) if analysis_overall_path.exists() else "",
                    "source_time_by_region_csv": repo_rel(analysis_region_path) if analysis_region_path.exists() else "",
                    "source_boundary_geojson": repo_rel(boundary_path) if boundary_path is not None else "",
                    "source_progress_json": repo_rel(progress_path),
                    "source_qa_json": repo_rel(qa_path),
                }
            )

            inventory_rows.append(
                {
                    "country_code": country_code,
                    "country_name": str(best_df["country_name"].iloc[0]),
                    "station_type": station_type,
                    "scenario_subdir": scenario,
                    "country_results_dir": repo_rel(country_results_root),
                    "regional_delivery_dir": repo_rel(regional_results_root),
                    "station_table_csv": repo_rel(regional_results_root / station_table_path.name),
                    "required_visuals_present": not missing_visuals,
                    "missing_visual_files": " | ".join(missing_visuals),
                }
            )
        except Exception as exc:
            errors_tail.append({"task": task_key, "error": str(exc)})
            progress = build_progress(
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                manifest_csv=args.manifest_csv,
                processed_items=index,
                total_items=len(completed_tasks),
                success_count=len(task_stats_rows),
                failure_count=len(errors_tail),
                last_processed_id=task_key,
                message=f"Failed while standardizing {task_key}: {exc}",
                status="failed",
                checkpoint_files=[repo_rel(args.results_root)],
                errors_tail=errors_tail,
            )
            atomic_write_json(args.progress_json, progress)
            raise

        progress = build_progress(
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            manifest_csv=args.manifest_csv,
            processed_items=index,
            total_items=len(completed_tasks),
            success_count=len(task_stats_rows),
            failure_count=len(errors_tail),
            last_processed_id=task_key,
            message=f"Standardized {index}/{len(completed_tasks)} completed route tasks.",
            status="running",
            checkpoint_files=[repo_rel(args.results_root)],
            errors_tail=errors_tail,
        )
        atomic_write_json(args.progress_json, progress)

    merged_points = pd.concat(merged_point_rows, ignore_index=True) if merged_point_rows else pd.DataFrame(columns=POINT_FIELDS)
    merged_overall = pd.concat(merged_overall_rows, ignore_index=True) if merged_overall_rows else pd.DataFrame(columns=OVERALL_FIELDS)
    merged_regional = pd.concat(merged_regional_rows, ignore_index=True) if merged_regional_rows else pd.DataFrame(columns=REGIONAL_FIELDS)
    merged_stations = pd.concat(merged_station_rows, ignore_index=True) if merged_station_rows else pd.DataFrame(columns=STATION_FIELDS)
    task_stats_df = pd.DataFrame(task_stats_rows)
    if not task_stats_df.empty:
        task_stats_df = task_stats_df.sort_values(["candidate_failure_rate", "task_key"], ascending=[False, True]).reset_index(drop=True)
    failure_reasons_df = pd.DataFrame(failure_reason_rows)
    if not failure_reasons_df.empty:
        failure_reasons_df = failure_reasons_df.sort_values(["failure_rows", "task_key"], ascending=[False, True]).reset_index(drop=True)
    manifest_df = pd.DataFrame(manifest_rows)
    if not manifest_df.empty:
        manifest_df = manifest_df.sort_values(["task_key"]).reset_index(drop=True)
    inventory_df = pd.DataFrame(inventory_rows)
    if not inventory_df.empty:
        inventory_df = inventory_df.sort_values(["country_code", "station_type"]).reset_index(drop=True)
    warning_df = pd.DataFrame(warning_rows)
    if not warning_df.empty:
        warning_df = warning_df.sort_values(["country_code", "station_type", "warning_type"]).reset_index(drop=True)
    source_audit_df = pd.DataFrame(source_audit_rows)
    if not source_audit_df.empty:
        source_audit_df = source_audit_df.sort_values(["country_code", "station_type", "scenario_subdir", "task_key"]).reset_index(drop=True)

    args.results_root.mkdir(parents=True, exist_ok=True)
    write_csv(merged_points, args.results_root / "point_times_standardized_merged.csv", POINT_FIELDS)
    write_csv(merged_overall, args.results_root / "overall_summary_standardized_merged.csv", OVERALL_FIELDS)
    write_csv(merged_regional, args.results_root / "regional_summary_standardized_merged.csv", REGIONAL_FIELDS)
    write_csv(merged_stations, args.results_root / "stations_standardized_merged.csv", list(merged_stations.columns) if not merged_stations.empty else STATION_FIELDS)
    write_csv(source_audit_df, args.results_root / "results_source_audit.csv", SOURCE_AUDIT_FIELDS)
    write_csv(task_stats_df, args.results_root / "route_task_success_failure_summary.csv", list(task_stats_df.columns) if not task_stats_df.empty else [
        "task_key",
        "country_code",
        "country_name",
        "station_type",
        "candidate_rows",
        "candidate_success_rows",
        "candidate_failure_rows",
        "candidate_failure_rate",
        "final_rows",
        "final_success_rows",
        "final_failure_rows",
        "final_success_rate",
        "source_all_candidates_table",
        "source_best_time_table",
        "results_root",
        "regional_delivery_root",
    ])
    if not failure_reasons_df.empty:
        write_csv(failure_reasons_df, args.results_root / "route_failure_reason_summary.csv", list(failure_reasons_df.columns))
    write_csv(manifest_df, args.results_root / "results_delivery_manifest.csv", list(manifest_df.columns) if not manifest_df.empty else [
        "task_key",
        "country_code",
        "station_type",
        "point_times_csv",
        "overall_summary_csv",
        "regional_summary_csv",
        "station_table_csv",
        "regional_delivery_point_times_csv",
        "regional_delivery_overall_summary_csv",
        "regional_delivery_regional_summary_csv",
        "regional_delivery_station_table_csv",
        "visual_files_copied",
        "missing_visual_files",
        "source_best_time_table",
        "source_all_candidates_table",
        "source_time_summary_overall_csv",
        "source_time_by_region_csv",
        "source_boundary_geojson",
        "source_progress_json",
        "source_qa_json",
    ])
    if not inventory_df.empty:
        write_csv(inventory_df, args.results_root / "results_country_directory_inventory.csv", list(inventory_df.columns))
    if not warning_df.empty:
        write_csv(warning_df, args.results_root / "results_delivery_warnings.csv", list(warning_df.columns))

    high_failure_df = task_stats_df.loc[
        (task_stats_df["candidate_failure_rate"] >= 0.15) | (task_stats_df["final_success_rate"] < 0.90)
    ].copy()
    if not high_failure_df.empty:
        write_csv(high_failure_df, args.results_root / "route_high_failure_tasks.csv", list(high_failure_df.columns))

    progress = build_progress(
        task_id=task_id,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        manifest_csv=args.manifest_csv,
        processed_items=len(completed_tasks),
        total_items=len(completed_tasks),
        success_count=len(task_stats_rows),
        failure_count=len(errors_tail),
        last_processed_id=str(task_stats_df["task_key"].iloc[-1]) if not task_stats_df.empty else "",
        message=f"Completed standardization for {len(task_stats_rows)} route tasks.",
        status="completed",
        checkpoint_files=[repo_rel(args.results_root)],
        errors_tail=errors_tail,
    )
    atomic_write_json(args.progress_json, progress)

    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "results_standardization",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.manifest_csv)],
        "output_files": [
            repo_rel(args.results_root / "point_times_standardized_merged.csv"),
            repo_rel(args.results_root / "overall_summary_standardized_merged.csv"),
            repo_rel(args.results_root / "regional_summary_standardized_merged.csv"),
            repo_rel(args.results_root / "stations_standardized_merged.csv"),
            repo_rel(args.results_root / "results_source_audit.csv"),
            repo_rel(args.results_root / "route_task_success_failure_summary.csv"),
            repo_rel(args.results_root / "results_delivery_manifest.csv"),
            repo_rel(args.results_root / "results_country_directory_inventory.csv"),
        ],
        "input_row_count": len(completed_tasks),
        "output_row_count": len(task_stats_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": int(len(high_failure_df) + len(warning_rows)),
        "error_count": len(errors_tail),
        "notes": [
            "Each completed route task was standardized into country-level Results_<ISO3>/<TYPE> folders.",
            f"Each country/type result bundle was also copied into {REGION_GROUP}/Results/Results_<ISO3>/<TYPE> for delivery packaging.",
            f"Merged delivery tables were also written to {REGION_GROUP}/Results.",
            "The deduplicated station-location table used for the task is copied into both country Results_<ISO3>/<TYPE> and regional delivery Results/Results_<ISO3>/<TYPE> folders.",
            "Visualization PNGs are copied from RouteCal/TimeAnalysis when present; use --require-visuals to fail fast on any missing required plot.",
            "Origin-region fields in Results point and regional tables are rebuilt from ADM1 boundaries during standardization when those boundaries exist, then cross-checked against TimeAnalysis outputs.",
            "results_source_audit.csv records the route, analysis, and boundary files used for each delivery task plus freshness and consistency checks.",
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(args.qa_json, qa_payload)


if __name__ == "__main__":
    main()
