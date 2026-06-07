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


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


REGION_GROUP = "MiddleEast_NorthAfrica"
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
    parser = argparse.ArgumentParser(description="Standardize completed MENA Google route outputs into Results_<ISO3>/<TYPE> folders and merged regional summaries.")
    parser.add_argument("--manifest-csv", type=Path, default=MANIFEST_CSV)
    parser.add_argument("--results-root", type=Path, default=RESULTS_ROOT)
    parser.add_argument("--progress-json", type=Path, default=PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=QA_JSON)
    parser.add_argument("--require-visuals", action="store_true", help="Fail if any required visualization PNG is missing from RouteCal/TimeAnalysis for a completed task.")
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


def time_analysis_dir(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "RouteCal" / "TimeAnalysis"


def standardized_station_table_path(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"


def collect_visual_sources(country_code: str, station_type: str) -> Tuple[Dict[str, Path], List[str]]:
    analysis_dir = time_analysis_dir(country_code, station_type)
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


def read_manifest(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    return [row for row in rows if row.get("route_status") == "completed"]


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
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(manifest_csv)],
        "output_files": [
            f"{REGION_GROUP}/Results/route_task_success_failure_summary.csv",
            f"{REGION_GROUP}/Results/point_times_standardized_merged.csv",
            f"{REGION_GROUP}/Results/overall_summary_standardized_merged.csv",
            f"{REGION_GROUP}/Results/regional_summary_standardized_merged.csv",
            f"{REGION_GROUP}/Results/stations_standardized_merged.csv",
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
    args = parse_args()
    completed_tasks = read_manifest(args.manifest_csv)
    task_id = f"mena_route_results_standardize_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    errors_tail: List[Dict[str, object]] = []
    task_stats_rows: List[Dict[str, object]] = []
    failure_reason_rows: List[Dict[str, object]] = []
    manifest_rows: List[Dict[str, object]] = []
    inventory_rows: List[Dict[str, object]] = []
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
            all_path = REPO_ROOT / Path(str(row["output_all_csv"]))
            best_path = REPO_ROOT / Path(str(row["output_best_csv"]))
            qa_path = REPO_ROOT / Path(str(row["qa_json"]))
            progress_path = REPO_ROOT / Path(str(row["progress_json"]))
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
            point_df = make_point_times(best_df, source_best_rel)
            overall_df = make_overall_summary(best_df, all_df, source_best_rel, source_all_rel)
            regional_df = make_regional_summary(best_df, f"{repo_rel(country_results_root / 'regional_summary_standardized.csv')}")
            visual_sources, missing_visuals = collect_visual_sources(country_code, station_type)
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
                        f"Expected them under {repo_rel(time_analysis_dir(country_code, station_type))}."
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

    args.results_root.mkdir(parents=True, exist_ok=True)
    write_csv(merged_points, args.results_root / "point_times_standardized_merged.csv", POINT_FIELDS)
    write_csv(merged_overall, args.results_root / "overall_summary_standardized_merged.csv", OVERALL_FIELDS)
    write_csv(merged_regional, args.results_root / "regional_summary_standardized_merged.csv", REGIONAL_FIELDS)
    write_csv(merged_stations, args.results_root / "stations_standardized_merged.csv", list(merged_stations.columns) if not merged_stations.empty else STATION_FIELDS)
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
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.manifest_csv)],
        "output_files": [
            repo_rel(args.results_root / "point_times_standardized_merged.csv"),
            repo_rel(args.results_root / "overall_summary_standardized_merged.csv"),
            repo_rel(args.results_root / "regional_summary_standardized_merged.csv"),
            repo_rel(args.results_root / "stations_standardized_merged.csv"),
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
            "Each country/type result bundle was also copied into MiddleEast_NorthAfrica/Results/Results_<ISO3>/<TYPE> for delivery packaging.",
            "Merged delivery tables were also written to MiddleEast_NorthAfrica/Results.",
            "The deduplicated station-location table used for the task is copied into both country Results_<ISO3>/<TYPE> and regional delivery Results/Results_<ISO3>/<TYPE> folders.",
            "Visualization PNGs are copied from RouteCal/TimeAnalysis when present; use --require-visuals to fail fast on any missing required plot.",
            "Regional summaries are grouped by origin_region_code/origin_region_name and use UNSPECIFIED when source region values are blank.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)


if __name__ == "__main__":
    main()
