from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shutil
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict, Iterable, List, Sequence

import numpy as np
import pandas as pd


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


REGION_GROUP = "Latin_America"
REGION_ROOT = REPO_ROOT / REGION_GROUP
POSITIVE_SCOPE = REGION_ROOT / "StationAcquisition" / "config" / "geospatial_positive_scope_manifest.csv"
SIMPOINT_MANIFEST = REGION_ROOT / "SimulatedPoints" / "latin_america_simpoints_manifest.csv"
AUTOMATION_ROOT = REGION_ROOT / "RouteAutomation"
TASK_MANIFEST = AUTOMATION_ROOT / "latin_america_route_task_manifest.csv"
BATCH_PROGRESS = AUTOMATION_ROOT / "latin_america_matching.progress.json"
BATCH_QA = AUTOMATION_ROOT / "latin_america_matching.qa.json"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"

MATCH_FIELDS = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "origin_index",
    "origin_lon",
    "origin_lat",
    "origin_region_name",
    "origin_region_code",
    "origin_road_type",
    "candidate_rank",
    "candidate_station_id",
    "candidate_station_name",
    "candidate_station_lon",
    "candidate_station_lat",
    "candidate_station_address",
    "candidate_station_region_name",
    "candidate_station_region_code",
    "straight_line_distance_km",
    "source_points_table",
    "source_station_table",
]

TASK_MANIFEST_FIELDS = [
    "task_key",
    "country_code",
    "country_name",
    "station_type",
    "timezone_name",
    "window_start_local",
    "window_end_local",
    "queue_order",
    "origin_rows",
    "station_rows",
    "candidate_rows",
    "simpoints_csv",
    "simpoints_sha256",
    "stations_csv",
    "stations_sha256",
    "matching_csv",
    "matching_sha256",
    "matching_progress_json",
    "matching_qa_json",
    "route_all_csv",
    "route_best_csv",
    "route_progress_json",
    "route_qa_json",
    "status",
    "notes",
]

COUNTRY_TIMEZONES = {
    "ARG": "America/Argentina/Buenos_Aires",
    "ATG": "America/Antigua",
    "BHS": "America/Nassau",
    "BLZ": "America/Belize",
    "BOL": "America/La_Paz",
    "BRA": "America/Sao_Paulo",
    "BRB": "America/Barbados",
    "CHL": "America/Santiago",
    "COL": "America/Bogota",
    "CRI": "America/Costa_Rica",
    "CUB": "America/Havana",
    "DMA": "America/Dominica",
    "DOM": "America/Santo_Domingo",
    "ECU": "America/Guayaquil",
    "GRD": "America/Grenada",
    "GTM": "America/Guatemala",
    "GUY": "America/Guyana",
    "HND": "America/Tegucigalpa",
    "HTI": "America/Port-au-Prince",
    "JAM": "America/Jamaica",
    "KNA": "America/St_Kitts",
    "LCA": "America/St_Lucia",
    "MEX": "America/Mexico_City",
    "NIC": "America/Managua",
    "PAN": "America/Panama",
    "PER": "America/Lima",
    "PRY": "America/Asuncion",
    "SLV": "America/El_Salvador",
    "SUR": "America/Paramaribo",
    "TTO": "America/Port_of_Spain",
    "URY": "America/Montevideo",
    "VCT": "America/St_Vincent",
    "VEN": "America/Caracas",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate exact nearest-two Haversine candidates for the explicit Latin America positive station scope."
    )
    parser.add_argument("--positive-scope", type=Path, default=POSITIVE_SCOPE)
    parser.add_argument("--simpoint-manifest", type=Path, default=SIMPOINT_MANIFEST)
    parser.add_argument("--task-manifest", type=Path, default=TASK_MANIFEST)
    parser.add_argument("--batch-progress-json", type=Path, default=BATCH_PROGRESS)
    parser.add_argument("--batch-qa-json", type=Path, default=BATCH_QA)
    parser.add_argument("--countries", nargs="*", default=[])
    parser.add_argument("--chunk-size", type=int, default=100)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument(
        "--route-run-label",
        default="",
        help="Optional safe subdirectory below RouteCal for an isolated rerun, for example OCM_20260724.",
    )
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_csv_rows(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def read_json(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def count_csv_rows(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def backup_generated(path: Path) -> Path | None:
    if not path.exists():
        return None
    suffix = timestamp_utc().replace(":", "-")
    backup = path.with_name(f"{path.stem}.backup_{suffix}{path.suffix}")
    shutil.copy2(path, backup)
    return backup


def first_non_empty(values: Iterable[object]) -> str:
    for value in values:
        text = "" if value is None else str(value).strip()
        if text and text.lower() != "nan":
            return text
    return ""


def haversine_matrix_km(
    origin_lon: np.ndarray,
    origin_lat: np.ndarray,
    station_lon: np.ndarray,
    station_lat: np.ndarray,
) -> np.ndarray:
    o_lon = np.radians(origin_lon)[:, None]
    o_lat = np.radians(origin_lat)[:, None]
    s_lon = np.radians(station_lon)[None, :]
    s_lat = np.radians(station_lat)[None, :]
    dlon = s_lon - o_lon
    dlat = s_lat - o_lat
    a = np.sin(dlat / 2.0) ** 2 + np.cos(o_lat) * np.cos(s_lat) * np.sin(dlon / 2.0) ** 2
    return 6371.0088 * 2.0 * np.arcsin(np.minimum(1.0, np.sqrt(a)))


def load_origins(path: Path, country_code: str) -> pd.DataFrame:
    frame = pd.read_csv(path, encoding="utf-8-sig", low_memory=False)
    required = {
        "country_name",
        "country_code",
        "origin_index",
        "origin_lon",
        "origin_lat",
        "origin_region_name",
        "origin_region_code",
        "origin_road_type",
    }
    missing = sorted(required - set(frame.columns))
    if missing:
        raise KeyError(f"{repo_rel(path)} missing origin columns: {missing}")
    frame = frame.copy()
    frame["origin_lon"] = pd.to_numeric(frame["origin_lon"], errors="coerce")
    frame["origin_lat"] = pd.to_numeric(frame["origin_lat"], errors="coerce")
    frame["origin_index"] = pd.to_numeric(frame["origin_index"], errors="coerce")
    if frame[["origin_lon", "origin_lat", "origin_index"]].isna().any().any():
        raise ValueError(f"{repo_rel(path)} contains invalid origin coordinates or indices.")
    if not frame["country_code"].astype(str).str.upper().eq(country_code).all():
        raise ValueError(f"{repo_rel(path)} contains a country code outside {country_code}.")
    if frame["origin_index"].duplicated().any():
        raise ValueError(f"{repo_rel(path)} contains duplicate origin_index values.")
    if not frame["origin_lon"].between(-180, 180).all() or not frame["origin_lat"].between(-90, 90).all():
        raise ValueError(f"{repo_rel(path)} contains coordinates outside longitude/latitude ranges.")
    return frame.sort_values("origin_index").reset_index(drop=True)


def load_stations(path: Path, country_code: str, station_type: str) -> pd.DataFrame:
    frame = pd.read_csv(path, encoding="utf-8-sig", low_memory=False)
    required = {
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
    }
    missing = sorted(required - set(frame.columns))
    if missing:
        raise KeyError(f"{repo_rel(path)} missing station columns: {missing}")
    frame = frame.copy()
    frame["station_lon"] = pd.to_numeric(frame["station_lon"], errors="coerce")
    frame["station_lat"] = pd.to_numeric(frame["station_lat"], errors="coerce")
    if frame[["station_lon", "station_lat"]].isna().any().any():
        raise ValueError(f"{repo_rel(path)} contains invalid station coordinates.")
    if not frame["country_code"].astype(str).str.upper().eq(country_code).all():
        raise ValueError(f"{repo_rel(path)} contains a country code outside {country_code}.")
    if not frame["station_type"].astype(str).str.upper().eq(station_type).all():
        raise ValueError(f"{repo_rel(path)} contains a station type outside {station_type}.")
    if frame["station_id"].fillna("").astype(str).str.strip().eq("").any():
        raise ValueError(f"{repo_rel(path)} contains blank station IDs.")
    if frame["station_id"].astype(str).duplicated().any():
        raise ValueError(f"{repo_rel(path)} contains duplicate station IDs.")
    if not frame["station_lon"].between(-180, 180).all() or not frame["station_lat"].between(-90, 90).all():
        raise ValueError(f"{repo_rel(path)} contains coordinates outside longitude/latitude ranges.")
    if frame.empty:
        raise ValueError(f"{repo_rel(path)} contains no stations.")
    return frame.reset_index(drop=True)


def load_scope(
    scope_path: Path,
    simpoint_manifest_path: Path,
    country_filter: Sequence[str],
    route_run_label: str = "",
) -> List[Dict[str, object]]:
    selected = {item.strip().upper() for item in country_filter if item.strip()}
    sim_rows = {row["country_code"].upper(): row for row in read_csv_rows(simpoint_manifest_path)}
    tasks: List[Dict[str, object]] = []
    seen = set()
    for position, row in enumerate(read_csv_rows(scope_path), start=1):
        country_code = str(row["country_code"]).strip().upper()
        station_type = str(row["station_type"]).strip().upper()
        task_key = f"{country_code}_{station_type}"
        if selected and country_code not in selected:
            continue
        if task_key in seen:
            raise ValueError(f"Duplicate task key in positive scope: {task_key}")
        seen.add(task_key)
        if country_code not in COUNTRY_TIMEZONES:
            raise KeyError(f"No IANA scheduling timezone is configured for {country_code}.")
        if country_code not in sim_rows:
            raise KeyError(f"No simulated-point manifest row exists for {country_code}.")
        sim_row = sim_rows[country_code]
        if sim_row.get("status") != "completed":
            raise ValueError(f"Simulated-point manifest status is not completed for {country_code}.")
        stations_csv = REGION_ROOT / country_code / station_type / "Stations" / (
            f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"
        )
        simpoints_csv = REPO_ROOT / str(sim_row["output_path"])
        task_root = REGION_ROOT / country_code / station_type
        matching_csv = task_root / "Matching" / f"nearest_{country_code.lower()}_{station_type.lower()}_two.csv"
        route_root = task_root / "RouteCal"
        if route_run_label:
            if Path(route_run_label).name != route_run_label or route_run_label in {".", ".."}:
                raise ValueError(f"Unsafe route run label: {route_run_label!r}")
            route_root = route_root / route_run_label
        tasks.append(
            {
                "task_key": task_key,
                "queue_order": position,
                "country_code": country_code,
                "station_type": station_type,
                "timezone_name": COUNTRY_TIMEZONES[country_code],
                "simpoints_csv": simpoints_csv,
                "stations_csv": stations_csv,
                "matching_csv": matching_csv,
                "matching_progress_json": matching_csv.with_suffix(".progress.json"),
                "matching_qa_json": matching_csv.with_suffix(".qa.json"),
                "route_all_csv": route_root / f"{country_code.lower()}_{station_type.lower()}_with_time_all.csv",
                "route_best_csv": route_root / f"{country_code.lower()}_{station_type.lower()}_best_time.csv",
                "route_progress_json": route_root / f"route_{country_code.lower()}_{station_type.lower()}_with_time.progress.json",
                "route_qa_json": route_root / f"route_{country_code.lower()}_{station_type.lower()}_with_time.qa.json",
            }
        )
    if not tasks:
        raise RuntimeError("The explicit positive scope resolved to zero tasks.")
    return tasks


def task_progress(
    *,
    task: Dict[str, object],
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    status: str,
    total_items: int,
    processed_items: int,
    success_count: int,
    message: str,
    last_origin_index: int | None,
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    rate = processed_items / elapsed * 60.0 if elapsed > 0 else 0.0
    remaining = max(total_items - processed_items, 0)
    eta = int(remaining / (processed_items / elapsed)) if processed_items and elapsed > 0 else None
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "nearest_matching",
        "country_code": task["country_code"],
        "region_group": REGION_GROUP,
        "station_type": task["station_type"],
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(Path(task["simpoints_csv"])), repo_rel(Path(task["stations_csv"]))],
        "output_files": [repo_rel(Path(task["matching_csv"])), repo_rel(Path(task["matching_qa_json"]))],
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "" if last_origin_index is None else f"origin_{last_origin_index}",
        "last_origin_index": last_origin_index,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(rate, 3),
        "estimated_remaining_sec": eta,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def batch_progress(
    *,
    started_at_utc: str,
    started_monotonic: float,
    status: str,
    tasks: Sequence[Dict[str, object]],
    completed: int,
    message: str,
    last_task: str,
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    rate = completed / elapsed * 60.0 if elapsed > 0 else 0.0
    remaining = max(len(tasks) - completed, 0)
    eta = int(remaining / (completed / elapsed)) if completed and elapsed > 0 else None
    return {
        "schema_version": "1.0",
        "task_id": f"latin_america_matching_{started_at_utc.replace(':', '-')}",
        "stage": "nearest_matching_batch",
        "country_code": "LATAM",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(POSITIVE_SCOPE), repo_rel(SIMPOINT_MANIFEST)],
        "output_files": [repo_rel(TASK_MANIFEST), repo_rel(BATCH_QA)],
        "total_items": len(tasks),
        "processed_items": completed,
        "success_count": completed,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": last_task,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(rate, 3),
        "estimated_remaining_sec": eta,
        "checkpoint_files": [
            repo_rel(Path(task["matching_progress_json"]))
            for task in tasks
            if Path(task["matching_progress_json"]).exists()
        ],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def validate_output(rows: Sequence[Dict[str, object]], origin_count: int, station_count: int) -> None:
    expected_per_origin = min(2, station_count)
    expected_rows = origin_count * expected_per_origin
    if len(rows) != expected_rows:
        raise ValueError(f"Candidate row count mismatch: expected={expected_rows}, actual={len(rows)}")
    grouped: Dict[int, List[Dict[str, object]]] = defaultdict(list)
    for row in rows:
        grouped[int(row["origin_index"])].append(row)
    if len(grouped) != origin_count:
        raise ValueError(f"Unique origin mismatch: expected={origin_count}, actual={len(grouped)}")
    for origin_index, group in grouped.items():
        ordered = sorted(group, key=lambda item: int(item["candidate_rank"]))
        ranks = [int(item["candidate_rank"]) for item in ordered]
        if ranks != list(range(1, expected_per_origin + 1)):
            raise ValueError(f"Rank mismatch for origin {origin_index}: {ranks}")
        distances = [float(item["straight_line_distance_km"]) for item in ordered]
        if distances != sorted(distances) or any(value < 0 for value in distances):
            raise ValueError(f"Distance order mismatch for origin {origin_index}: {distances}")


def run_task(task: Dict[str, object], chunk_size: int, overwrite: bool) -> Dict[str, object]:
    simpoints_csv = Path(task["simpoints_csv"])
    stations_csv = Path(task["stations_csv"])
    matching_csv = Path(task["matching_csv"])
    progress_json = Path(task["matching_progress_json"])
    qa_json = Path(task["matching_qa_json"])
    for required in (simpoints_csv, stations_csv):
        if not required.exists():
            raise FileNotFoundError(required)

    points_sha = sha256_file(simpoints_csv)
    stations_sha = sha256_file(stations_csv)
    existing_qa = read_json(qa_json)
    if (
        not overwrite
        and matching_csv.exists()
        and existing_qa.get("status") == "completed"
        and existing_qa.get("simpoints_sha256") == points_sha
        and existing_qa.get("stations_sha256") == stations_sha
        and existing_qa.get("matching_sha256") == sha256_file(matching_csv)
    ):
        return {
            **task,
            "country_name": str(existing_qa["country_name"]),
            "origin_rows": int(existing_qa["origin_rows"]),
            "station_rows": int(existing_qa["station_rows"]),
            "candidate_rows": int(existing_qa["candidate_rows"]),
            "simpoints_sha256": points_sha,
            "stations_sha256": stations_sha,
            "matching_sha256": str(existing_qa["matching_sha256"]),
            "status": "completed",
            "notes": "reused_fresh_completed_output",
        }

    if matching_csv.exists() and not overwrite:
        raise FileExistsError(
            f"{repo_rel(matching_csv)} exists but is not a fresh completed output; rerun with --overwrite."
        )
    if overwrite:
        for path in (matching_csv, progress_json, qa_json):
            backup_generated(path)

    country_code = str(task["country_code"])
    station_type = str(task["station_type"])
    task_id = f"nearest_{country_code.lower()}_{station_type.lower()}_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    atomic_write_json(
        progress_json,
        task_progress(
            task=task,
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            status="running",
            total_items=0,
            processed_items=0,
            success_count=0,
            message="Loading canonical simulated origins and stations.",
            last_origin_index=None,
        ),
    )
    origins = load_origins(simpoints_csv, country_code)
    stations = load_stations(stations_csv, country_code, station_type)
    origin_count = len(origins)
    station_count = len(stations)
    country_name = str(origins.iloc[0]["country_name"])
    origin_lon = origins["origin_lon"].to_numpy(dtype=float)
    origin_lat = origins["origin_lat"].to_numpy(dtype=float)
    station_lon = stations["station_lon"].to_numpy(dtype=float)
    station_lat = stations["station_lat"].to_numpy(dtype=float)
    k_used = min(2, station_count)
    output_rows: List[Dict[str, object]] = []
    last_progress_write = time.time()

    for chunk_start in range(0, origin_count, max(1, chunk_size)):
        chunk_end = min(chunk_start + max(1, chunk_size), origin_count)
        matrix = haversine_matrix_km(
            origin_lon[chunk_start:chunk_end],
            origin_lat[chunk_start:chunk_end],
            station_lon,
            station_lat,
        )
        for offset in range(chunk_end - chunk_start):
            origin_position = chunk_start + offset
            distances = matrix[offset]
            if k_used == 1:
                nearest = np.array([int(np.argmin(distances))], dtype=int)
            else:
                nearest = np.argpartition(distances, kth=k_used - 1)[:k_used]
                nearest = nearest[np.argsort(distances[nearest])]
            origin = origins.iloc[origin_position]
            for rank, station_position in enumerate(nearest.tolist(), start=1):
                station = stations.iloc[int(station_position)]
                output_rows.append(
                    {
                        "task_id": task_id,
                        "country_name": country_name,
                        "country_code": country_code,
                        "station_type": station_type,
                        "origin_index": int(origin["origin_index"]),
                        "origin_lon": float(origin["origin_lon"]),
                        "origin_lat": float(origin["origin_lat"]),
                        "origin_region_name": first_non_empty([origin.get("origin_region_name")]),
                        "origin_region_code": first_non_empty([origin.get("origin_region_code")]),
                        "origin_road_type": first_non_empty([origin.get("origin_road_type")]),
                        "candidate_rank": rank,
                        "candidate_station_id": str(station["station_id"]),
                        "candidate_station_name": first_non_empty([station.get("station_name")]),
                        "candidate_station_lon": float(station["station_lon"]),
                        "candidate_station_lat": float(station["station_lat"]),
                        "candidate_station_address": first_non_empty([station.get("station_address")]),
                        "candidate_station_region_name": first_non_empty(
                            [
                                station.get("region_level_1"),
                                station.get("region_level_2"),
                                station.get("region_level_3"),
                            ]
                        ),
                        "candidate_station_region_code": "",
                        "straight_line_distance_km": round(float(distances[int(station_position)]), 6),
                        "source_points_table": repo_rel(simpoints_csv),
                        "source_station_table": repo_rel(stations_csv),
                    }
                )
            processed = origin_position + 1
            now = time.time()
            if processed % 100 == 0 or now - last_progress_write >= 30:
                atomic_write_json(
                    progress_json,
                    task_progress(
                        task=task,
                        task_id=task_id,
                        started_at_utc=started_at_utc,
                        started_monotonic=started_monotonic,
                        status="running",
                        total_items=origin_count,
                        processed_items=processed,
                        success_count=len(output_rows),
                        message=f"Matched {processed}/{origin_count} origins.",
                        last_origin_index=int(origin["origin_index"]),
                    ),
                )
                last_progress_write = now

    output_rows.sort(key=lambda item: (int(item["origin_index"]), int(item["candidate_rank"])))
    validate_output(output_rows, origin_count, station_count)
    write_csv(matching_csv, MATCH_FIELDS, output_rows)
    if count_csv_rows(matching_csv) != len(output_rows):
        raise RuntimeError(f"Post-write row count mismatch for {repo_rel(matching_csv)}")
    matching_sha = sha256_file(matching_csv)
    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "nearest_matching",
        "country_code": country_code,
        "country_name": country_name,
        "region_group": REGION_GROUP,
        "station_type": station_type,
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(simpoints_csv), repo_rel(stations_csv)],
        "output_files": [repo_rel(matching_csv)],
        "input_row_count": origin_count + station_count,
        "output_row_count": len(output_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0 if station_count >= 2 else 1,
        "error_count": 0,
        "origin_rows": origin_count,
        "station_rows": station_count,
        "candidate_rows": len(output_rows),
        "origins_with_two_candidates": origin_count if station_count >= 2 else 0,
        "origins_with_less_than_two_candidates": origin_count if station_count < 2 else 0,
        "distance_method": "haversine",
        "simpoints_sha256": points_sha,
        "stations_sha256": stations_sha,
        "matching_sha256": matching_sha,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Exact Haversine distance was computed in bounded origin blocks.",
            "Post-write checks enforce task scope, row counts, one-or-two candidates per origin, rank order, and source lineage.",
        ],
    }
    atomic_write_json(qa_json, qa_payload)
    atomic_write_json(
        progress_json,
        task_progress(
            task=task,
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            status="completed",
            total_items=origin_count,
            processed_items=origin_count,
            success_count=len(output_rows),
            message=f"Completed {origin_count} origins and {len(output_rows)} candidate rows.",
            last_origin_index=int(origins.iloc[-1]["origin_index"]),
        ),
    )
    return {
        **task,
        "country_name": country_name,
        "origin_rows": origin_count,
        "station_rows": station_count,
        "candidate_rows": len(output_rows),
        "simpoints_sha256": points_sha,
        "stations_sha256": stations_sha,
        "matching_sha256": matching_sha,
        "status": "completed",
        "notes": "generated_exact_haversine_nearest_two",
    }


def manifest_row(result: Dict[str, object]) -> Dict[str, object]:
    return {
        "task_key": result["task_key"],
        "country_code": result["country_code"],
        "country_name": result["country_name"],
        "station_type": result["station_type"],
        "timezone_name": result["timezone_name"],
        "window_start_local": "01:00",
        "window_end_local": "05:00",
        "queue_order": result["queue_order"],
        "origin_rows": result["origin_rows"],
        "station_rows": result["station_rows"],
        "candidate_rows": result["candidate_rows"],
        "simpoints_csv": repo_rel(Path(result["simpoints_csv"])),
        "simpoints_sha256": result["simpoints_sha256"],
        "stations_csv": repo_rel(Path(result["stations_csv"])),
        "stations_sha256": result["stations_sha256"],
        "matching_csv": repo_rel(Path(result["matching_csv"])),
        "matching_sha256": result["matching_sha256"],
        "matching_progress_json": repo_rel(Path(result["matching_progress_json"])),
        "matching_qa_json": repo_rel(Path(result["matching_qa_json"])),
        "route_all_csv": repo_rel(Path(result["route_all_csv"])),
        "route_best_csv": repo_rel(Path(result["route_best_csv"])),
        "route_progress_json": repo_rel(Path(result["route_progress_json"])),
        "route_qa_json": repo_rel(Path(result["route_qa_json"])),
        "status": result["status"],
        "notes": result["notes"],
    }


def main() -> None:
    args = parse_args()
    tasks = load_scope(
        args.positive_scope,
        args.simpoint_manifest,
        args.countries,
        args.route_run_label,
    )
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    atomic_write_json(
        args.batch_progress_json,
        batch_progress(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            status="running",
            tasks=tasks,
            completed=0,
            message=f"Preparing nearest-two matching for {len(tasks)} explicit tasks.",
            last_task="",
        ),
    )
    results: List[Dict[str, object]] = []
    for task in tasks:
        result = run_task(task, args.chunk_size, args.overwrite)
        results.append(result)
        write_csv(args.task_manifest, TASK_MANIFEST_FIELDS, [manifest_row(item) for item in results])
        atomic_write_json(
            args.batch_progress_json,
            batch_progress(
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                status="running",
                tasks=tasks,
                completed=len(results),
                message=f"Completed {len(results)}/{len(tasks)} matching tasks.",
                last_task=str(task["task_key"]),
            ),
        )

    rows = [manifest_row(item) for item in results]
    write_csv(args.task_manifest, TASK_MANIFEST_FIELDS, rows)
    total_origins = sum(int(item["origin_rows"]) for item in results)
    total_stations = sum(int(item["station_rows"]) for item in results)
    total_candidates = sum(int(item["candidate_rows"]) for item in results)
    qa_payload = {
        "schema_version": "1.0",
        "task_id": f"latin_america_matching_{started_at_utc.replace(':', '-')}",
        "stage": "nearest_matching_batch",
        "country_code": "LATAM",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.positive_scope), repo_rel(args.simpoint_manifest)],
        "output_files": [repo_rel(args.task_manifest)],
        "input_row_count": len(tasks),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "task_count": len(tasks),
        "origin_rows": total_origins,
        "station_rows_across_tasks": total_stations,
        "candidate_rows": total_candidates,
        "distance_method": "haversine",
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Scope comes only from the explicit positive station manifest.",
            "The task manifest freezes timezones, windows, counts, paths, and SHA-256 identities for route scheduling.",
        ],
    }
    atomic_write_json(args.batch_qa_json, qa_payload)
    atomic_write_json(
        args.batch_progress_json,
        batch_progress(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            status="completed",
            tasks=tasks,
            completed=len(results),
            message=f"Completed {len(tasks)} tasks, {total_origins} origins, and {total_candidates} candidates.",
            last_task=str(tasks[-1]["task_key"]),
        ),
    )


if __name__ == "__main__":
    main()
