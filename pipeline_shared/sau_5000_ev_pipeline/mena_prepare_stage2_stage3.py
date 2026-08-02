from __future__ import annotations

import argparse
import csv
import json
import math
import random
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import DefaultDict, Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np
import osmium
import pandas as pd
from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


REGION_GROUP = "MiddleEast_NorthAfrica"
ROAD_CSV = REPO_ROOT / "road-network-size-by-country-2026.csv"
LOG_DIR = REPO_ROOT / "Pipeline_shared" / "logs"

BATCH_PROGRESS_JSON = LOG_DIR / "mena_stage23_prepare.progress.json"
BATCH_QA_JSON = LOG_DIR / "mena_stage23_prepare.qa.json"
BATCH_MANIFEST_CSV = LOG_DIR / "mena_stage23_prepare_manifest.csv"
OSMIUM_INDEX_TYPE = "flex_mem"
SIMPOINT_OUTSIDE_WARNING_SHARE = 0.05
SIMPOINT_OUTSIDE_HARD_FAIL_SHARE = 0.30

SIMPOINT_FIELDS = [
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

SIMPOINT_STATS_FIELDS = [
    "country_code",
    "country_name",
    "highway_type",
    "highway_length_km",
    "road_km_reference",
    "point_count_raw",
    "point_count_final",
    "minimum_sample_size_used",
    "source_pbf",
    "sample_domain_method",
]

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

MANIFEST_FIELDS = [
    "stage",
    "country_code",
    "country_name",
    "station_type",
    "status",
    "road_km_reference",
    "point_count_final",
    "station_rows",
    "output_rows",
    "input_file",
    "output_file",
    "progress_file",
    "qa_file",
    "notes",
]

KEEP_HIGHWAY = {
    "motorway",
    "trunk",
    "primary",
    "secondary",
    "tertiary",
    "motorway_link",
    "trunk_link",
    "primary_link",
    "secondary_link",
    "tertiary_link",
    "residential",
    "unclassified",
    "living_street",
    "service",
    "road",
    "track",
    "cycleway",
    "busway",
    "construction",
}

COUNTRY_METADATA: Dict[str, Dict[str, object]] = {
    "DZA": {
        "name": "Algeria",
        "alpha2": "DZ",
        "sample_bbox": (-8.95, 18.90, 12.10, 37.20),
        "pbf_path": REPO_ROOT / "OSM" / "africa-260519.osm.pbf",
    },
    "LBY": {
        "name": "Libya",
        "alpha2": "LY",
        "sample_bbox": (9.20, 19.45, 25.25, 33.25),
        "pbf_path": REPO_ROOT / "OSM" / "africa-260519.osm.pbf",
    },
    "MAR": {
        "name": "Morocco",
        "alpha2": "MA",
        "sample_bbox": (-13.30, 27.75, -0.90, 35.95),
        "pbf_path": REPO_ROOT / "OSM" / "africa-260519.osm.pbf",
        "notes": "Sampling bbox excludes the Western Sahara bbox overlap so MAR and ESH points are not duplicated.",
    },
    "TUN": {
        "name": "Tunisia",
        "alpha2": "TN",
        "sample_bbox": (7.45, 30.00, 11.70, 37.60),
        "pbf_path": REPO_ROOT / "OSM" / "africa-260519.osm.pbf",
    },
    "ESH": {
        "name": "Western Sahara",
        "alpha2": "EH",
        "sample_bbox": (-17.20, 20.50, -8.60, 27.75),
        "pbf_path": REPO_ROOT / "OSM" / "africa-260519.osm.pbf",
        "notes": "No road-network reference row exists in road-network-size-by-country-2026.csv; minimum sample size is used and roads are cropped from the Africa package using the maintained ESH bbox.",
    },
    "BHR": {
        "name": "Bahrain",
        "alpha2": "BH",
        "sample_bbox": (50.20, 25.50, 50.86, 26.36),
        "pbf_path": REPO_ROOT / "OSM" / "gcc-states-260519.osm.pbf",
    },
    "EGY": {
        "name": "Egypt",
        "alpha2": "EG",
        "sample_bbox": (24.50, 21.70, 36.95, 31.70),
        "pbf_path": REPO_ROOT / "OSM" / "africa-260519.osm.pbf",
    },
    "IRN": {
        "name": "Iran",
        "alpha2": "IR",
        "sample_bbox": (44.00, 24.50, 63.50, 40.80),
        "pbf_path": REPO_ROOT / "OSM" / "iran-260519.osm.pbf",
    },
    "IRQ": {
        "name": "Iraq",
        "alpha2": "IQ",
        "sample_bbox": (38.80, 29.00, 48.80, 37.40),
        "pbf_path": REPO_ROOT / "OSM" / "iraq-260520.osm.pbf",
    },
    "ISR": {
        "name": "Israel",
        "alpha2": "IL",
        "sample_bbox": (34.20, 29.40, 35.95, 33.45),
        "pbf_path": REPO_ROOT / "OSM" / "israel-and-palestine-260519.osm.pbf",
    },
    "JOR": {
        "name": "Jordan",
        "alpha2": "JO",
        "sample_bbox": (34.90, 29.00, 39.40, 33.40),
        "pbf_path": REPO_ROOT / "OSM" / "jordan-260520.osm.pbf",
    },
    "KWT": {
        "name": "Kuwait",
        "alpha2": "KW",
        "sample_bbox": (46.50, 28.40, 48.60, 30.20),
        "pbf_path": REPO_ROOT / "OSM" / "gcc-states-260519.osm.pbf",
    },
    "LBN": {
        "name": "Lebanon",
        "alpha2": "LB",
        "sample_bbox": (35.05, 33.00, 36.65, 34.75),
        "pbf_path": REPO_ROOT / "OSM" / "lebanon-260519.osm.pbf",
    },
    "OMN": {
        "name": "Oman",
        "alpha2": "OM",
        "sample_bbox": (51.50, 16.50, 59.90, 26.50),
        "pbf_path": REPO_ROOT / "OSM" / "gcc-states-260519.osm.pbf",
    },
    "PSE": {
        "name": "Palestine",
        "alpha2": "PS",
        "sample_bbox": (34.15, 31.15, 35.60, 32.60),
        "pbf_path": REPO_ROOT / "OSM" / "israel-and-palestine-260519.osm.pbf",
    },
    "QAT": {
        "name": "Qatar",
        "alpha2": "QA",
        "sample_bbox": (50.65, 24.45, 51.85, 26.20),
        "pbf_path": REPO_ROOT / "OSM" / "gcc-states-260519.osm.pbf",
    },
    "SAU": {
        "name": "Saudi Arabia",
        "alpha2": "SA",
        "sample_bbox": (34.50, 16.00, 55.75, 32.35),
        "pbf_path": REPO_ROOT / "OSM" / "gcc-states-260519.osm.pbf",
    },
    "SYR": {
        "name": "Syria",
        "alpha2": "SY",
        "sample_bbox": (35.60, 32.30, 42.40, 37.40),
        "pbf_path": REPO_ROOT / "OSM" / "syria-260520.osm.pbf",
    },
    "TUR": {
        "name": "Turkey",
        "alpha2": "TR",
        "sample_bbox": (25.60, 35.80, 44.90, 42.20),
        "pbf_path": REPO_ROOT / "OSM" / "turkey-260520.osm.pbf",
    },
    "ARE": {
        "name": "United Arab Emirates",
        "alpha2": "AE",
        "sample_bbox": (51.40, 22.50, 56.50, 26.20),
        "pbf_path": REPO_ROOT / "OSM" / "gcc-states-260519.osm.pbf",
    },
    "YEM": {
        "name": "Yemen",
        "alpha2": "YE",
        "sample_bbox": (42.30, 12.00, 54.70, 19.10),
        "pbf_path": REPO_ROOT / "OSM" / "yemen-260519.osm.pbf",
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Prepare MENA route inputs by generating shared simulated points and nearest-two candidate tables.")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--skip-simpoints", action="store_true", help="Reuse existing simulated points/QA files and only run nearest matching.")
    parser.add_argument("--countries", nargs="*", help="Optional ISO3 filters such as JOR ARE TUR.")
    parser.add_argument("--variant-subdir-map", nargs="*", default=[], help="Optional ISO3=subdir mappings such as SAU=5000.")
    parser.add_argument("--point-count-override", nargs="*", default=[], help="Optional ISO3=count mappings such as SAU=5000.")
    parser.add_argument("--seed", type=int, default=20260521)
    parser.add_argument("--batch-progress-json", type=Path, default=BATCH_PROGRESS_JSON)
    parser.add_argument("--batch-qa-json", type=Path, default=BATCH_QA_JSON)
    parser.add_argument("--batch-manifest-csv", type=Path, default=BATCH_MANIFEST_CSV)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def read_json_if_exists(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {}
    try:
        import json

        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def count_csv_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def parse_variant_subdir_map(raw_items: Sequence[str]) -> Dict[str, str]:
    mapping: Dict[str, str] = {}
    for raw_item in raw_items:
        item = str(raw_item).strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"Variant mapping must use ISO3=subdir form. Received: {item}")
        iso3, subdir = item.split("=", 1)
        iso3 = iso3.strip().upper()
        subdir = subdir.strip().strip("/\\")
        if iso3 not in COUNTRY_METADATA:
            raise KeyError(f"Unknown ISO3 in variant mapping: {iso3}")
        if not subdir:
            raise ValueError(f"Variant subdir cannot be empty for mapping: {item}")
        mapping[iso3] = subdir.replace("\\", "/")
    return mapping


def parse_point_count_override(raw_items: Sequence[str]) -> Dict[str, int]:
    mapping: Dict[str, int] = {}
    for raw_item in raw_items:
        item = str(raw_item).strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"Point-count override must use ISO3=count form. Received: {item}")
        iso3, count_text = item.split("=", 1)
        iso3 = iso3.strip().upper()
        if iso3 not in COUNTRY_METADATA:
            raise KeyError(f"Unknown ISO3 in point-count override: {iso3}")
        count = int(count_text.strip())
        if count <= 0:
            raise ValueError(f"Point-count override must be positive for {iso3}. Received: {count}")
        mapping[iso3] = count
    return mapping


def resolve_country_root_dir(iso3: str, variant_subdir_map: Dict[str, str]) -> Path:
    base_dir = REPO_ROOT / REGION_GROUP / iso3
    variant_subdir = variant_subdir_map.get(iso3, "")
    if variant_subdir:
        return base_dir / Path(variant_subdir)
    return base_dir


def variant_suffix_text(variant_subdir: str) -> str:
    cleaned = str(variant_subdir or "").strip().strip("/\\")
    if not cleaned:
        return ""
    normalized = "_".join(part for part in cleaned.replace("\\", "/").split("/") if part)
    return f"_{normalized.lower()}"


def bbox_area(bbox: Tuple[float, float, float, float]) -> float:
    min_lon, min_lat, max_lon, max_lat = bbox
    return max(0.0, max_lon - min_lon) * max(0.0, max_lat - min_lat)


def point_in_bbox(lon: float, lat: float, bbox: Tuple[float, float, float, float]) -> bool:
    min_lon, min_lat, max_lon, max_lat = bbox
    return min_lon <= lon <= max_lon and min_lat <= lat <= max_lat


def detect_adm0_boundary(country_code: str) -> Path | None:
    boundary_dir = REPO_ROOT / REGION_GROUP / country_code / "MapData" / "Basemap"
    if not boundary_dir.exists():
        return None
    geojsons = sorted(boundary_dir.glob("*.geojson"))
    if not geojsons:
        return None
    preferred = [path for path in geojsons if "adm0" in path.name.lower()]
    return preferred[0] if preferred else geojsons[0]


def load_adm0_boundary(country_code: str) -> Tuple[object | None, object | None, Tuple[float, float, float, float] | None, Path | None, str]:
    boundary_path = detect_adm0_boundary(country_code)
    if boundary_path is None:
        return None, None, None, None, "bbox_fallback_no_adm0"
    data = json.loads(boundary_path.read_text(encoding="utf-8"))
    features = [shape(feature["geometry"]) for feature in data.get("features", []) if feature.get("geometry")]
    if not features:
        return None, None, None, boundary_path, "bbox_fallback_empty_adm0"
    merged = unary_union(features)
    return merged, prep(merged), merged.bounds, boundary_path, "adm0_polygon_segment_filter"


def point_in_sampling_domain(lon: float, lat: float, country_state: Dict[str, object]) -> bool:
    boundary_prepared = country_state.get("sample_boundary_prepared")
    boundary_bounds = country_state.get("sample_boundary_bounds")
    if boundary_prepared is not None and boundary_bounds is not None:
        min_lon, min_lat, max_lon, max_lat = boundary_bounds
        if not (min_lon <= lon <= max_lon and min_lat <= lat <= max_lat):
            return False
        return bool(boundary_prepared.covers(Point(lon, lat)))
    return point_in_bbox(lon, lat, country_state["sample_bbox"])


def haversine_km(lon1: float, lat1: float, lon2: float, lat2: float) -> float:
    radius_km = 6371.0088
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    return radius_km * 2.0 * math.asin(min(1.0, math.sqrt(a)))


def floor_point_count(road_km: Optional[float]) -> Tuple[int, float, bool]:
    minimum_used = False
    rough_points = 0.0 if road_km is None else road_km / 500.0
    floored = int(math.floor(rough_points / 1000.0) * 1000)
    if floored <= 0:
        floored = 1000
        minimum_used = True
    return floored, rough_points, minimum_used


def first_non_empty(values: Iterable[object]) -> str:
    for value in values:
        if value is None or (isinstance(value, float) and math.isnan(value)):
            text = ""
        else:
            text = str(value).strip()
        if text:
            return text
    return ""


def load_road_map() -> Dict[str, float]:
    with ROAD_CSV.open("r", encoding="utf-8-sig", newline="") as handle:
        return {
            str(row["flagCode"]).strip(): float(row["RoadNetworkSizeTotalKm_2025"])
            for row in csv.DictReader(handle)
            if str(row.get("flagCode", "")).strip()
        }


def load_positive_station_tasks(
    selected_countries: Optional[Sequence[str]] = None,
    variant_subdir_map: Optional[Dict[str, str]] = None,
) -> Tuple[List[Dict[str, object]], Dict[str, Dict[str, object]]]:
    task_rows: List[Dict[str, object]] = []
    country_rows: Dict[str, Dict[str, object]] = {}
    variant_map = variant_subdir_map or {}
    selected = {item.strip().upper() for item in (selected_countries or []) if str(item).strip()}
    for iso3, meta in COUNTRY_METADATA.items():
        if selected and iso3 not in selected:
            continue
        country_dir = resolve_country_root_dir(iso3, variant_map)
        if not country_dir.exists():
            continue
        variant_subdir = variant_map.get(iso3, "")
        positive_types: List[str] = []
        total_station_rows = 0
        for station_type in ("PTR", "EV", "CNG", "HYD"):
            stations_csv = country_dir / station_type / "Stations" / f"stations_{iso3.lower()}_{station_type.lower()}_standardized.csv"
            if not stations_csv.exists():
                continue
            with stations_csv.open("r", encoding="utf-8-sig", newline="") as handle:
                count = sum(1 for _ in csv.DictReader(handle))
            if count <= 0:
                continue
            positive_types.append(station_type)
            total_station_rows += count
            task_rows.append(
                {
                    "country_code": iso3,
                    "country_name": str(meta["name"]),
                    "station_type": station_type,
                    "variant_subdir": variant_subdir,
                    "station_rows": count,
                    "stations_csv": stations_csv,
                    "matching_csv": country_dir / station_type / "Matching" / f"nearest_{iso3.lower()}_{station_type.lower()}_two.csv",
                    "matching_progress_json": country_dir / station_type / "Matching" / f"nearest_{iso3.lower()}_{station_type.lower()}_two.progress.json",
                    "matching_qa_json": country_dir / station_type / "Matching" / f"nearest_{iso3.lower()}_{station_type.lower()}_two.qa.json",
                }
            )
        if positive_types:
            country_rows[iso3] = {
                "country_code": iso3,
                "country_name": str(meta["name"]),
                "variant_subdir": variant_subdir,
                "country_root_dir": country_dir,
                "positive_station_types": positive_types,
                "total_station_rows": total_station_rows,
                "simpoints_csv": country_dir / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.csv",
                "simpoints_stats_csv": country_dir / "Shared_SimPoints" / f"simpoints_{iso3.lower()}_stats.csv",
                "simpoints_progress_json": country_dir / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.progress.json",
                "simpoints_qa_json": country_dir / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.qa.json",
            }
    task_rows.sort(key=lambda item: (str(item["country_code"]), str(item["station_type"])))
    return task_rows, country_rows


def build_sim_progress(
    *,
    task_id: str,
    country_code: str,
    started_at_utc: str,
    started_monotonic: float,
    status: str,
    message: str,
    input_files: Sequence[str],
    output_files: Sequence[str],
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    last_processed_id: str,
    last_origin_index: Optional[int],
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
        "stage": "simulated_points",
        "country_code": country_code,
        "region_group": REGION_GROUP,
        "station_type": "ALL",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": list(input_files),
        "output_files": list(output_files),
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": failure_count,
        "skipped_count": 0,
        "last_processed_id": last_processed_id,
        "last_origin_index": last_origin_index,
        "last_station_id": "",
        "elapsed_sec": round(elapsed_sec, 2),
        "rate_per_min": round(rate_per_min, 3),
        "estimated_remaining_sec": estimated_remaining_sec,
        "checkpoint_files": list(checkpoint_files),
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
    }


def build_match_progress(
    *,
    task_id: str,
    country_code: str,
    station_type: str,
    started_at_utc: str,
    started_monotonic: float,
    status: str,
    message: str,
    input_files: Sequence[str],
    output_files: Sequence[str],
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    last_processed_id: str,
    last_origin_index: Optional[int],
    last_station_id: str,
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
        "stage": "nearest_matching",
        "country_code": country_code,
        "region_group": REGION_GROUP,
        "station_type": station_type,
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": list(input_files),
        "output_files": list(output_files),
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": failure_count,
        "skipped_count": 0,
        "last_processed_id": last_processed_id,
        "last_origin_index": last_origin_index,
        "last_station_id": last_station_id,
        "elapsed_sec": round(elapsed_sec, 2),
        "rate_per_min": round(rate_per_min, 3),
        "estimated_remaining_sec": estimated_remaining_sec,
        "checkpoint_files": list(checkpoint_files),
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
    }


def write_country_sim_progress(country_state: Dict[str, object], status: str, message: str, processed_items: int, success_count: int, failure_count: int, last_origin_index: Optional[int], errors_tail: Sequence[Dict[str, object]]) -> None:
    payload = build_sim_progress(
        task_id=str(country_state["sim_task_id"]),
        country_code=str(country_state["country_code"]),
        started_at_utc=str(country_state["sim_started_at_utc"]),
        started_monotonic=float(country_state["sim_started_monotonic"]),
        status=status,
        message=message,
        input_files=[repo_rel(Path(country_state["pbf_path"])), repo_rel(ROAD_CSV)],
        output_files=[
            repo_rel(Path(country_state["simpoints_csv"])),
            repo_rel(Path(country_state["simpoints_stats_csv"])),
            repo_rel(Path(country_state["simpoints_qa_json"])),
        ],
        total_items=int(country_state["point_count_final"]),
        processed_items=processed_items,
        success_count=success_count,
        failure_count=failure_count,
        last_processed_id=Path(str(country_state["pbf_path"])).name,
        last_origin_index=last_origin_index,
        checkpoint_files=[],
        errors_tail=errors_tail,
    )
    atomic_write_json(Path(country_state["simpoints_progress_json"]), payload)


def write_batch_progress(path: Path, payload: Dict[str, object]) -> None:
    atomic_write_json(path, payload)


def validate_existing_simpoints_for_matching(country_states: Dict[str, Dict[str, object]], manifest_rows: List[Dict[str, object]]) -> None:
    for country_state in country_states.values():
        simpoints_csv = Path(country_state["simpoints_csv"])
        simpoints_qa_json = Path(country_state["simpoints_qa_json"])
        row_count = count_csv_rows(simpoints_csv)
        expected_rows = int(country_state["point_count_final"])
        if row_count != expected_rows:
            raise RuntimeError(
                f"Cannot skip simpoints for {country_state['country_code']}: expected {expected_rows} rows in {simpoints_csv}, found {row_count}."
            )
        if not simpoints_qa_json.exists():
            raise RuntimeError(
                f"Cannot skip simpoints for {country_state['country_code']}: missing QA file {simpoints_qa_json}."
            )
        manifest_rows.append(
            {
                "stage": "simulated_points",
                "country_code": country_state["country_code"],
                "country_name": country_state["country_name"],
                "station_type": "ALL",
                "status": "completed",
                "road_km_reference": "" if country_state["road_km_reference"] is None else round(float(country_state["road_km_reference"]), 3),
                "point_count_final": expected_rows,
                "station_rows": int(country_state["total_station_rows"]),
                "output_rows": row_count,
                "input_file": repo_rel(Path(country_state["pbf_path"])),
                "output_file": repo_rel(simpoints_csv),
                "progress_file": repo_rel(Path(country_state["simpoints_progress_json"])),
                "qa_file": repo_rel(simpoints_qa_json),
                "notes": "reused_existing_simpoints_via_skip_simpoints",
            }
        )


def segment_country_code(
    lon1: float,
    lat1: float,
    lon2: float,
    lat2: float,
    ordered_countries: Sequence[Dict[str, object]],
) -> Optional[str]:
    for item in ordered_countries:
        if point_in_sampling_domain(lon1, lat1, item) and point_in_sampling_domain(lon2, lat2, item):
            return str(item["country_code"])
    return None


class PackageLengthCollector(osmium.SimpleHandler):
    def __init__(self, ordered_countries: Sequence[Dict[str, object]], progress_callback):
        super().__init__()
        self.ordered_countries = ordered_countries
        self.progress_callback = progress_callback
        self.lengths_m: DefaultDict[str, float] = defaultdict(float)
        self.highway_lengths_m: DefaultDict[Tuple[str, str], float] = defaultdict(float)
        self.segment_counts: DefaultDict[str, int] = defaultdict(int)
        self.processed_ways = 0
        self._last_report = time.time()

    def way(self, way) -> None:
        highway = way.tags.get("highway")
        if highway not in KEEP_HIGHWAY:
            return
        prev: Optional[Tuple[float, float]] = None
        for node in way.nodes:
            if not node.location.valid():
                prev = None
                continue
            current = (float(node.location.lon), float(node.location.lat))
            if prev is not None:
                country_code = segment_country_code(prev[0], prev[1], current[0], current[1], self.ordered_countries)
                if country_code:
                    seg_len_km = haversine_km(prev[0], prev[1], current[0], current[1])
                    seg_len_m = seg_len_km * 1000.0
                    if seg_len_m > 0:
                        self.lengths_m[country_code] += seg_len_m
                        self.highway_lengths_m[(country_code, highway)] += seg_len_m
                        self.segment_counts[country_code] += 1
            prev = current
        self.processed_ways += 1
        now = time.time()
        if self.processed_ways % 20000 == 0 or now - self._last_report >= 30:
            self.progress_callback(self)
            self._last_report = now


class PackagePointSampler(osmium.SimpleHandler):
    def __init__(self, ordered_countries: Sequence[Dict[str, object]], target_distances_m: Dict[str, List[float]], progress_callback):
        super().__init__()
        self.ordered_countries = ordered_countries
        self.target_distances_m = target_distances_m
        self.progress_callback = progress_callback
        self.cumulative_m: DefaultDict[str, float] = defaultdict(float)
        self.target_index: DefaultDict[str, int] = defaultdict(int)
        self.points: DefaultDict[str, List[Dict[str, object]]] = defaultdict(list)
        self.processed_ways = 0
        self._last_report = time.time()

    def way(self, way) -> None:
        highway = way.tags.get("highway")
        if highway not in KEEP_HIGHWAY:
            return
        prev: Optional[Tuple[float, float]] = None
        for node in way.nodes:
            if not node.location.valid():
                prev = None
                continue
            current = (float(node.location.lon), float(node.location.lat))
            if prev is not None:
                country_code = segment_country_code(prev[0], prev[1], current[0], current[1], self.ordered_countries)
                if country_code:
                    seg_len_km = haversine_km(prev[0], prev[1], current[0], current[1])
                    seg_len_m = seg_len_km * 1000.0
                    if seg_len_m > 0:
                        start_m = self.cumulative_m[country_code]
                        end_m = start_m + seg_len_m
                        targets = self.target_distances_m.get(country_code, [])
                        target_idx = self.target_index[country_code]
                        while target_idx < len(targets) and targets[target_idx] <= end_m:
                            fraction = max(0.0, min(1.0, (targets[target_idx] - start_m) / seg_len_m))
                            sample_lon = prev[0] + (current[0] - prev[0]) * fraction
                            sample_lat = prev[1] + (current[1] - prev[1]) * fraction
                            self.points[country_code].append(
                                {
                                    "origin_lon": round(sample_lon, 6),
                                    "origin_lat": round(sample_lat, 6),
                                    "origin_road_type": highway,
                                }
                            )
                            target_idx += 1
                        self.target_index[country_code] = target_idx
                        self.cumulative_m[country_code] = end_m
            prev = current
        self.processed_ways += 1
        now = time.time()
        if self.processed_ways % 20000 == 0 or now - self._last_report >= 30:
            self.progress_callback(self)
            self._last_report = now


def prepare_country_states(
    country_rows: Dict[str, Dict[str, object]],
    road_map: Dict[str, float],
    batch_started_at_utc: str,
    point_count_overrides: Optional[Dict[str, int]] = None,
) -> Dict[str, Dict[str, object]]:
    states: Dict[str, Dict[str, object]] = {}
    overrides = point_count_overrides or {}
    for iso3, base in country_rows.items():
        meta = COUNTRY_METADATA[iso3]
        alpha2 = str(meta["alpha2"])
        road_km = road_map.get(alpha2)
        point_count_final, point_count_raw, minimum_used = floor_point_count(road_km)
        override_value = overrides.get(iso3)
        if override_value is not None:
            point_count_final = int(override_value)
            minimum_used = False
        variant_subdir = str(base.get("variant_subdir", ""))
        variant_suffix = variant_suffix_text(variant_subdir)
        sample_boundary_geom, sample_boundary_prepared, sample_boundary_bounds, sample_boundary_geojson, coordinate_validation_method = load_adm0_boundary(iso3)
        priority_area = bbox_area(meta["sample_bbox"])
        if sample_boundary_bounds is not None:
            min_lon, min_lat, max_lon, max_lat = sample_boundary_bounds
            priority_area = max(0.0, max_lon - min_lon) * max(0.0, max_lat - min_lat)
        states[iso3] = {
            **base,
            "country_code": iso3,
            "country_name": str(meta["name"]),
            "alpha2": alpha2,
            "sample_bbox": meta["sample_bbox"],
            "sample_boundary_geometry": sample_boundary_geom,
            "sample_boundary_prepared": sample_boundary_prepared,
            "sample_boundary_bounds": sample_boundary_bounds,
            "sample_boundary_geojson": sample_boundary_geojson,
            "coordinate_validation_method": coordinate_validation_method,
            "sample_domain_priority_area": priority_area,
            "pbf_path": Path(meta["pbf_path"]),
            "notes": str(meta.get("notes", "")),
            "road_km_reference": road_km,
            "point_count_raw": point_count_raw,
            "point_count_final": point_count_final,
            "point_count_override": override_value,
            "minimum_sample_size_used": minimum_used,
            "sim_task_id": f"simpoints_{iso3.lower()}{variant_suffix}_{batch_started_at_utc.replace(':', '-')}",
            "sim_started_at_utc": batch_started_at_utc,
            "sim_started_monotonic": time.time(),
        }
    return states


def build_package_groups(country_states: Dict[str, Dict[str, object]]) -> Dict[Path, List[Dict[str, object]]]:
    grouped: DefaultDict[Path, List[Dict[str, object]]] = defaultdict(list)
    for state in country_states.values():
        grouped[Path(state["pbf_path"])].append(state)
    for pbf_path, rows in grouped.items():
        rows.sort(key=lambda item: float(item.get("sample_domain_priority_area", bbox_area(item["sample_bbox"]))))
    return dict(grouped)


def write_country_sim_qa(country_state: Dict[str, object], output_row_count: int, input_row_count: int, points_inside_boundary_count: int, points_outside_boundary_count: int, highway_lengths_km: Dict[str, float], warning_count: int, notes: List[str]) -> None:
    outside_share = (points_outside_boundary_count / output_row_count) if output_row_count else 0.0
    qa_payload = {
        "schema_version": "1.0",
        "task_id": str(country_state["sim_task_id"]),
        "stage": "simulated_points",
        "country_code": str(country_state["country_code"]),
        "region_group": REGION_GROUP,
        "station_type": "ALL",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(country_state["pbf_path"])), repo_rel(ROAD_CSV)],
        "output_files": [
            repo_rel(Path(country_state["simpoints_csv"])),
            repo_rel(Path(country_state["simpoints_stats_csv"])),
        ],
        "input_row_count": input_row_count,
        "output_row_count": output_row_count,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": points_outside_boundary_count,
        "duplicate_count": 0,
        "warning_count": warning_count,
        "error_count": 0,
        "notes": notes,
        "road_km": country_state["road_km_reference"],
        "point_count_raw": country_state["point_count_raw"],
        "point_count_final": country_state["point_count_final"],
        "point_count_rule": "road_km / 500, floored to nearest thousand, with minimum 1000 when floor result is 0 or missing.",
        "minimum_sample_size_used": bool(country_state["minimum_sample_size_used"]),
        "points_inside_boundary_count": points_inside_boundary_count,
        "points_outside_boundary_count": points_outside_boundary_count,
        "points_outside_boundary_share": round(outside_share, 6),
        "coordinate_validation_method": str(country_state["coordinate_validation_method"]),
        "sample_boundary_geojson": repo_rel(Path(country_state["sample_boundary_geojson"])) if country_state.get("sample_boundary_geojson") else "",
        "outside_share_warning_threshold": SIMPOINT_OUTSIDE_WARNING_SHARE,
        "outside_share_hard_fail_threshold": SIMPOINT_OUTSIDE_HARD_FAIL_SHARE,
        "highway_lengths_km": highway_lengths_km,
    }
    atomic_write_json(Path(country_state["simpoints_qa_json"]), qa_payload)


def generate_simpoints(
    country_states: Dict[str, Dict[str, object]],
    args: argparse.Namespace,
    batch_started_at_utc: str,
    batch_started_monotonic: float,
    batch_payload: Dict[str, object],
    manifest_rows: List[Dict[str, object]],
) -> None:
    total_countries = len(country_states)
    completed_countries = 0
    pending_country_states: Dict[str, Dict[str, object]] = {}

    for country_state in country_states.values():
        existing_progress = read_json_if_exists(Path(country_state["simpoints_progress_json"]))
        existing_rows = count_csv_rows(Path(country_state["simpoints_csv"]))
        if (
            not args.overwrite
            and existing_progress.get("status") == "completed"
            and existing_rows == int(country_state["point_count_final"])
            and Path(country_state["simpoints_qa_json"]).exists()
        ):
            manifest_rows.append(
                {
                    "stage": "simulated_points",
                    "country_code": country_state["country_code"],
                    "country_name": country_state["country_name"],
                    "station_type": "ALL",
                    "status": "completed",
                    "road_km_reference": "" if country_state["road_km_reference"] is None else round(float(country_state["road_km_reference"]), 3),
                    "point_count_final": existing_rows,
                    "station_rows": int(country_state["total_station_rows"]),
                    "output_rows": existing_rows,
                    "input_file": repo_rel(Path(country_state["pbf_path"])),
                    "output_file": repo_rel(Path(country_state["simpoints_csv"])),
                    "progress_file": repo_rel(Path(country_state["simpoints_progress_json"])),
                    "qa_file": repo_rel(Path(country_state["simpoints_qa_json"])),
                    "notes": "reused_existing_completed_output",
                }
            )
            completed_countries += 1
            continue
        pending_country_states[str(country_state["country_code"])] = country_state
        write_country_sim_progress(
            country_state,
            status="running",
            message="Queued for country-level Monte Carlo road-point sampling.",
            processed_items=0,
            success_count=0,
            failure_count=0,
            last_origin_index=None,
            errors_tail=[],
        )

    package_groups = build_package_groups(pending_country_states)

    for pbf_path, grouped_states in package_groups.items():
        if not pbf_path.exists():
            raise FileNotFoundError(f"Missing OSM PBF required for simulated points: {pbf_path}")

        def collector_callback(handler: PackageLengthCollector) -> None:
            package_summary = {
                row["country_code"]: round(handler.lengths_m.get(str(row["country_code"]), 0.0) / 1000.0, 3)
                for row in grouped_states
            }
            for row in grouped_states:
                code = str(row["country_code"])
                write_country_sim_progress(
                    row,
                    status="running",
                    message=f"Pass 1/2: measuring in-bbox road length from {pbf_path.name}.",
                    processed_items=0,
                    success_count=0,
                    failure_count=0,
                    last_origin_index=None,
                    errors_tail=[],
                )
            batch_payload.update(
                {
                    "status": "running",
                    "stage": "simulated_points",
                    "message": f"Pass 1/2 on {pbf_path.name}; measured road lengths so far: {package_summary}",
                    "processed_items": completed_countries,
                    "success_count": completed_countries,
                    "failure_count": 0,
                    "checkpoint_files": [],
                    "errors_tail": [],
                    "current_package": pbf_path.name,
                }
            )
            write_batch_progress(args.batch_progress_json, batch_payload)

        collector = PackageLengthCollector(grouped_states, collector_callback)
        collector.apply_file(str(pbf_path), locations=True, idx=OSMIUM_INDEX_TYPE)

        target_distances: Dict[str, List[float]] = {}
        random_generators: Dict[str, random.Random] = {}
        for idx, row in enumerate(grouped_states):
            code = str(row["country_code"])
            total_len = collector.lengths_m.get(code, 0.0)
            if total_len <= 0:
                raise RuntimeError(f"No usable road length was found inside the maintained sampling bbox for {code} from {pbf_path.name}.")
            rng = random.Random(args.seed + idx + sum(ord(ch) for ch in code))
            random_generators[code] = rng
            target_distances[code] = sorted(rng.random() * total_len for _ in range(int(row["point_count_final"])))

        def sampler_callback(handler: PackagePointSampler) -> None:
            package_summary = {
                row["country_code"]: len(handler.points.get(str(row["country_code"]), []))
                for row in grouped_states
            }
            for row in grouped_states:
                code = str(row["country_code"])
                points_done = len(handler.points.get(code, []))
                write_country_sim_progress(
                    row,
                    status="running",
                    message=f"Pass 2/2: sampling simulated origins from {pbf_path.name}.",
                    processed_items=points_done,
                    success_count=points_done,
                    failure_count=0,
                    last_origin_index=(points_done - 1) if points_done > 0 else None,
                    errors_tail=[],
                )
            batch_payload.update(
                {
                    "status": "running",
                    "stage": "simulated_points",
                    "message": f"Pass 2/2 on {pbf_path.name}; sampled origins so far: {package_summary}",
                    "processed_items": completed_countries,
                    "success_count": completed_countries,
                    "failure_count": 0,
                    "checkpoint_files": [],
                    "errors_tail": [],
                    "current_package": pbf_path.name,
                }
            )
            write_batch_progress(args.batch_progress_json, batch_payload)

        sampler = PackagePointSampler(grouped_states, target_distances, sampler_callback)
        sampler.apply_file(str(pbf_path), locations=True, idx=OSMIUM_INDEX_TYPE)

        for row in grouped_states:
            code = str(row["country_code"])
            points = sampler.points.get(code, [])
            expected = int(row["point_count_final"])
            if len(points) != expected:
                raise RuntimeError(f"Sample count mismatch for {code}: expected {expected}, got {len(points)}")

            sim_rows: List[Dict[str, object]] = []
            points_inside = 0
            points_outside = 0
            for idx, point in enumerate(points):
                lon = float(point["origin_lon"])
                lat = float(point["origin_lat"])
                inside = point_in_sampling_domain(lon, lat, row)
                if inside:
                    points_inside += 1
                else:
                    points_outside += 1
                sim_rows.append(
                    {
                        "task_id": row["sim_task_id"],
                        "country_name": row["country_name"],
                        "country_code": code,
                        "origin_index": idx,
                        "origin_lon": lon,
                        "origin_lat": lat,
                        "origin_region_name": "",
                        "origin_region_code": "",
                        "origin_road_type": point["origin_road_type"],
                        "road_km_reference": "" if row["road_km_reference"] is None else round(float(row["road_km_reference"]), 3),
                        "source_pbf": pbf_path.name,
                        "sample_domain_method": str(row["coordinate_validation_method"]),
                    }
                )

            sim_rows.sort(key=lambda item: int(item["origin_index"]))
            stats_rows = []
            highway_summary: Dict[str, float] = {}
            for highway in sorted({key[1] for key in collector.highway_lengths_m if key[0] == code}):
                length_km = round(collector.highway_lengths_m[(code, highway)] / 1000.0, 3)
                highway_summary[highway] = length_km
                stats_rows.append(
                    {
                        "country_code": code,
                        "country_name": row["country_name"],
                        "highway_type": highway,
                        "highway_length_km": length_km,
                        "road_km_reference": "" if row["road_km_reference"] is None else round(float(row["road_km_reference"]), 3),
                        "point_count_raw": round(float(row["point_count_raw"]), 3),
                        "point_count_final": expected,
                        "minimum_sample_size_used": bool(row["minimum_sample_size_used"]),
                        "source_pbf": pbf_path.name,
                        "sample_domain_method": str(row["coordinate_validation_method"]),
                    }
                )

            write_csv(Path(row["simpoints_csv"]), SIMPOINT_FIELDS, sim_rows)
            write_csv(Path(row["simpoints_stats_csv"]), SIMPOINT_STATS_FIELDS, stats_rows)

            qa_notes = [
                "Adapted from Pipeline_shared/sample_country_points.py but updated for the canonical MiddleEast_NorthAfrica layout, shared-package country filtering, and the current point-count rule from pipeline_workflow.md.",
                "Sampling and validation now prefer the country ADM0 boundary when available; bbox fallback is used only when no ADM0 boundary GeoJSON exists locally.",
            ]
            if row["notes"]:
                qa_notes.append(str(row["notes"]))
            outside_share = (points_outside / len(sim_rows)) if sim_rows else 0.0
            if outside_share > SIMPOINT_OUTSIDE_HARD_FAIL_SHARE:
                raise RuntimeError(
                    f"Simulated points for {code} exceed the hard-fail outside-boundary threshold: "
                    f"{points_outside}/{len(sim_rows)} ({outside_share:.1%}) outside the sampling boundary."
                )
            warning_count = 1 if row["notes"] else 0
            if outside_share > SIMPOINT_OUTSIDE_WARNING_SHARE:
                qa_notes.append(
                    f"Warning: {points_outside} of {len(sim_rows)} points ({outside_share:.1%}) fell outside the preferred sampling boundary."
                )
                warning_count += 1
            write_country_sim_qa(
                row,
                output_row_count=len(sim_rows),
                input_row_count=int(collector.segment_counts.get(code, 0)),
                points_inside_boundary_count=points_inside,
                points_outside_boundary_count=points_outside,
                highway_lengths_km=highway_summary,
                warning_count=warning_count,
                notes=qa_notes,
            )
            write_country_sim_progress(
                row,
                status="completed",
                message=f"Completed simulated points using {pbf_path.name}; {len(sim_rows)} points written.",
                processed_items=len(sim_rows),
                success_count=len(sim_rows),
                failure_count=0,
                last_origin_index=(len(sim_rows) - 1) if sim_rows else None,
                errors_tail=[],
            )

            manifest_rows.append(
                {
                    "stage": "simulated_points",
                    "country_code": code,
                    "country_name": row["country_name"],
                    "station_type": "ALL",
                    "status": "completed",
                    "road_km_reference": "" if row["road_km_reference"] is None else round(float(row["road_km_reference"]), 3),
                    "point_count_final": len(sim_rows),
                    "station_rows": int(row["total_station_rows"]),
                    "output_rows": len(sim_rows),
                    "input_file": repo_rel(pbf_path),
                    "output_file": repo_rel(Path(row["simpoints_csv"])),
                    "progress_file": repo_rel(Path(row["simpoints_progress_json"])),
                    "qa_file": repo_rel(Path(row["simpoints_qa_json"])),
                    "notes": first_non_empty([row["notes"], str(row["coordinate_validation_method"])]),
                }
            )
            completed_countries += 1
            batch_payload.update(
                {
                    "status": "running",
                    "stage": "simulated_points",
                    "message": f"Completed simulated points for {completed_countries}/{total_countries} countries.",
                    "processed_items": completed_countries,
                    "success_count": completed_countries,
                    "failure_count": 0,
                    "current_package": pbf_path.name,
                }
            )
            write_batch_progress(args.batch_progress_json, batch_payload)


def load_origin_points(points_csv: Path) -> pd.DataFrame:
    df = pd.read_csv(points_csv, encoding="utf-8-sig", low_memory=False)
    required = {"origin_index", "origin_lon", "origin_lat", "origin_region_name", "origin_region_code", "origin_road_type"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise KeyError(f"Origin points file missing required columns: {missing}")
    df = df.copy()
    df["origin_lon"] = pd.to_numeric(df["origin_lon"], errors="coerce")
    df["origin_lat"] = pd.to_numeric(df["origin_lat"], errors="coerce")
    for column in ["origin_region_name", "origin_region_code", "origin_road_type"]:
        if column in df.columns:
            df[column] = df[column].fillna("").astype(str)
    return df.dropna(subset=["origin_lon", "origin_lat"]).reset_index(drop=True)


def load_station_df(stations_csv: Path) -> Tuple[pd.DataFrame, int]:
    df = pd.read_csv(stations_csv, encoding="utf-8-sig", low_memory=False)
    required = {"station_id", "station_name", "station_lon", "station_lat", "station_address", "region_level_1", "region_level_2", "region_level_3", "source_station_table"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise KeyError(f"Station table missing required columns: {missing}")
    df = df.copy()
    df["station_lon"] = pd.to_numeric(df["station_lon"], errors="coerce")
    df["station_lat"] = pd.to_numeric(df["station_lat"], errors="coerce")
    for column in ["station_id", "station_name", "station_address", "region_level_1", "region_level_2", "region_level_3", "source_station_table"]:
        if column in df.columns:
            df[column] = df[column].fillna("").astype(str)
    invalid_before = int(df["station_lon"].isna().sum() + df["station_lat"].isna().sum())
    df = df.dropna(subset=["station_lon", "station_lat"]).reset_index(drop=True)
    return df, invalid_before


def haversine_matrix_km(origin_lon: np.ndarray, origin_lat: np.ndarray, station_lon: np.ndarray, station_lat: np.ndarray) -> np.ndarray:
    o_lon = np.radians(origin_lon)[:, None]
    o_lat = np.radians(origin_lat)[:, None]
    s_lon = np.radians(station_lon)[None, :]
    s_lat = np.radians(station_lat)[None, :]
    dlon = s_lon - o_lon
    dlat = s_lat - o_lat
    a = np.sin(dlat / 2.0) ** 2 + np.cos(o_lat) * np.cos(s_lat) * np.sin(dlon / 2.0) ** 2
    return 6371.0088 * 2.0 * np.arcsin(np.minimum(1.0, np.sqrt(a)))


def write_match_qa(
    task: Dict[str, object],
    points_csv: Path,
    stations_csv: Path,
    output_csv: Path,
    origin_rows: int,
    station_rows: int,
    candidate_rows: int,
    origins_with_two: int,
    origins_with_less_than_two: int,
    invalid_coordinate_count: int,
    warning_count: int,
    notes: List[str],
) -> None:
    qa_payload = {
        "schema_version": "1.0",
        "task_id": task["match_task_id"],
        "stage": "nearest_matching",
        "country_code": task["country_code"],
        "region_group": REGION_GROUP,
        "station_type": task["station_type"],
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(points_csv), repo_rel(stations_csv)],
        "output_files": [repo_rel(output_csv)],
        "input_row_count": origin_rows + station_rows,
        "output_row_count": candidate_rows,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": invalid_coordinate_count,
        "duplicate_count": 0,
        "warning_count": warning_count,
        "error_count": 0,
        "notes": notes,
        "unique_origins": origin_rows,
        "candidate_rows": candidate_rows,
        "origins_with_two_candidates": origins_with_two,
        "origins_with_less_than_two_candidates": origins_with_less_than_two,
        "distance_method": "haversine",
        "max_candidate_rank": min(2, station_rows),
    }
    atomic_write_json(Path(task["matching_qa_json"]), qa_payload)


def validate_matching_rows(
    rows: Sequence[Dict[str, object]],
    *,
    expected_origin_rows: int,
    station_count: int,
    expected_points_table: str,
    expected_station_table: str,
) -> List[str]:
    errors: List[str] = []
    expected_per_origin = min(2, station_count)
    if len(rows) != expected_origin_rows * expected_per_origin:
        errors.append(
            f"candidate_row_count_mismatch expected={expected_origin_rows * expected_per_origin} actual={len(rows)}"
        )
    rows_by_origin: DefaultDict[int, List[Dict[str, object]]] = defaultdict(list)
    for row in rows:
        rows_by_origin[int(row["origin_index"])].append(row)
        if str(row.get("source_points_table", "")) != expected_points_table:
            errors.append(f"source_points_table_mismatch origin_index={row['origin_index']}")
            break
        if str(row.get("source_station_table", "")) != expected_station_table:
            errors.append(f"source_station_table_mismatch origin_index={row['origin_index']}")
            break
        if not str(row.get("candidate_station_id", "")).strip():
            errors.append(f"blank_candidate_station_id origin_index={row['origin_index']}")
            break
    if len(rows_by_origin) != expected_origin_rows:
        errors.append(f"unique_origin_mismatch expected={expected_origin_rows} actual={len(rows_by_origin)}")
    for origin_index, origin_rows in rows_by_origin.items():
        if len(origin_rows) != expected_per_origin:
            errors.append(f"origin_candidate_count_mismatch origin_index={origin_index} expected={expected_per_origin} actual={len(origin_rows)}")
            continue
        ranks = sorted(int(row["candidate_rank"]) for row in origin_rows)
        if ranks != list(range(1, expected_per_origin + 1)):
            errors.append(f"candidate_rank_mismatch origin_index={origin_index} ranks={ranks}")
            continue
        distances = [float(row["straight_line_distance_km"]) for row in sorted(origin_rows, key=lambda item: int(item["candidate_rank"]))]
        if any(value < 0 for value in distances):
            errors.append(f"negative_distance origin_index={origin_index}")
            continue
        if distances != sorted(distances):
            errors.append(f"distance_order_mismatch origin_index={origin_index} distances={distances}")
            continue
    return errors


def run_matching(
    task_rows: List[Dict[str, object]],
    country_states: Dict[str, Dict[str, object]],
    args: argparse.Namespace,
    batch_started_at_utc: str,
    batch_started_monotonic: float,
    batch_payload: Dict[str, object],
    manifest_rows: List[Dict[str, object]],
) -> None:
    total_tasks = len(task_rows)
    completed_tasks = 0
    for task in task_rows:
        country_code = str(task["country_code"])
        station_type = str(task["station_type"])
        country_state = country_states[country_code]
        points_csv = Path(country_state["simpoints_csv"])
        stations_csv = Path(task["stations_csv"])
        output_csv = Path(task["matching_csv"])
        progress_json = Path(task["matching_progress_json"])
        qa_json = Path(task["matching_qa_json"])

        existing_progress = read_json_if_exists(progress_json)
        existing_rows = count_csv_rows(output_csv)
        expected_rows = int(country_state["point_count_final"]) * min(2, int(task["station_rows"]))
        if (
            not args.overwrite
            and existing_progress.get("status") == "completed"
            and existing_rows == expected_rows
            and qa_json.exists()
        ):
            manifest_rows.append(
                {
                    "stage": "nearest_matching",
                    "country_code": country_code,
                    "country_name": task["country_name"],
                    "station_type": station_type,
                    "status": "completed",
                    "road_km_reference": "" if country_state["road_km_reference"] is None else round(float(country_state["road_km_reference"]), 3),
                    "point_count_final": int(country_state["point_count_final"]),
                    "station_rows": int(task["station_rows"]),
                    "output_rows": existing_rows,
                    "input_file": repo_rel(stations_csv),
                    "output_file": repo_rel(output_csv),
                    "progress_file": repo_rel(progress_json),
                    "qa_file": repo_rel(qa_json),
                    "notes": "reused_existing_completed_output",
                }
            )
            completed_tasks += 1
            batch_payload.update(
                {
                    "status": "running",
                    "stage": "nearest_matching",
                    "message": f"Reused existing nearest matching for {completed_tasks}/{total_tasks} country/type tasks.",
                    "processed_items": completed_tasks,
                    "success_count": completed_tasks,
                    "failure_count": 0,
                    "current_package": f"{country_code}_{station_type}",
                }
            )
            write_batch_progress(args.batch_progress_json, batch_payload)
            continue

        variant_suffix = variant_suffix_text(str(country_state.get("variant_subdir", "")))
        task["match_task_id"] = f"nearest_{country_code.lower()}_{station_type.lower()}{variant_suffix}_{batch_started_at_utc.replace(':', '-')}"
        match_started_monotonic = time.time()
        match_started_at_utc = timestamp_utc()

        initial_progress = build_match_progress(
            task_id=str(task["match_task_id"]),
            country_code=country_code,
            station_type=station_type,
            started_at_utc=match_started_at_utc,
            started_monotonic=match_started_monotonic,
            status="running",
            message="Loading simulated origins and standardized stations.",
            input_files=[repo_rel(points_csv), repo_rel(stations_csv)],
            output_files=[repo_rel(output_csv), repo_rel(qa_json)],
            total_items=0,
            processed_items=0,
            success_count=0,
            failure_count=0,
            last_processed_id="",
            last_origin_index=None,
            last_station_id="",
            checkpoint_files=[],
            errors_tail=[],
        )
        atomic_write_json(progress_json, initial_progress)

        origins_df = load_origin_points(points_csv)
        stations_df, invalid_coordinate_count = load_station_df(stations_csv)
        if stations_df.empty:
            raise RuntimeError(f"No valid stations remained after coordinate validation for {country_code} {station_type}.")

        origin_lon = origins_df["origin_lon"].to_numpy(dtype=float)
        origin_lat = origins_df["origin_lat"].to_numpy(dtype=float)
        station_lon = stations_df["station_lon"].to_numpy(dtype=float)
        station_lat = stations_df["station_lat"].to_numpy(dtype=float)
        station_count = len(stations_df)
        k_used = min(2, station_count)
        total_origins = len(origins_df)

        atomic_write_json(
            progress_json,
            build_match_progress(
                task_id=str(task["match_task_id"]),
                country_code=country_code,
                station_type=station_type,
                started_at_utc=match_started_at_utc,
                started_monotonic=match_started_monotonic,
                status="running",
                message=f"Matching {total_origins} origins against {station_count} stations with Haversine distance.",
                input_files=[repo_rel(points_csv), repo_rel(stations_csv)],
                output_files=[repo_rel(output_csv), repo_rel(qa_json)],
                total_items=total_origins,
                processed_items=0,
                success_count=0,
                failure_count=0,
                last_processed_id="",
                last_origin_index=None,
                last_station_id="",
                checkpoint_files=[],
                errors_tail=[],
            ),
        )

        rows: List[Dict[str, object]] = []
        processed_origins = 0
        last_progress_write = time.time()
        errors_tail: List[Dict[str, object]] = []
        chunk_size = 100

        for chunk_start in range(0, total_origins, chunk_size):
            chunk_end = min(chunk_start + chunk_size, total_origins)
            dist_matrix = haversine_matrix_km(
                origin_lon[chunk_start:chunk_end],
                origin_lat[chunk_start:chunk_end],
                station_lon,
                station_lat,
            )

            for offset in range(chunk_end - chunk_start):
                origin_pos = chunk_start + offset
                drow = dist_matrix[offset]
                if k_used == 1:
                    nearest_idx = np.array([int(np.argmin(drow))], dtype=int)
                else:
                    nearest_idx = np.argpartition(drow, kth=k_used - 1)[:k_used]
                    nearest_idx = nearest_idx[np.argsort(drow[nearest_idx])]
                origin = origins_df.iloc[origin_pos]
                for rank, station_pos in enumerate(nearest_idx.tolist(), start=1):
                    station = stations_df.iloc[int(station_pos)]
                    rows.append(
                        {
                            "task_id": task["match_task_id"],
                            "country_name": task["country_name"],
                            "country_code": country_code,
                            "station_type": station_type,
                            "origin_index": int(origin["origin_index"]),
                            "origin_lon": float(origin["origin_lon"]),
                            "origin_lat": float(origin["origin_lat"]),
                            "origin_region_name": str(origin.get("origin_region_name", "")),
                            "origin_region_code": str(origin.get("origin_region_code", "")),
                            "origin_road_type": str(origin.get("origin_road_type", "")),
                            "candidate_rank": rank,
                            "candidate_station_id": str(station.get("station_id", "")),
                            "candidate_station_name": str(station.get("station_name", "")),
                            "candidate_station_lon": float(station["station_lon"]),
                            "candidate_station_lat": float(station["station_lat"]),
                            "candidate_station_address": str(station.get("station_address", "")),
                            "candidate_station_region_name": first_non_empty(
                                [station.get("region_level_1"), station.get("region_level_2"), station.get("region_level_3")]
                            ),
                            "candidate_station_region_code": "",
                            "straight_line_distance_km": round(float(drow[int(station_pos)]), 6),
                            "source_points_table": repo_rel(points_csv),
                            "source_station_table": repo_rel(stations_csv),
                        }
                    )
                processed_origins += 1
                now = time.time()
                if processed_origins % 100 == 0 or now - last_progress_write >= 30:
                    last_station_id = rows[-1]["candidate_station_id"] if rows else ""
                    atomic_write_json(
                        progress_json,
                        build_match_progress(
                            task_id=str(task["match_task_id"]),
                            country_code=country_code,
                            station_type=station_type,
                            started_at_utc=match_started_at_utc,
                            started_monotonic=match_started_monotonic,
                            status="running",
                            message=f"Processed {processed_origins}/{total_origins} origins for nearest-two matching.",
                            input_files=[repo_rel(points_csv), repo_rel(stations_csv)],
                            output_files=[repo_rel(output_csv), repo_rel(qa_json)],
                            total_items=total_origins,
                            processed_items=processed_origins,
                            success_count=len(rows),
                            failure_count=0,
                            last_processed_id=f"origin_{int(origin['origin_index'])}",
                            last_origin_index=int(origin["origin_index"]),
                            last_station_id=str(last_station_id),
                            checkpoint_files=[],
                            errors_tail=errors_tail,
                        ),
                    )
                    last_progress_write = now

        rows.sort(key=lambda item: (int(item["origin_index"]), int(item["candidate_rank"])))
        write_csv(output_csv, MATCH_FIELDS, rows)
        validation_errors = validate_matching_rows(
            rows,
            expected_origin_rows=total_origins,
            station_count=station_count,
            expected_points_table=repo_rel(points_csv),
            expected_station_table=repo_rel(stations_csv),
        )
        if validation_errors:
            raise RuntimeError(
                f"Nearest matching validation failed for {country_code}/{station_type}{variant_suffix}: "
                + "; ".join(validation_errors[:10])
            )

        origins_with_two = total_origins if k_used == 2 else 0
        origins_with_less_than_two = total_origins if k_used < 2 else 0
        qa_notes = [
            "Adapted from Pipeline_shared/match_nearest_two.py but updated to output the canonical nearest matching schema, use exact Haversine distance, and read the new standardized station/simpoint layouts.",
            "Post-write validation confirmed candidate row count, per-origin candidate count, candidate rank order, and source table lineage.",
        ]
        if k_used < 2:
            qa_notes.append("Fewer than two stations were available, so each origin received one candidate row.")

        write_match_qa(
            task,
            points_csv=points_csv,
            stations_csv=stations_csv,
            output_csv=output_csv,
            origin_rows=total_origins,
            station_rows=station_count,
            candidate_rows=len(rows),
            origins_with_two=origins_with_two,
            origins_with_less_than_two=origins_with_less_than_two,
            invalid_coordinate_count=invalid_coordinate_count,
            warning_count=1 if k_used < 2 else 0,
            notes=qa_notes,
        )

        final_progress = build_match_progress(
            task_id=str(task["match_task_id"]),
            country_code=country_code,
            station_type=station_type,
            started_at_utc=match_started_at_utc,
            started_monotonic=match_started_monotonic,
            status="completed",
            message=f"Completed nearest-two matching with {len(rows)} candidate rows.",
            input_files=[repo_rel(points_csv), repo_rel(stations_csv)],
            output_files=[repo_rel(output_csv), repo_rel(qa_json)],
            total_items=total_origins,
            processed_items=processed_origins,
            success_count=len(rows),
            failure_count=0,
            last_processed_id=f"origin_{int(origins_df.iloc[-1]['origin_index'])}" if total_origins else "",
            last_origin_index=int(origins_df.iloc[-1]["origin_index"]) if total_origins else None,
            last_station_id=str(rows[-1]["candidate_station_id"]) if rows else "",
            checkpoint_files=[],
            errors_tail=errors_tail,
        )
        atomic_write_json(progress_json, final_progress)

        manifest_rows.append(
            {
                "stage": "nearest_matching",
                "country_code": country_code,
                "country_name": task["country_name"],
                "station_type": station_type,
                "status": "completed",
                "road_km_reference": "" if country_state["road_km_reference"] is None else round(float(country_state["road_km_reference"]), 3),
                "point_count_final": int(country_state["point_count_final"]),
                "station_rows": int(task["station_rows"]),
                "output_rows": len(rows),
                "input_file": repo_rel(stations_csv),
                "output_file": repo_rel(output_csv),
                "progress_file": repo_rel(progress_json),
                "qa_file": repo_rel(qa_json),
                "notes": "exact_haversine_two_nearest",
            }
        )

        completed_tasks += 1
        batch_payload.update(
            {
                "status": "running",
                "stage": "nearest_matching",
                "message": f"Completed nearest matching for {completed_tasks}/{total_tasks} country/type tasks.",
                "processed_items": completed_tasks,
                "success_count": completed_tasks,
                "failure_count": 0,
                "current_package": f"{country_code}_{station_type}",
            }
        )
        write_batch_progress(args.batch_progress_json, batch_payload)


def main() -> None:
    args = parse_args()
    batch_started_at_utc = timestamp_utc()
    batch_started_monotonic = time.time()

    variant_subdir_map = parse_variant_subdir_map(args.variant_subdir_map)
    point_count_overrides = parse_point_count_override(args.point_count_override)
    road_map = load_road_map()
    task_rows, country_rows = load_positive_station_tasks(args.countries, variant_subdir_map)
    country_states = prepare_country_states(country_rows, road_map, batch_started_at_utc, point_count_overrides)

    batch_payload: Dict[str, object] = {
        "schema_version": "1.0",
        "task_id": f"mena_stage23_prepare_{batch_started_at_utc.replace(':', '-')}",
        "stage": "batch_prepare_route_inputs",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": batch_started_at_utc,
        "input_files": [repo_rel(ROAD_CSV)] + sorted({repo_rel(Path(state["pbf_path"])) for state in country_states.values() if Path(state["pbf_path"]).exists()}),
        "output_files": [repo_rel(args.batch_manifest_csv), repo_rel(args.batch_qa_json)],
        "total_items": len(country_states) + len(task_rows),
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
        "message": "Preparing MENA shared simulated points and nearest-two matching tasks.",
    }
    write_batch_progress(args.batch_progress_json, batch_payload)

    manifest_rows: List[Dict[str, object]] = []
    try:
        if args.skip_simpoints:
            validate_existing_simpoints_for_matching(country_states, manifest_rows)
            batch_payload.update(
                {
                    "status": "running",
                    "stage": "simulated_points",
                    "processed_items": len(country_states),
                    "success_count": len(country_states),
                    "failure_count": 0,
                    "message": f"Reused existing simulated points for {len(country_states)}/{len(country_states)} countries; moving to nearest matching.",
                    "current_package": "reused_existing_simpoints",
                }
            )
            write_batch_progress(args.batch_progress_json, batch_payload)
        else:
            generate_simpoints(country_states, args, batch_started_at_utc, batch_started_monotonic, batch_payload, manifest_rows)
        run_matching(task_rows, country_states, args, batch_started_at_utc, batch_started_monotonic, batch_payload, manifest_rows)
    except Exception as exc:
        batch_payload.update(
            {
                "status": "failed",
                "message": f"Failed while preparing route inputs: {exc}",
                "failure_count": int(batch_payload.get("failure_count", 0)) + 1,
                "errors_tail": [{"error": str(exc)}],
            }
        )
        write_batch_progress(args.batch_progress_json, batch_payload)
        raise

    write_csv(args.batch_manifest_csv, MANIFEST_FIELDS, manifest_rows)

    qa_payload = {
        "schema_version": "1.0",
        "task_id": str(batch_payload["task_id"]),
        "stage": "batch_prepare_route_inputs",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": timestamp_utc(),
        "input_files": batch_payload["input_files"],
        "output_files": [repo_rel(args.batch_manifest_csv)],
        "input_row_count": len(country_states) + len(task_rows),
        "output_row_count": len(manifest_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": sum(1 for row in manifest_rows if row["notes"]),
        "error_count": 0,
        "notes": [
            "Stage 2/3 preparation stops before route-time API calls. Server-side work can resume from the generated nearest_<iso3>_<type>_two.csv files.",
            "Shared_SimPoints were generated once per country and reused across all non-empty station types in MiddleEast_NorthAfrica.",
        ],
        "completed_countries": len(country_states),
        "completed_country_type_tasks": len(task_rows),
    }
    if args.skip_simpoints:
        qa_payload["notes"].append("This batch reused existing Shared_SimPoints after validating canonical row counts and the presence of each country QA file.")
    atomic_write_json(args.batch_qa_json, qa_payload)

    batch_payload.update(
        {
            "status": "completed",
            "message": f"Completed MENA stage-2/3 preparation for {len(country_states)} countries and {len(task_rows)} country/type matching tasks.",
            "processed_items": len(country_states) + len(task_rows),
            "success_count": len(country_states) + len(task_rows),
            "failure_count": 0,
            "output_files": [repo_rel(args.batch_manifest_csv), repo_rel(args.batch_qa_json)],
        }
    )
    write_batch_progress(args.batch_progress_json, batch_payload)


if __name__ == "__main__":
    main()
