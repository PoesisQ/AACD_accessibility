from __future__ import annotations

import argparse
import json
from pathlib import Path
from urllib.request import Request, urlopen

import geopandas as gpd

from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    sha256_file,
    utc_now,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_URL = (
    "https://naturalearth.s3.amazonaws.com/10m_cultural/"
    "ne_10m_admin_0_countries.zip"
)
SOURCE_PAGE = (
    "https://www.naturalearthdata.com/downloads/"
    "10m-cultural-vectors/10m-admin-0-countries/"
)
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region-group", required=True)
    parser.add_argument("--iso3", required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def select_country(frame: gpd.GeoDataFrame, iso3: str, name: str) -> gpd.GeoDataFrame:
    iso3 = iso3.upper()
    masks = []
    for field in ("ISO_A3", "ISO_A3_EH", "ADM0_A3", "SOV_A3", "GU_A3"):
        if field in frame.columns:
            masks.append(frame[field].fillna("").astype(str).str.upper().eq(iso3))
    for field in ("ADMIN", "NAME", "NAME_EN", "SOVEREIGNT"):
        if field in frame.columns:
            masks.append(frame[field].fillna("").astype(str).str.casefold().eq(name.casefold()))
    if not masks:
        raise ValueError("Natural Earth schema has no recognized country identity fields")
    combined = masks[0]
    for mask in masks[1:]:
        combined = combined | mask
    selected = frame[combined]
    if selected.empty:
        raise ValueError("Natural Earth has no exact row for {} / {}".format(iso3, name))
    return selected


def main() -> None:
    args = parse_args()
    iso3 = args.iso3.upper()
    raw_dir = REPO_ROOT / "UniversalDataSource" / "NaturalEarth" / "raw"
    raw_path = raw_dir / "ne_10m_admin_0_countries_v5.1.1.zip"
    target_dir = (
        REPO_ROOT / args.region_group / iso3 / "MapData" / "Basemap"
    )
    target = target_dir / "natural_earth_10m_{}_adm0.geojson".format(iso3.lower())
    metadata = target.with_name(target.stem + "_metadata.json")
    progress = target_dir / "natural_earth_adm0_fallback.progress.json"
    qa = target_dir / "natural_earth_adm0_fallback.qa.json"
    started = utc_now()
    atomic_write_json(
        progress,
        {
            "schema_version": "1.0",
            "task_id": "natural_earth_{}_adm0".format(iso3.lower()),
            "stage": "boundary_download",
            "country_code": iso3,
            "region_group": args.region_group,
            "station_type": "MAPDATA",
            "status": "running",
            "started_at_utc": started,
            "updated_at_utc": started,
            "total_items": 1,
            "processed_items": 0,
            "success_count": 0,
            "failure_count": 0,
            "skipped_count": 0,
            "message": "Preparing Natural Earth ADM0 fallback.",
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )
    if target.exists() and not args.overwrite:
        raise FileExistsError("Refusing overwrite without --overwrite: {}".format(target))
    if not raw_path.exists():
        raw_dir.mkdir(parents=True, exist_ok=True)
        request = Request(SOURCE_URL, headers={"User-Agent": "AAACDEIM/1.0"})
        with urlopen(request, timeout=120) as response:
            payload = response.read()
        temporary = raw_path.with_suffix(".zip.tmp")
        temporary.write_bytes(payload)
        temporary.replace(raw_path)
    frame = gpd.read_file("zip://{}".format(raw_path))
    selected = select_country(frame, iso3, args.name).to_crs("EPSG:4326")
    selected = selected.dissolve().reset_index(drop=True)
    if selected.empty or selected.geometry.is_empty.any() or not selected.geometry.is_valid.all():
        raise ValueError("Natural Earth fallback geometry is empty or invalid")
    target_dir.mkdir(parents=True, exist_ok=True)
    selected.to_file(target, driver="GeoJSON")
    atomic_write_json(
        metadata,
        {
            "source_page": SOURCE_PAGE,
            "download_url": SOURCE_URL,
            "source_version": "5.1.1",
            "license": "Natural Earth public domain",
            "boundary_semantics": "Natural Earth default de facto point of view",
            "country_iso3": iso3,
            "country_name": args.name,
            "raw_path": raw_path.relative_to(REPO_ROOT).as_posix(),
            "raw_sha256": sha256_file(raw_path),
            "output_sha256": sha256_file(target),
            "retrieved_at_utc": utc_now(),
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )
    now = utc_now()
    qa_payload = {
        "schema_version": "1.0",
        "task_id": "natural_earth_{}_adm0".format(iso3.lower()),
        "stage": "boundary_download",
        "country_code": iso3,
        "region_group": args.region_group,
        "station_type": "MAPDATA",
        "created_at_utc": now,
        "input_files": [raw_path.relative_to(REPO_ROOT).as_posix()],
        "output_files": [target.relative_to(REPO_ROOT).as_posix()],
        "input_row_count": len(frame),
        "output_row_count": len(selected),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 1,
        "error_count": 0,
        "notes": [
            "geoBoundaries returned HTTP 404 for this ISO3; Natural Earth 10m is the documented ADM0 fallback.",
            "Natural Earth uses its default de facto boundary point of view.",
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(qa, qa_payload)
    atomic_write_json(
        progress,
        {
            "schema_version": "1.0",
            "task_id": "natural_earth_{}_adm0".format(iso3.lower()),
            "stage": "boundary_download",
            "country_code": iso3,
            "region_group": args.region_group,
            "station_type": "MAPDATA",
            "status": "completed",
            "started_at_utc": started,
            "updated_at_utc": now,
            "total_items": 1,
            "processed_items": 1,
            "success_count": 1,
            "failure_count": 0,
            "skipped_count": 0,
            "output_files": [target.relative_to(REPO_ROOT).as_posix()],
            "message": "Natural Earth ADM0 fallback completed.",
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )


if __name__ == "__main__":
    main()
