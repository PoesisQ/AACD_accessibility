from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Mapping

import httpx
from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.station_acquisition.adapters import (
    STANDARD_STATION_FIELDS,
    make_station_record,
)
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    schema_hash,
    sha256_file,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
PLAN_PATH = (
    ".agent/plans/active/2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
SOURCE_ID = "clean_hydrogen_h2_stations_map"
ENTRY_URL = "https://map.h2-stations.eu/"
MAP_DATA_URL = "https://map.h2-stations.eu/ajax/hrs/map"
COUNTRIES: Dict[str, Dict[str, str]] = {
    "Belgium": {"iso3": "BEL", "region": "EU"},
    "Bulgaria": {"iso3": "BGR", "region": "EU"},
    "Czechia": {"iso3": "CZE", "region": "EU"},
    "Denmark": {"iso3": "DNK", "region": "EU"},
    "France": {"iso3": "FRA", "region": "EU"},
    "Germany": {"iso3": "DEU", "region": "EU"},
    "Greece": {"iso3": "GRC", "region": "EU"},
    "Hungary": {"iso3": "HUN", "region": "EU"},
    "Italy": {"iso3": "ITA", "region": "EU"},
    "Luxembourg": {"iso3": "LUX", "region": "EU"},
    "Netherlands": {"iso3": "NLD", "region": "EU"},
    "Poland": {"iso3": "POL", "region": "EU"},
    "Spain": {"iso3": "ESP", "region": "EU"},
    "Sweden": {"iso3": "SWE", "region": "EU"},
    "Iceland": {"iso3": "ISL", "region": "Non_EU_European_countries"},
    "Norway": {"iso3": "NOR", "region": "Non_EU_European_countries"},
    "Switzerland": {"iso3": "CHE", "region": "Non_EU_European_countries"},
    "United Kingdom": {
        "iso3": "GBR",
        "region": "Non_EU_European_countries",
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def relative(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def load_boundary(region: str, iso3: str):
    path = (
        REPO_ROOT
        / region
        / iso3
        / "MapData"
        / "Basemap"
        / "geoboundaries_gbopen_{}_adm0.geojson".format(iso3.lower())
    )
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    geometries = [
        shape(feature["geometry"])
        for feature in payload.get("features") or []
        if feature.get("geometry")
    ]
    if not geometries:
        raise ValueError("No boundary geometry for {}".format(iso3))
    return prep(unary_union(geometries)), path


def count_csv(path: Path) -> int:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def main() -> int:
    args = parse_args()
    run_dir = (
        REPO_ROOT
        / "UniversalDataSource"
        / "H2_Stations"
        / "runs"
        / args.run_id
    )
    raw_dir = run_dir / "_shared" / SOURCE_ID / "raw"
    page_path = raw_dir / "map_page.html"
    map_path = raw_dir / "hrs_map.json"
    progress_path = run_dir / "acquisition.progress.json"
    started = utc_now()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": "MULTI",
        "region_group": "EU,Non_EU_European_countries",
        "station_type": "HYD",
        "status": "running",
        "started_at_utc": started,
        "updated_at_utc": started,
        "input_files": [],
        "output_files": [],
        "total_items": len(COUNTRIES),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "H2-Stations public map acquisition started.",
        "exec_plan_path": PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    try:
        with httpx.Client(
            follow_redirects=True,
            timeout=120,
            headers={"User-Agent": "AAACDEIM station-source research/1.0"},
        ) as client:
            page_response = client.get(ENTRY_URL)
            page_response.raise_for_status()
            map_response = client.get(MAP_DATA_URL)
            map_response.raise_for_status()
        payload = map_response.json()
        source_rows = payload.get("hrs") or []
        if not args.dry_run:
            if page_path.exists() or map_path.exists():
                raise FileExistsError(
                    "Immutable H2-Stations raw evidence already exists"
                )
            raw_dir.mkdir(parents=True, exist_ok=True)
            page_path.write_bytes(page_response.content)
            map_path.write_bytes(map_response.content)
        if len(source_rows) < 100:
            raise ValueError(
                "Unexpected H2-Stations row drop: {}".format(len(source_rows))
            )
        raw_ids = [str(row.get("hrs_id") or "") for row in source_rows]
        if any(not value for value in raw_ids) or len(raw_ids) != len(set(raw_ids)):
            raise ValueError("H2-Stations HRS IDs are missing or duplicated")
        unknown_countries = sorted(
            {
                str((row.get("country") or {}).get("name") or "")
                for row in source_rows
                if str((row.get("country") or {}).get("name") or "")
                not in COUNTRIES
            }
        )
        if unknown_countries:
            raise ValueError(
                "Unmapped H2-Stations countries: {}".format(unknown_countries)
            )
        grouped: Dict[str, List[Mapping[str, Any]]] = {}
        for row in source_rows:
            country_name = str((row.get("country") or {}).get("name") or "")
            grouped.setdefault(country_name, []).append(row)
        outputs: List[str] = []
        result_rows: List[Dict[str, Any]] = []
        for country_name, spec in COUNTRIES.items():
            iso3, region = spec["iso3"], spec["region"]
            preferred, boundary_path = load_boundary(region, iso3)
            rejected: Counter = Counter()
            rows: List[Dict[str, Any]] = []
            for row in grouped.get(country_name, []):
                if row.get("operation_status") != "IN_PUBLIC_OPERATION":
                    rejected["not_in_public_operation"] += 1
                    continue
                geolocation = row.get("geolocation") or {}
                try:
                    lon = float(geolocation.get("longitude"))
                    lat = float(geolocation.get("latitude"))
                except (TypeError, ValueError):
                    rejected["invalid_coordinate"] += 1
                    continue
                if not (-180 <= lon <= 180 and -90 <= lat <= 90):
                    rejected["invalid_coordinate"] += 1
                    continue
                if not preferred.covers(Point(lon, lat)):
                    rejected["outside_adm0"] += 1
                    continue
                entrance = row.get("entrance_geolocation") or {}
                rows.append(
                    make_station_record(
                        run_id=args.run_id,
                        country_name=country_name,
                        iso3=iso3,
                        facility_type="HYD",
                        source_id=SOURCE_ID,
                        source_table=(
                            relative(map_path)
                            if not args.dry_run
                            else "runtime-only/h2_stations_map"
                        ),
                        source_url=ENTRY_URL,
                        source_record_id=row.get("hrs_id"),
                        name=row.get("name"),
                        lon=lon,
                        lat=lat,
                        address=", ".join(
                            value
                            for value in (
                                str(row.get("city") or "").strip(),
                                country_name,
                            )
                            if value
                        ),
                        region1="",
                        region2=row.get("city"),
                        category="public hydrogen refuelling station",
                        source_updated_at="",
                        attributes={
                            "platform_operator": (
                                "Clean Hydrogen Joint Undertaking"
                            ),
                            "operation_status": row.get("operation_status"),
                            "dispensers": row.get("dispensers") or {},
                            "entrance_latitude": entrance.get("latitude"),
                            "entrance_longitude": entrance.get("longitude"),
                            "coverage_scope": "EUROPEAN_REFERENCE_PLATFORM",
                        },
                    )
                )
            target = (
                REPO_ROOT
                / region
                / iso3
                / "HYD"
                / "Stations"
                / "stations_{}_hyd_{}_standardized.csv".format(
                    iso3.lower(), SOURCE_ID
                )
            )
            if target.exists() and not args.overwrite and not args.dry_run:
                raise FileExistsError("{} exists; use --overwrite".format(target))
            if not args.dry_run:
                write_csv(target, STANDARD_STATION_FIELDS, rows)
                outputs.append(relative(target))
                source_dir = run_dir / iso3 / "HYD" / SOURCE_ID
                raw_files = [relative(page_path), relative(map_path)]
                manifest = {
                    "raw_files": raw_files,
                    "source_id": SOURCE_ID,
                    "country_iso3": iso3,
                    "facility_type": "HYD",
                    "status": "completed",
                    "retrieved_at_utc": utc_now(),
                    "entry_url": ENTRY_URL,
                    "auth_mode": "none",
                    "raw_sha256": {
                        relative(page_path): sha256_file(page_path),
                        relative(map_path): sha256_file(map_path),
                    },
                    "record_count_raw": len(grouped.get(country_name, [])),
                    "record_count_parsed": len(rows),
                    "accepted_coordinate_rows": len(rows),
                    "address_only_rows": 0,
                    "rejected_coordinate_rows": sum(rejected.values()),
                    "rejection_counts": dict(rejected),
                    "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
                    "license_or_permission": "CC BY 4.0",
                    "partial_network_only": False,
                    "source_date_unknown": True,
                    "source_updated_at": "",
                    "output_files": [relative(target)],
                    "boundary_path": relative(boundary_path),
                    "exec_plan_path": PLAN_PATH,
                    "notes": [
                        "Only HRS rows explicitly marked IN_PUBLIC_OPERATION are accepted.",
                        "The public map's anonymous static coordinate JSON is retained; production real-time export API access is not required for station locations.",
                        "Attribution required: Clean Hydrogen Joint Undertaking, 2026.",
                    ],
                }
                atomic_write_json(source_dir / "source_manifest.json", manifest)
                atomic_write_json(
                    source_dir / "qa_summary.json",
                    {
                        "schema_version": "1.0",
                        "task_id": "{}_{}_hyd_{}".format(
                            args.run_id, iso3.lower(), SOURCE_ID
                        ),
                        "stage": "station_source_acquisition",
                        "country_code": iso3,
                        "region_group": region,
                        "station_type": "HYD",
                        "created_at_utc": utc_now(),
                        "input_files": raw_files,
                        "output_files": [relative(target)],
                        "input_row_count": len(
                            grouped.get(country_name, [])
                        ),
                        "output_row_count": len(rows),
                        "required_columns_present": True,
                        "missing_required_columns": [],
                        "invalid_coordinate_count": int(
                            rejected.get("invalid_coordinate", 0)
                            + rejected.get("outside_adm0", 0)
                        ),
                        "duplicate_count": 0,
                        "warning_count": 0,
                        "error_count": 0,
                        "rejection_counts": dict(rejected),
                        "exec_plan_path": PLAN_PATH,
                    },
                )
            result_rows.append(
                {
                    "region_group": region,
                    "country_iso3": iso3,
                    "country_name": country_name,
                    "raw_rows": len(grouped.get(country_name, [])),
                    "accepted_rows": len(rows),
                    "rejected_rows": sum(rejected.values()),
                    "output_path": relative(target),
                }
            )
            progress["processed_items"] += 1
            progress["success_count"] += 1
            progress["last_processed_id"] = iso3
            progress["updated_at_utc"] = utc_now()
            atomic_write_json(progress_path, progress)
        counts_path = run_dir / "source_counts.csv"
        if not args.dry_run:
            write_csv(
                counts_path,
                [
                    "region_group",
                    "country_iso3",
                    "country_name",
                    "raw_rows",
                    "accepted_rows",
                    "rejected_rows",
                    "output_path",
                ],
                result_rows,
            )
            outputs.append(relative(counts_path))
            for row in result_rows:
                if count_csv(REPO_ROOT / row["output_path"]) != int(
                    row["accepted_rows"]
                ):
                    raise ValueError(
                        "H2 counts manifest mismatch for {}".format(
                            row["country_iso3"]
                        )
                    )
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "output_files": outputs,
                "message": "H2-Stations public map acquisition completed.",
            }
        )
        atomic_write_json(progress_path, progress)
        atomic_write_json(
            run_dir / "acquisition.qa.json",
            {
                "schema_version": "1.0",
                "task_id": args.run_id,
                "stage": "station_source_acquisition",
                "country_code": "MULTI",
                "region_group": "EU,Non_EU_European_countries",
                "station_type": "HYD",
                "created_at_utc": utc_now(),
                "input_files": (
                    [] if args.dry_run else [relative(page_path), relative(map_path)]
                ),
                "output_files": outputs,
                "input_row_count": len(source_rows),
                "output_row_count": sum(
                    int(row["accepted_rows"]) for row in result_rows
                ),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": sum(
                    int(row["rejected_rows"]) for row in result_rows
                ),
                "duplicate_count": 0,
                "warning_count": 0,
                "error_count": 0,
                "country_results": result_rows,
                "exec_plan_path": PLAN_PATH,
            },
        )
        return 0
    except Exception as exc:
        progress.update(
            {
                "status": "failed",
                "updated_at_utc": utc_now(),
                "failure_count": progress.get("failure_count", 0) + 1,
                "errors_tail": [
                    {
                        "error": type(exc).__name__,
                        "message": str(exc)[:500],
                    }
                ],
                "message": "H2-Stations public map acquisition failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
