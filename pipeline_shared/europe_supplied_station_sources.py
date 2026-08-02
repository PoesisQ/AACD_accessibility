from __future__ import annotations

import argparse
import csv
import json
import math
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

from shapely import union_all
from shapely.geometry import Point, shape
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
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
SOURCES = ("uk_fuel_finder", "pol_eipa")


def pol_eipa_station_id(source_record_id: Any) -> str:
    return "pol_eipa_{}".format(str(source_record_id).strip())


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=SOURCES, required=True)
    parser.add_argument(
        "--run-id",
        default="europe_supplied_{}".format(
            time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        ),
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def load_adm0(region_group: str, iso3: str) -> Any:
    candidates = sorted(
        (
            REPO_ROOT / region_group / iso3 / "MapData" / "Basemap"
        ).glob("*adm0*.geojson")
    )
    if not candidates:
        raise FileNotFoundError("Missing ADM0 for {}/{}".format(region_group, iso3))
    payload = json.loads(candidates[0].read_text(encoding="utf-8"))
    geometry = union_all(
        [shape(feature["geometry"]) for feature in payload["features"]]
    )
    return prep(geometry), candidates[0]


def bool_value(value: Any) -> bool:
    return str(value).strip().casefold() in {"1", "true", "yes", "y"}


def csv_row_count(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return max(0, sum(1 for _ in csv.reader(handle)) - 1)


def snapshot_target(target: Path, run_dir: Path, overwrite: bool) -> None:
    rows: List[Dict[str, Any]] = []
    if target.exists():
        rows.append(
            {
                "path": repo_rel(target),
                "row_count": csv_row_count(target),
                "size_bytes": target.stat().st_size,
                "sha256": sha256_file(target),
            }
        )
    write_csv(
        run_dir / "pre_overwrite_targets.csv",
        ["path", "row_count", "size_bytes", "sha256"],
        rows,
    )
    if target.exists() and not overwrite:
        raise FileExistsError("Refusing overwrite without --overwrite: {}".format(target))


def write_progress(
    path: Path,
    *,
    run_id: str,
    region_group: str,
    country: str,
    station_type: str,
    status: str,
    processed: int,
    total: int,
    success: int,
    failure: int,
    message: str,
    started_at: str,
    outputs: Sequence[str] = (),
    errors: Sequence[Mapping[str, Any]] = (),
) -> None:
    atomic_write_json(
        path,
        {
            "schema_version": "1.0",
            "task_id": run_id,
            "stage": "station_source_acquisition",
            "country_code": country,
            "region_group": region_group,
            "station_type": station_type,
            "status": status,
            "started_at_utc": started_at,
            "updated_at_utc": utc_now(),
            "input_files": [],
            "output_files": list(outputs),
            "total_items": total,
            "processed_items": processed,
            "success_count": success,
            "failure_count": failure,
            "skipped_count": 0,
            "last_processed_id": country if processed else "",
            "last_origin_index": None,
            "last_station_id": None,
            "elapsed_sec": 0,
            "rate_per_min": 0,
            "estimated_remaining_sec": 0 if status == "completed" else None,
            "checkpoint_files": [],
            "errors_tail": list(errors)[-10:],
            "message": message,
            "exec_plan_path": PLAN_PATH,
        },
    )


def uk_fuel_finder(
    run_id: str, run_dir: Path, overwrite: bool, dry_run: bool
) -> Tuple[List[Dict[str, Any]], Dict[str, Any], List[Path]]:
    region_group = "Non_EU_European_countries"
    iso3 = "GBR"
    station_type = "PTR"
    source_id = "uk_fuel_finder"
    raw = next(
        (REPO_ROOT / region_group / "Sources").glob("UK Fuel Finder*.csv")
    )
    target = (
        REPO_ROOT
        / region_group
        / iso3
        / station_type
        / "Stations"
        / "stations_gbr_ptr_uk_fuel_finder_standardized.csv"
    )
    snapshot_target(target, run_dir, overwrite)
    boundary, boundary_path = load_adm0(region_group, iso3)
    accepted: Dict[str, Dict[str, Any]] = {}
    rejected = Counter()
    with raw.open("r", encoding="utf-8", newline="") as handle:
        source_rows = list(csv.DictReader(handle))
    required = {
        "forecourts.node_id",
        "forecourts.trading_name",
        "forecourts.location.latitude",
        "forecourts.location.longitude",
        "forecourts.location.address_line_1",
        "forecourts.location.postcode",
        "forecourts.temporary_closure",
        "forecourts.permanent_closure",
    }
    missing = required - set(source_rows[0] if source_rows else {})
    if missing:
        raise ValueError("UK Fuel Finder schema missing {}".format(sorted(missing)))
    for row in source_rows:
        if bool_value(row.get("forecourts.permanent_closure")):
            rejected["permanent_closure"] += 1
            continue
        if bool_value(row.get("forecourts.temporary_closure")):
            rejected["temporary_closure"] += 1
            continue
        try:
            lat = float(row["forecourts.location.latitude"])
            lon = float(row["forecourts.location.longitude"])
        except (TypeError, ValueError):
            rejected["invalid_coordinate"] += 1
            continue
        if not math.isfinite(lon) or not math.isfinite(lat):
            rejected["invalid_coordinate"] += 1
            continue
        if not boundary.covers(Point(lon, lat)):
            rejected["outside_adm0"] += 1
            continue
        record_id = str(row["forecourts.node_id"]).strip()
        address = ", ".join(
            value.strip()
            for value in (
                row.get("forecourts.location.address_line_1", ""),
                row.get("forecourts.location.address_line_2", ""),
                row.get("forecourts.location.city", ""),
                row.get("forecourts.location.county", ""),
                row.get("forecourts.location.postcode", ""),
            )
            if value and value.strip()
        )
        accepted[record_id] = make_station_record(
            run_id=run_id,
            country_name="United Kingdom",
            iso3=iso3,
            facility_type=station_type,
            source_id=source_id,
            source_table=repo_rel(raw),
            source_url=(
                "https://www.gov.uk/guidance/"
                "access-the-latest-fuel-prices-and-forecourt-data-via-api-or-email"
            ),
            source_record_id=record_id,
            name=row.get("forecourts.trading_name", ""),
            lon=lon,
            lat=lat,
            address=address,
            region1=row.get("forecourts.location.country", ""),
            region2=row.get("forecourts.location.county", ""),
            region3=row.get("forecourts.location.city", ""),
            category="petrol/diesel retail forecourt",
            source_updated_at=row.get("forecourt_update_timestamp", ""),
            attributes={
                "brand_name": row.get("forecourts.brand_name", ""),
                "is_motorway_service_station": row.get(
                    "forecourts.is_motorway_service_station", ""
                ),
                "is_supermarket_service_station": row.get(
                    "forecourts.is_supermarket_service_station", ""
                ),
                "temporary_closure": row.get("forecourts.temporary_closure", ""),
                "permanent_closure": row.get("forecourts.permanent_closure", ""),
            },
        )
    rows = sorted(
        accepted.values(),
        key=lambda row: (
            row["station_name"],
            row["station_lon"],
            row["station_lat"],
            row["station_id"],
        ),
    )
    if not dry_run:
        write_csv(target, STANDARD_STATION_FIELDS, rows)
    return rows, {
        "region_group": region_group,
        "country_iso3": iso3,
        "facility_type": station_type,
        "source_id": source_id,
        "raw_rows": len(source_rows),
        "accepted_rows": len(rows),
        "rejection_counts": dict(rejected),
        "target": target,
        "boundary_path": boundary_path,
        "entry_url": (
            "https://www.gov.uk/guidance/"
            "access-the-latest-fuel-prices-and-forecourt-data-via-api-or-email"
        ),
        "license": "UK Government Fuel Finder public CSV; redistribution terms retained as source note",
    }, [raw]


def load_eipa(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def pol_eipa(
    run_id: str, run_dir: Path, overwrite: bool, dry_run: bool
) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, Any], List[Path]]:
    region_group = "EU"
    iso3 = "POL"
    source_id = "pol_eipa"
    source_root = REPO_ROOT / region_group / "Sources"
    raw_files = sorted(source_root.glob("EIPA_*.json"))
    required_names = {
        "EIPA_dictionary.json",
        "EIPA_dynamic.json",
        "EIPA_operator.json",
        "EIPA_point.json",
        "EIPA_pool.json",
        "EIPA_station.json",
    }
    if {path.name for path in raw_files} != required_names:
        raise ValueError("EIPA supplied file set is incomplete")
    payloads = {path.name: load_eipa(path) for path in raw_files}
    stations = list(payloads["EIPA_station.json"]["data"])
    points = list(payloads["EIPA_point.json"]["data"])
    pools = {
        str(row["id"]): row for row in payloads["EIPA_pool.json"]["data"]
    }
    operators = {
        str(row["id"]): row for row in payloads["EIPA_operator.json"]["data"]
    }
    dynamic = list(payloads["EIPA_dynamic.json"]["data"])
    points_by_station: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    for point in points:
        points_by_station[str(point["station_id"])].append(point)
    dynamic_by_point = {
        str(row["point_id"]): row for row in dynamic if row.get("point_id") is not None
    }
    boundary, boundary_path = load_adm0(region_group, iso3)
    type_map = {"E": "EV", "G": "CNG", "H": "HYD"}
    output: Dict[str, Dict[str, Dict[str, Any]]] = {
        station_type: {} for station_type in type_map.values()
    }
    rejected: Dict[str, Counter] = defaultdict(Counter)
    point_details: List[Dict[str, Any]] = []
    for station in stations:
        source_type = str(station.get("type", ""))
        if source_type not in type_map:
            continue
        station_type = type_map[source_type]
        if bool_value(station.get("suspended")):
            rejected[station_type]["suspended"] += 1
            continue
        try:
            lon = float(station["longitude"])
            lat = float(station["latitude"])
        except (TypeError, ValueError):
            rejected[station_type]["invalid_coordinate"] += 1
            continue
        if not boundary.covers(Point(lon, lat)):
            rejected[station_type]["outside_adm0"] += 1
            continue
        pool = pools.get(str(station.get("pool_id")), {})
        operator = operators.get(str(pool.get("operator_id")), {})
        location = dict(station.get("location") or {})
        station_points = points_by_station.get(str(station["id"]), [])
        address = ", ".join(
            str(value).strip()
            for value in (
                pool.get("street"),
                pool.get("house_number"),
                pool.get("city") or location.get("city"),
                pool.get("postal_code"),
            )
            if value not in (None, "") and str(value).strip()
        )
        detail = {
            "operator_name": operator.get("name", ""),
            "operator_code": operator.get("code", ""),
            "pool_id": station.get("pool_id"),
            "pool_code": pool.get("code", ""),
            "pool_legalized": pool.get("legalized"),
            "point_count": len(station_points),
            "point_ids": [point.get("id") for point in station_points],
            "point_codes": [point.get("code") for point in station_points],
            "dynamic_statuses": sorted(
                {
                    str(dynamic_by_point.get(str(point.get("id")), {}).get("status", ""))
                    for point in station_points
                    if dynamic_by_point.get(str(point.get("id")), {}).get("status")
                }
            ),
            "gas_connector_interfaces": sorted(
                {
                    str(value)
                    for point in station_points
                    for value in (point.get("gas_connector_interfaces") or [])
                }
            ),
            "hydrogen_refill_solutions": sorted(
                {
                    str(value)
                    for point in station_points
                    for value in (point.get("hydrogen_refill_solutions") or [])
                }
            ),
        }
        record = make_station_record(
            run_id=run_id,
            country_name="Poland",
            iso3=iso3,
            facility_type=station_type,
            source_id=source_id,
            source_table=repo_rel(source_root / "EIPA_station.json"),
            source_url="https://eipa.udt.gov.pl/reader/docs",
            source_record_id=station["id"],
            name=pool.get("name") or "EIPA station {}".format(station["id"]),
            lon=lon,
            lat=lat,
            address=address,
            region1=location.get("province", ""),
            region2=location.get("district", ""),
            region3=location.get("community", ""),
            category={"EV": "E", "CNG": "G/CNG", "HYD": "H"}[station_type],
            source_updated_at=max(
                str(station.get("ts", "")), str(pool.get("ts", ""))
            ),
            attributes=detail,
        )
        # EIPA and OpenChargeMap both use provider-local numeric identifiers.
        # Keep the native value in source_record_id but namespace the
        # canonical station_id so unrelated cross-provider rows cannot collide.
        record["station_id"] = pol_eipa_station_id(station["id"])
        output[station_type][str(station["id"])] = record
        for point in station_points:
            point_details.append(
                {
                    "station_id": station["id"],
                    "station_type": station_type,
                    "point_id": point.get("id"),
                    "point_code": point.get("code"),
                    "point_updated_at": point.get("ts"),
                    "charging_solutions_json": json.dumps(
                        point.get("charging_solutions") or [], ensure_ascii=False
                    ),
                    "connectors_json": json.dumps(
                        point.get("connectors") or [], ensure_ascii=False
                    ),
                    "fuel_types_json": json.dumps(
                        point.get("fuel_types") or [], ensure_ascii=False
                    ),
                    "gas_connector_interfaces_json": json.dumps(
                        point.get("gas_connector_interfaces") or [],
                        ensure_ascii=False,
                    ),
                    "hydrogen_refill_solutions_json": json.dumps(
                        point.get("hydrogen_refill_solutions") or [],
                        ensure_ascii=False,
                    ),
                    "dynamic_status": dynamic_by_point.get(
                        str(point.get("id")), {}
                    ).get("status", ""),
                }
            )
    rows_by_type: Dict[str, List[Dict[str, Any]]] = {}
    for station_type, keyed in output.items():
        target = (
            REPO_ROOT
            / region_group
            / iso3
            / station_type
            / "Stations"
            / "stations_pol_{}_pol_eipa_standardized.csv".format(
                station_type.lower()
            )
        )
        snapshot_target(target, run_dir / station_type, overwrite)
        rows = sorted(
            keyed.values(),
            key=lambda row: (
                row["station_name"],
                row["station_lon"],
                row["station_lat"],
                row["station_id"],
            ),
        )
        if not dry_run:
            write_csv(target, STANDARD_STATION_FIELDS, rows)
        rows_by_type[station_type] = rows
    if not dry_run:
        write_csv(
            run_dir / "parsed" / "eipa_point_details.csv",
            [
                "station_id",
                "station_type",
                "point_id",
                "point_code",
                "point_updated_at",
                "charging_solutions_json",
                "connectors_json",
                "fuel_types_json",
                "gas_connector_interfaces_json",
                "hydrogen_refill_solutions_json",
                "dynamic_status",
            ],
            point_details,
        )
    return rows_by_type, {
        "region_group": region_group,
        "country_iso3": iso3,
        "source_id": source_id,
        "raw_rows": len(stations),
        "point_rows": len(points),
        "dynamic_rows": len(dynamic),
        "accepted_by_type": {
            station_type: len(rows) for station_type, rows in rows_by_type.items()
        },
        "rejection_counts_by_type": {
            station_type: dict(counts) for station_type, counts in rejected.items()
        },
        "boundary_path": boundary_path,
        "entry_url": "https://eipa.udt.gov.pl/reader/docs",
        "license": "Official EIPA reader data supplied for project use",
    }, raw_files


def write_source_artifacts(
    *,
    run_id: str,
    run_dir: Path,
    rows_by_type: Mapping[str, Sequence[Mapping[str, Any]]],
    meta: Mapping[str, Any],
    raw_files: Sequence[Path],
    dry_run: bool,
) -> List[str]:
    output_files: List[str] = []
    raw_paths = [repo_rel(path) for path in raw_files]
    raw_hashes = {repo_rel(path): sha256_file(path) for path in raw_files}
    for station_type, rows in rows_by_type.items():
        target = (
            REPO_ROOT
            / meta["region_group"]
            / meta["country_iso3"]
            / station_type
            / "Stations"
            / "stations_{}_{}_{}_standardized.csv".format(
                meta["country_iso3"].lower(),
                station_type.lower(),
                meta["source_id"],
            )
        )
        if target.exists():
            output_files.append(repo_rel(target))
        source_dir = (
            run_dir / meta["country_iso3"] / station_type / meta["source_id"]
        )
        rejection_counts = (
            meta.get("rejection_counts_by_type", {}).get(station_type, {})
            if "rejection_counts_by_type" in meta
            else meta.get("rejection_counts", {})
        )
        manifest = {
            "raw_files": raw_paths,
            "source_id": meta["source_id"],
            "country_iso3": meta["country_iso3"],
            "facility_type": station_type,
            "status": "dry_run" if dry_run else "completed",
            "retrieved_at_utc": utc_now(),
            "entry_url": meta["entry_url"],
            "auth_mode": "supplied_file",
            "raw_sha256": raw_hashes,
            "record_count_raw": meta["raw_rows"],
            "record_count_parsed": len(rows),
            "accepted_coordinate_rows": len(rows),
            "address_only_rows": 0,
            "rejected_coordinate_rows": sum(rejection_counts.values()),
            "rejection_counts": rejection_counts,
            "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
            "license_or_permission": meta["license"],
            "partial_network_only": False,
            "source_date_unknown": False,
            "output_files": [repo_rel(target)] if target.exists() else [],
            "exec_plan_path": PLAN_PATH,
            "notes": [
                "Supplied raw files are immutable.",
                "Closed/suspended rows are excluded from the current station universe.",
            ],
        }
        atomic_write_json(source_dir / "source_manifest.json", manifest)
        atomic_write_json(
            source_dir / "qa_summary.json",
            {
                "schema_version": "1.0",
                "task_id": "{}_{}_{}_{}".format(
                    run_id,
                    meta["country_iso3"].lower(),
                    station_type.lower(),
                    meta["source_id"],
                ),
                "stage": "station_source_acquisition",
                "country_code": meta["country_iso3"],
                "region_group": meta["region_group"],
                "station_type": station_type,
                "created_at_utc": utc_now(),
                "input_files": raw_paths,
                "output_files": manifest["output_files"],
                "input_row_count": meta["raw_rows"],
                "output_row_count": len(rows),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": int(
                    rejection_counts.get("invalid_coordinate", 0)
                )
                + int(rejection_counts.get("outside_adm0", 0)),
                "duplicate_count": 0,
                "warning_count": 0,
                "error_count": 0,
                "notes": [],
                "raw_station_rows": meta["raw_rows"],
                "standardized_station_rows": len(rows),
                "deleted_or_merged_rows": 0,
                "suspected_repetition_merged": 0,
                "encoding_used": "UTF-8 JSON/CSV",
                "coordinate_validation_method": "WGS84 plus preferred local ADM0 covers",
                "station_location_manifest_path": "",
                "accepted_coordinate_rows": len(rows),
                "rejected_coordinate_rows": sum(rejection_counts.values()),
                "address_only_pending_rows": 0,
                "exec_plan_path": PLAN_PATH,
            },
        )
    return output_files


def main() -> None:
    args = parse_args()
    started = utc_now()
    region_group = (
        "Non_EU_European_countries"
        if args.source == "uk_fuel_finder"
        else "EU"
    )
    country = "GBR" if args.source == "uk_fuel_finder" else "POL"
    station_type = "PTR" if args.source == "uk_fuel_finder" else "EV,CNG,HYD"
    run_dir = (
        REPO_ROOT
        / region_group
        / "StationAcquisition"
        / "runs"
        / args.run_id
    )
    progress_path = run_dir / "acquisition.progress.json"
    write_progress(
        progress_path,
        run_id=args.run_id,
        region_group=region_group,
        country=country,
        station_type=station_type,
        status="running",
        processed=0,
        total=1,
        success=0,
        failure=0,
        message="Supplied source processing started.",
        started_at=started,
    )
    try:
        if args.source == "uk_fuel_finder":
            rows, meta, raw_files = uk_fuel_finder(
                args.run_id, run_dir, args.overwrite, args.dry_run
            )
            rows_by_type = {"PTR": rows}
        else:
            rows_by_type, meta, raw_files = pol_eipa(
                args.run_id, run_dir, args.overwrite, args.dry_run
            )
        outputs = write_source_artifacts(
            run_id=args.run_id,
            run_dir=run_dir,
            rows_by_type=rows_by_type,
            meta=meta,
            raw_files=raw_files,
            dry_run=args.dry_run,
        )
        if "rejection_counts_by_type" in meta:
            all_rejections = [
                counts
                for counts in meta.get("rejection_counts_by_type", {}).values()
            ]
        else:
            all_rejections = [meta.get("rejection_counts", {})]
        invalid_coordinate_count = sum(
            int(counts.get("invalid_coordinate", 0))
            + int(counts.get("outside_adm0", 0))
            for counts in all_rejections
        )
        atomic_write_json(
            run_dir / "acquisition.qa.json",
            {
                "schema_version": "1.0",
                "task_id": args.run_id,
                "stage": "station_source_acquisition",
                "country_code": meta["country_iso3"],
                "region_group": meta["region_group"],
                "station_type": ",".join(rows_by_type),
                "created_at_utc": utc_now(),
                "input_files": [repo_rel(path) for path in raw_files],
                "output_files": outputs,
                "input_row_count": meta["raw_rows"],
                "output_row_count": sum(len(rows) for rows in rows_by_type.values()),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": invalid_coordinate_count,
                "duplicate_count": 0,
                "warning_count": 0,
                "error_count": 0,
                "notes": ["dry_run"] if args.dry_run else [],
                "exec_plan_path": PLAN_PATH,
                "source_summary": {
                    key: value
                    for key, value in meta.items()
                    if key not in {"target", "boundary_path"}
                },
                "boundary_path": repo_rel(meta["boundary_path"]),
            },
        )
        write_progress(
            progress_path,
            run_id=args.run_id,
            region_group=region_group,
            country=country,
            station_type=station_type,
            status="completed",
            processed=1,
            total=1,
            success=1,
            failure=0,
            message="Supplied source processing completed.",
            started_at=started,
            outputs=outputs,
        )
    except Exception as exc:
        write_progress(
            progress_path,
            run_id=args.run_id,
            region_group=region_group,
            country=country,
            station_type=station_type,
            status="failed",
            processed=1,
            total=1,
            success=0,
            failure=1,
            message="Supplied source processing failed: {}".format(str(exc)[:300]),
            started_at=started,
            errors=[
                {"error_type": type(exc).__name__, "message": str(exc)[:500]}
            ],
        )
        raise


if __name__ == "__main__":
    main()
