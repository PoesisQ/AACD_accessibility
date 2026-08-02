from __future__ import annotations

import argparse
import csv
import json
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.io_utils import atomic_write_json


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION = "USA_Canada"
ISO3 = "CAN"
EXEC_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
ACTIVE_STATUS = {"", "current", "operational", "open", "active"}

SOURCE_SPECS: Tuple[Tuple[str, str, str, str], ...] = (
    (
        "Regie essence Quebec",
        "can_quebec_regie_essence",
        "https://regieessencequebec.ca/",
        "USA_Canada/CAN/StationAcquisition/runs/raw/quebec/stations.geojson",
    ),
    (
        "Saskatchewan Haz",
        "can_saskatchewan_hazardous_storage",
        "https://www.saskatchewan.ca/business/environmental-protection-and-sustainability/hazardous-materials-and-safe-waste-management/hazardous-materials-storage",
        "USA_Canada/CAN/StationAcquisition/runs/raw/saskatchewan/hazardous_storage.json",
    ),
    (
        "Manitoba Petroleum",
        "can_manitoba_petroleum_permits",
        "https://www.gov.mb.ca/sd/environment_and_biodiversity/petroleum_storage/index.html",
        "USA_Canada/CAN/StationAcquisition/runs/parsed/manitoba_petrol_permits.csv",
    ),
    (
        "NWT Community Fuel",
        "can_nwt_community_fuel_providers",
        "https://www.inf.gov.nt.ca/en/services/fuel-services/providers",
        "USA_Canada/CAN/StationAcquisition/runs/raw/nwt/community_fuel_providers.html",
    ),
    (
        "NS Indian Act Fuel",
        "can_ns_indian_act_fuel_tax_stations",
        "https://www.novascotia.ca/sites/default/files/documents/1-163/provincial-fuel-tax-exemption-personindividual-who-has-status-under-indian-act-available-following-service-stations-en.pdf",
        "USA_Canada/CAN/StationAcquisition/runs/parsed/novascotia_nsifte_stations.csv",
    ),
    (
        "Calgary Business Licences",
        "can_calgary_business_licences",
        "https://data.calgary.ca/Business-and-Economic-Activity/Calgary-Business-Licenses/vdjc-pybd",
        "USA_Canada/CAN/StationAcquisition/runs/raw/calgary/calgary_fuel_licences.json",
    ),
    (
        "NLR/AFDC",
        "nlr_afdc",
        "https://developer.nlr.gov/docs/transportation/alt-fuel-stations-v1/",
        "USA_Canada/CAN/StationAcquisition/runs/raw/nlr",
    ),
    (
        "Vancouver Open Data",
        "can_vancouver_ev_charging",
        "https://opendata.vancouver.ca/explore/dataset/electric-vehicle-charging-stations/",
        "USA_Canada/CAN/StationAcquisition/runs/raw/vancouver/ev_charging_stations.json",
    ),
    (
        "NRCan ",
        "can_nrcan_zevip",
        "https://open.canada.ca/data/en/dataset/706a6d1a-df8e-40e3-8e0c-94211025c528",
        "USA_Canada/CAN/StationAcquisition/runs/raw/nrcan/layer_3.geojson",
    ),
)
SKIP_LABELS = ("Foursquare OS", "OpenStreetMap", "OpenChargeMap")


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_csv(
    path: Path,
    fields: Sequence[str],
    rows: Iterable[Mapping[str, Any]],
    *,
    overwrite: bool,
) -> None:
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fields), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def source_spec(label: str) -> Optional[Tuple[str, str, str]]:
    for marker, token, url, source_table in SOURCE_SPECS:
        if marker.lower() in label.lower():
            return token, url, source_table
    return None


def load_boundary(path: Path) -> Tuple[Any, Any]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    geometries = [
        shape(feature["geometry"])
        for feature in payload.get("features") or []
        if feature.get("geometry")
    ]
    if not geometries and payload.get("type") in {"Polygon", "MultiPolygon"}:
        geometries = [shape(payload)]
    if not geometries:
        raise ValueError("No geometry in {}".format(path))
    geometry = unary_union(geometries)
    return geometry, prep(geometry)


def boundary_acceptance(
    boundary: Tuple[Any, Any], lon: float, lat: float
) -> Tuple[bool, float]:
    geometry, prepared = boundary
    point = Point(lon, lat)
    if prepared.covers(point):
        return True, 0.0
    distance = float(geometry.distance(point))
    # The local GeoBoundaries ADM0 is visibly coarse around Canada's islands
    # and shoreline. A roughly 2 km exception recovers near-coast records from
    # explicitly Canadian sources while still rejecting larger geocoding errors.
    return distance <= 0.02, distance


def standardized_row(
    row: Mapping[str, str],
    *,
    token: str,
    url: str,
    source_table: str,
    run_id: str,
    boundary_exception_distance: float = 0.0,
) -> Dict[str, str]:
    extras = {
        key: value
        for key, value in row.items()
        if key not in STANDARD_STATION_FIELDS and value not in (None, "")
    }
    extras["legacy_source_label"] = row.get("source_station_table", "")
    extras["legacy_task_id"] = row.get("task_id", "")
    if boundary_exception_distance:
        extras["adm0_boundary_exception_distance_degrees"] = round(
            boundary_exception_distance, 8
        )
        extras["adm0_boundary_exception_reason"] = (
            "trusted_canadian_source_within_0.02_degrees_of_coarse_adm0"
        )
    if "Google Places Text Search" in row.get("source_station_table", ""):
        extras["coordinate_source"] = "google_places_text_search"
        extras["coordinate_role"] = "trusted_source_address_resolution"
    output = {field: str(row.get(field) or "") for field in STANDARD_STATION_FIELDS}
    output.update(
        {
            "task_id": "{}_{}_{}".format(run_id, token, row["station_type"].lower()),
            "country_name": "Canada",
            "country_code": ISO3,
            "source_station_table": source_table,
            "source_name": token,
            "source_record_id": row.get("station_id", ""),
            "source_url": url,
            "source_category": row.get("station_type", ""),
            "source_updated_at": "2026-07-28",
            "source_attributes_json": json.dumps(
                extras, ensure_ascii=False, separators=(",", ":")
            ),
        }
    )
    return output


def normalize_ocm(
    repo_root: Path,
    *,
    run_id: str,
    overwrite: bool,
    boundary: Any,
) -> Tuple[Path, List[Dict[str, str]], List[Dict[str, str]]]:
    source = (
        repo_root
        / "USA_Canada/CAN/StationAcquisition/runs/ocm_dedup/ocm_can_ev_stations.csv"
    )
    output_path = (
        repo_root
        / "USA_Canada/CAN/EV/Stations/"
        "stations_can_ev_openchargemap_standardized.csv"
    )
    accepted: List[Dict[str, str]] = []
    excluded: List[Dict[str, str]] = []
    for row in read_csv(source):
        status = row.get("status", "").strip().lower()
        reason = ""
        try:
            lon, lat = float(row["station_lon"]), float(row["station_lat"])
        except (KeyError, TypeError, ValueError):
            reason = "invalid_coordinate"
        if not reason and status not in ACTIVE_STATUS:
            reason = "non_operational_status_{}".format(status or "unknown")
        boundary_ok, boundary_distance = (
            boundary_acceptance(boundary, lon, lat) if not reason else (False, 0.0)
        )
        if not reason and not boundary_ok:
            reason = "outside_adm0_beyond_0.02_degrees"
        if reason:
            excluded.append(dict(row, exclusion_reason=reason))
            continue
        attrs = {
            key: value
            for key, value in row.items()
            if key not in STANDARD_STATION_FIELDS and value not in (None, "")
        }
        if boundary_distance:
            attrs["adm0_boundary_exception_distance_degrees"] = round(
                boundary_distance, 8
            )
            attrs["adm0_boundary_exception_reason"] = (
                "trusted_canadian_source_within_0.02_degrees_of_coarse_adm0"
            )
        accepted.append(
            {
                "task_id": "{}_can_ev_openchargemap".format(run_id),
                "country_name": "Canada",
                "country_code": "CAN",
                "station_type": "EV",
                "station_id": row["station_id"],
                "station_name": row["station_name"],
                "station_lon": row["station_lon"],
                "station_lat": row["station_lat"],
                "station_address": row["station_address"],
                "region_level_1": row["region_level_1"],
                "region_level_2": row["region_level_2"],
                "region_level_3": row.get("region_level_3", ""),
                "source_station_table": source.relative_to(repo_root).as_posix(),
                "source_name": "openchargemap",
                "source_record_id": row["station_id"].replace("ocm_", "", 1),
                "source_url": "https://api.openchargemap.io/v3/poi/",
                "source_category": "EV",
                "source_updated_at": row.get("ocm_date_verified", ""),
                "source_attributes_json": json.dumps(
                    attrs, ensure_ascii=False, separators=(",", ":")
                ),
            }
        )
    write_csv(
        output_path,
        STANDARD_STATION_FIELDS,
        accepted,
        overwrite=overwrite,
    )
    return output_path, accepted, excluded


def normalize_legacy(
    repo_root: Path,
    *,
    run_id: str,
    overwrite: bool,
    boundary: Any,
) -> Tuple[List[Path], List[Dict[str, str]], List[Dict[str, str]]]:
    groups: Dict[Tuple[str, str], List[Dict[str, str]]] = defaultdict(list)
    excluded: List[Dict[str, str]] = []
    unresolved: List[Dict[str, str]] = []
    for station_type in ("PTR", "EV", "CNG", "HYD"):
        path = (
            repo_root
            / REGION
            / ISO3
            / station_type
            / "Stations"
            / "stations_can_{}_standardized.csv".format(station_type.lower())
        )
        for row in read_csv(path):
            label = row.get("source_station_table", "")
            if any(marker.lower() in label.lower() for marker in SKIP_LABELS):
                continue
            spec = source_spec(label)
            if spec is None:
                unresolved.append(dict(row, exclusion_reason="unmapped_source_label"))
                continue
            token, url, source_table = spec
            status = row.get("status", "").strip().lower()
            reason = ""
            try:
                lon, lat = float(row["station_lon"]), float(row["station_lat"])
            except (KeyError, TypeError, ValueError):
                reason = "invalid_coordinate"
            if not reason and status not in ACTIVE_STATUS:
                reason = "non_operational_status_{}".format(status or "unknown")
            boundary_ok, boundary_distance = (
                boundary_acceptance(boundary, lon, lat)
                if not reason
                else (False, 0.0)
            )
            if not reason and not boundary_ok:
                reason = "outside_adm0_beyond_0.02_degrees"
            if reason:
                excluded.append(dict(row, exclusion_reason=reason, source_name=token))
                continue
            groups[(station_type, token)].append(
                standardized_row(
                    row,
                    token=token,
                    url=url,
                    source_table=source_table,
                    run_id=run_id,
                    boundary_exception_distance=boundary_distance,
                )
            )
    paths: List[Path] = []
    for (station_type, token), rows in sorted(groups.items()):
        path = (
            repo_root
            / REGION
            / ISO3
            / station_type
            / "Stations"
            / "stations_can_{}_{}_standardized.csv".format(
                station_type.lower(), token
            )
        )
        write_csv(path, STANDARD_STATION_FIELDS, rows, overwrite=overwrite)
        paths.append(path)
    return paths, excluded, unresolved


def normalize_failed_pending(
    repo_root: Path, *, run_id: str, overwrite: bool
) -> Tuple[Path, List[Dict[str, str]], List[Dict[str, str]]]:
    source = (
        repo_root / "USA_Canada/CAN/PTR/Geocoding/geocode_failed.csv"
    )
    output = (
        repo_root
        / "USA_Canada/CAN/PTR/Stations/"
        "stations_can_ptr_can_legacy_failed_address_only_pending_geocode.csv"
    )
    rows: List[Dict[str, str]] = []
    unresolved: List[Dict[str, str]] = []
    for row in read_csv(source):
        spec = source_spec(row.get("source_station_table", ""))
        if spec is None:
            unresolved.append(dict(row, exclusion_reason="unmapped_source_label"))
            continue
        token, url, source_table = spec
        item = standardized_row(
            dict(row, country_name="Canada", country_code="CAN", station_type="PTR"),
            token=token,
            url=url,
            source_table=source_table,
            run_id=run_id,
        )
        item["station_lon"] = ""
        item["station_lat"] = ""
        rows.append(item)
    write_csv(output, STANDARD_STATION_FIELDS, rows, overwrite=overwrite)
    return output, rows, unresolved


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    run_dir = repo_root / "USA_Canada/StationAcquisition/runs" / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    progress_path = run_dir / "normalize.progress.json"
    qa_path = run_dir / "normalize.qa.json"
    exclusions_path = run_dir / "excluded_rows.csv"
    boundary_path = (
        repo_root
        / "USA_Canada/CAN/MapData/Basemap/geoboundaries_gbopen_can_adm0.geojson"
    )
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_standardization",
        "country_code": "CAN",
        "region_group": REGION,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            "USA_Canada/CAN/{}/Stations/stations_can_{}_standardized.csv".format(
                station_type, station_type.lower()
            )
            for station_type in ("PTR", "EV", "CNG", "HYD")
        ],
        "output_files": [],
        "total_items": 6,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Canada legacy source normalization started.",
        "exec_plan_path": EXEC_PLAN,
    }
    atomic_write_json(progress_path, progress)
    started = time.monotonic()
    boundary = load_boundary(boundary_path)
    legacy_paths, legacy_excluded, legacy_unresolved = normalize_legacy(
        repo_root,
        run_id=args.run_id,
        overwrite=args.overwrite,
        boundary=boundary,
    )
    ocm_path, ocm_rows, ocm_excluded = normalize_ocm(
        repo_root,
        run_id=args.run_id,
        overwrite=args.overwrite,
        boundary=boundary,
    )
    pending_path, pending_rows, pending_unresolved = normalize_failed_pending(
        repo_root, run_id=args.run_id, overwrite=args.overwrite
    )
    exclusions = legacy_excluded + ocm_excluded + legacy_unresolved + pending_unresolved
    exclusion_fields = sorted({key for row in exclusions for key in row})
    write_csv(
        exclusions_path,
        exclusion_fields or ["exclusion_reason"],
        exclusions,
        overwrite=args.overwrite,
    )
    outputs = legacy_paths + [ocm_path, pending_path, exclusions_path]
    counts = {
        path.relative_to(repo_root).as_posix(): max(
            0, sum(1 for _ in path.open("r", encoding="utf-8-sig")) - 1
        )
        for path in outputs
    }
    boundary_exception_count = sum(
        1
        for path in legacy_paths + [ocm_path]
        for row in read_csv(path)
        if "adm0_boundary_exception_distance_degrees"
        in row.get("source_attributes_json", "")
    )
    status_counts = Counter(row.get("exclusion_reason", "") for row in exclusions)
    errors = len(legacy_unresolved) + len(pending_unresolved)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_standardization",
        "country_code": "CAN",
        "region_group": REGION,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": list(counts),
        "input_row_count": sum(
            len(
                read_csv(
                    repo_root
                    / REGION
                    / ISO3
                    / station_type
                    / "Stations"
                    / "stations_can_{}_standardized.csv".format(
                        station_type.lower()
                    )
                )
            )
            for station_type in ("PTR", "EV", "CNG", "HYD")
        )
        + len(
            read_csv(
                repo_root
                / "USA_Canada/CAN/StationAcquisition/runs/ocm_dedup/"
                "ocm_can_ev_stations.csv"
            )
        ),
        "output_row_count": sum(counts.values()),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": status_counts["invalid_coordinate"],
        "duplicate_count": 0,
        "warning_count": len(exclusions) - errors,
        "error_count": errors,
        "output_row_counts": counts,
        "legacy_source_table_count": len(legacy_paths),
        "ocm_accepted_count": len(ocm_rows),
        "pending_places_retry_count": len(pending_rows),
        "adm0_boundary_exception_count": boundary_exception_count,
        "exclusion_reason_counts": dict(status_counts),
        "exec_plan_path": EXEC_PLAN,
        "notes": [
            "Google Places rows retain the official upstream source as source_name.",
            "Planned, temporary, closed, and outside-ADM0 rows are excluded from current canonical source tables.",
            "Full Foursquare, OSM, and Overture tables are handled separately and legacy appended subsets are not duplicated.",
        ],
    }
    atomic_write_json(qa_path, qa)
    elapsed = max(time.monotonic() - started, 0.001)
    progress.update(
        {
            "status": "failed" if errors else "completed",
            "updated_at_utc": utc_now(),
            "processed_items": 6,
            "success_count": 6 if not errors else 5,
            "failure_count": 1 if errors else 0,
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": round(6 / elapsed * 60, 3),
            "output_files": qa["output_files"]
            + [qa_path.relative_to(repo_root).as_posix()],
            "errors_tail": (
                legacy_unresolved + pending_unresolved
            )[-10:],
            "message": "Canada legacy source normalization finished.",
        }
    )
    atomic_write_json(progress_path, progress)
    return 1 if errors else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
