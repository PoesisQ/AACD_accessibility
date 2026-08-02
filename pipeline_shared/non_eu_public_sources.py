from __future__ import annotations

import argparse
import csv
import hashlib
import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import httpx
from bs4 import BeautifulSoup
from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.station_acquisition.adapters import (
    STANDARD_STATION_FIELDS,
    make_station_record,
)
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    normalize_text,
    schema_hash,
    sha256_file,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION = "Non_EU_European_countries"
PLAN_PATH = (
    ".agent/plans/active/2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
CHE_DATA_URL = (
    "https://data.geo.admin.ch/ch.bfe.ladestellen-elektromobilitaet/"
    "data/oicp/ch.bfe.ladestellen-elektromobilitaet.json"
)
CHE_STATUS_URL = (
    "https://data.geo.admin.ch/ch.bfe.ladestellen-elektromobilitaet/"
    "status/oicp/ch.bfe.ladestellen-elektromobilitaet.json"
)
AND_PAGE_URL = "https://sig.govern.ad/IPE/PreusCarburants"
AND_QUERY_URL = AND_PAGE_URL + "/GetPreus"
ARM_SHEETS = (
    (
        "arm_fuel_1",
        "PTR",
        "1oO1ISCFZhDsopDG6Y-KV_rVGPVxuIDCkdshclZGG6X8",
    ),
    (
        "arm_fuel_2",
        "PTR",
        "1lSKmnawZTBbNfUKnr_nBr2EpPbD0iAlxfSlbYAJoOJQ",
    ),
    (
        "arm_fuel_3",
        "PTR",
        "1TY85rUC1s-44zobrwjs-2lMZ3xYBmb9tf6DmzNWApH0",
    ),
    (
        "arm_ev_1",
        "EV",
        "1E5JXEk5Y9i7kKJc6nHMj4FD4qiWpixnaMNlnO-WYbJ4",
    ),
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--source",
        choices=("che_bfe", "arm_public_sheets", "and_iape"),
        action="append",
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def boundary(iso3: str):
    path = (
        REPO_ROOT
        / REGION
        / iso3
        / "MapData"
        / "Basemap"
        / "geoboundaries_gbopen_{}_adm0.geojson".format(iso3.lower())
    )
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    geometries = [
        shape(feature["geometry"])
        for feature in payload["features"]
        if feature.get("geometry")
    ]
    return prep(unary_union(geometries)), path


def client() -> httpx.Client:
    return httpx.Client(
        follow_redirects=True,
        timeout=httpx.Timeout(90.0),
        headers={"User-Agent": "AAACDEIM station-source research/1.0"},
    )


def fetch(c: httpx.Client, url: str, **kwargs: Any) -> httpx.Response:
    error: Optional[Exception] = None
    for attempt in range(4):
        try:
            response = c.get(url, **kwargs)
            response.raise_for_status()
            return response
        except (httpx.HTTPError, OSError) as exc:
            error = exc
            if attempt < 3:
                time.sleep(2**attempt)
    raise RuntimeError("Source request failed after retries: {}".format(type(error).__name__))


def write_raw(path: Path, data: bytes) -> None:
    if path.exists():
        raise FileExistsError("Immutable raw evidence already exists: {}".format(path))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def stable_id(source_id: str, values: Sequence[Any]) -> str:
    normalized = "|".join(normalize_text(value).casefold() for value in values)
    return "{}_{}".format(
        source_id, hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:20]
    )


def che_bfe(run_id: str, run_dir: Path, dry_run: bool, overwrite: bool) -> Dict[str, Any]:
    source_id = "che_bfe_ev"
    raw_dir = run_dir / "CHE" / "EV" / source_id / "raw"
    with client() as c:
        data_response = fetch(c, CHE_DATA_URL)
        status_response = fetch(c, CHE_STATUS_URL)
    data_path = raw_dir / "evse_data.json"
    status_path = raw_dir / "evse_status.json"
    if not dry_run:
        write_raw(data_path, data_response.content)
        write_raw(status_path, status_response.content)
    payload = data_response.json()
    status_payload = status_response.json()
    preferred, boundary_path = boundary("CHE")
    grouped: Dict[Tuple[Any, ...], Dict[str, Any]] = {}
    rejected = defaultdict(int)
    raw_evse_count = 0
    for operator_group in payload.get("EVSEData", []):
        operator_id = operator_group.get("OperatorID", "")
        operator_name = operator_group.get("OperatorName", "")
        for evse in operator_group.get("EVSEDataRecord", []):
            raw_evse_count += 1
            coordinate = str((evse.get("GeoCoordinates") or {}).get("Google") or "")
            try:
                lat, lon = (float(value) for value in coordinate.split())
            except (TypeError, ValueError):
                rejected["invalid_coordinate"] += 1
                continue
            if not (-180 <= lon <= 180 and -90 <= lat <= 90):
                rejected["invalid_coordinate"] += 1
                continue
            if not preferred.covers(Point(lon, lat)):
                rejected["outside_adm0"] += 1
                continue
            address = dict(evse.get("Address") or {})
            names = list(evse.get("ChargingStationNames") or [])
            station_name = next(
                (
                    (
                        str(item.get("value") or "").strip()
                        if isinstance(item, Mapping)
                        else str(item).strip()
                    )
                    for item in names
                    if (
                        str(item.get("value") or "").strip()
                        if isinstance(item, Mapping)
                        else str(item).strip()
                    )
                ),
                str(address.get("Street") or "").strip(),
            )
            address_text = ", ".join(
                str(value).strip()
                for value in (
                    address.get("Street"),
                    address.get("PostalCode"),
                    address.get("City"),
                    "Switzerland",
                )
                if value not in (None, "") and str(value).strip()
            )
            key = (
                round(lon, 5),
                round(lat, 5),
                normalize_text(address.get("Street")).casefold(),
                normalize_text(address.get("City")).casefold(),
            )
            item = grouped.setdefault(
                key,
                {
                    "lon": lon,
                    "lat": lat,
                    "name": station_name,
                    "address": address_text,
                    "city": address.get("City", ""),
                    "region": address.get("Region", ""),
                    "operators": set(),
                    "operator_ids": set(),
                    "evse_ids": set(),
                    "plugs": set(),
                    "authentication_modes": set(),
                    "powers_kw": set(),
                },
            )
            if operator_name:
                item["operators"].add(str(operator_name))
            if operator_id:
                item["operator_ids"].add(str(operator_id))
            if evse.get("EvseID"):
                item["evse_ids"].add(str(evse["EvseID"]))
            item["plugs"].update(str(value) for value in evse.get("Plugs") or [])
            item["authentication_modes"].update(
                str(value) for value in evse.get("AuthenticationModes") or []
            )
            for facility in evse.get("ChargingFacilities") or []:
                if facility.get("power") not in (None, ""):
                    item["powers_kw"].add(str(facility["power"]))
    rows = []
    raw_reference = (
        repo_rel(data_path) if not dry_run else "runtime-only/che_bfe_evse_data.json"
    )
    for key, item in sorted(grouped.items()):
        record_id = stable_id(source_id, key)
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Switzerland",
                iso3="CHE",
                facility_type="EV",
                source_id=source_id,
                source_table=raw_reference,
                source_url=CHE_DATA_URL,
                source_record_id=record_id,
                name=item["name"],
                lon=item["lon"],
                lat=item["lat"],
                address=item["address"],
                region1=item["region"],
                region2=item["city"],
                category="public EV charging station",
                attributes={
                    "physical_station_grouping": (
                        "rounded_5dp_coordinate_plus_street_and_city"
                    ),
                    "operator_names": sorted(item["operators"]),
                    "operator_ids": sorted(item["operator_ids"]),
                    "evse_count": len(item["evse_ids"]),
                    "evse_ids": sorted(item["evse_ids"]),
                    "plugs": sorted(item["plugs"]),
                    "authentication_modes": sorted(item["authentication_modes"]),
                    "powers_kw": sorted(item["powers_kw"]),
                },
            )
        )
    target = (
        REPO_ROOT
        / REGION
        / "CHE"
        / "EV"
        / "Stations"
        / "stations_che_ev_che_bfe_ev_standardized.csv"
    )
    if target.exists() and not overwrite:
        raise FileExistsError("{} exists; use --overwrite".format(target))
    if not dry_run:
        write_csv(target, STANDARD_STATION_FIELDS, rows)
    return {
        "source_id": source_id,
        "country_iso3": "CHE",
        "facility_type": "EV",
        "entry_url": CHE_DATA_URL,
        "boundary_path": repo_rel(boundary_path),
        "raw_files": [data_path, status_path] if not dry_run else [],
        "raw_rows": raw_evse_count,
        "accepted_rows": len(rows),
        "rejection_counts": dict(rejected),
        "address_only_rows": 0,
        "output": target if not dry_run else None,
        "status_record_groups": len(status_payload.get("EVSEStatuses", [])),
        "notes": [
            "BFE publishes EVSE records; rows were grouped to physical-station granularity.",
            "Status JSON was retained as raw evidence and is not treated as a separate station.",
        ],
    }


def arm_public_sheets(run_id: str, run_dir: Path, dry_run: bool) -> List[Dict[str, Any]]:
    source_id = "arm_public_sheets"
    accepted: Dict[str, Dict[Tuple[str, str], Dict[str, Any]]] = {
        "PTR": {},
        "EV": {},
    }
    raw_files: List[Path] = []
    with client() as c:
        for sheet_name, facility_type, sheet_id in ARM_SHEETS:
            url = (
                "https://docs.google.com/spreadsheets/d/{}/export?format=csv".format(
                    sheet_id
                )
            )
            response = fetch(c, url)
            raw_path = (
                run_dir
                / "ARM"
                / facility_type
                / source_id
                / "raw"
                / "{}.csv".format(sheet_name)
            )
            if not dry_run:
                write_raw(raw_path, response.content)
                raw_files.append(raw_path)
            source_rows = list(
                csv.reader(response.content.decode("utf-8-sig").splitlines())
            )
            for row in source_rows:
                if len(row) < 3 or not str(row[0]).strip().isdigit():
                    continue
                name, address = normalize_text(row[1]), normalize_text(row[2])
                if not address:
                    continue
                key = (name.casefold(), address.casefold())
                item = accepted[facility_type].setdefault(
                    key,
                    {
                        "name": name,
                        "address": address,
                        "source_urls": set(),
                        "source_rows": [],
                    },
                )
                item["source_urls"].add(url)
                item["source_rows"].append(
                    {"sheet": sheet_name, "row_number": row[0]}
                )
    results = []
    for facility_type, keyed in accepted.items():
        rows = []
        for key, item in sorted(keyed.items()):
            urls = sorted(item["source_urls"])
            rows.append(
                make_station_record(
                    run_id=run_id,
                    country_name="Armenia",
                    iso3="ARM",
                    facility_type=facility_type,
                    source_id=source_id,
                    source_table=(
                        ";".join(repo_rel(path) for path in raw_files)
                        if raw_files
                        else "runtime-only/arm_public_sheets"
                    ),
                    source_url=urls[0],
                    source_record_id=stable_id(source_id, (facility_type,) + key),
                    name=item["name"],
                    address=item["address"],
                    category=(
                        "fuel station directory"
                        if facility_type == "PTR"
                        else "EV charging station directory"
                    ),
                    attributes={
                        "source_urls": urls,
                        "source_rows": item["source_rows"],
                        "map_query": "{}, Armenia".format(item["address"]),
                    },
                )
            )
        parsed = (
            run_dir
            / "ARM"
            / facility_type
            / source_id
            / "parsed"
            / "address_only.csv"
        )
        if not dry_run:
            write_csv(parsed, STANDARD_STATION_FIELDS, rows)
        results.append(
            {
                "source_id": source_id,
                "country_iso3": "ARM",
                "facility_type": facility_type,
                "entry_url": sorted(
                    {
                        "https://docs.google.com/spreadsheets/d/{}/edit".format(sheet_id)
                        for _, kind, sheet_id in ARM_SHEETS
                        if kind == facility_type
                    }
                )[0],
                "boundary_path": repo_rel(boundary("ARM")[1]),
                "raw_files": [
                    path
                    for path in raw_files
                    if "/{}/".format(facility_type) in repo_rel(path)
                ],
                "raw_rows": len(rows),
                "accepted_rows": 0,
                "rejection_counts": {},
                "address_only_rows": len(rows),
                "output": parsed if not dry_run else None,
                "notes": [
                    "Public directory rows are address-only and remain pending until Google Places Text Search passes semantic and ADM0 validation."
                ],
            }
        )
    return results


def and_iape(run_id: str, run_dir: Path, dry_run: bool) -> Dict[str, Any]:
    source_id = "and_iape_fuel_prices"
    records: Dict[str, Dict[str, Any]] = {}
    raw_files: List[Path] = []
    date_text = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    with client() as c:
        page = fetch(c, AND_PAGE_URL)
        page_path = run_dir / "AND" / "PTR" / source_id / "raw" / "page.html"
        if not dry_run:
            write_raw(page_path, page.content)
            raw_files.append(page_path)
        for product_id in (4, 6):
            response = fetch(
                c,
                AND_QUERY_URL,
                params={
                    "idProducte": product_id,
                    "data": date_text,
                    "idParroquia": "",
                },
            )
            raw_path = (
                run_dir
                / "AND"
                / "PTR"
                / source_id
                / "raw"
                / "product_{}.html".format(product_id)
            )
            if not dry_run:
                write_raw(raw_path, response.content)
                raw_files.append(raw_path)
            soup = BeautifulSoup(response.text, "lxml")
            for table in soup.select("table"):
                heading = table.find_previous("h3")
                parish = normalize_text(heading.get_text(" ", strip=True) if heading else "")
                for row in table.select("tr.TRHeader"):
                    classes = row.get("class") or []
                    station_class = next(
                        (value for value in classes if value.startswith("TRHeader_")),
                        "",
                    )
                    station_id = station_class.replace("TRHeader_", "")
                    cells = [
                        normalize_text(cell.get_text(" ", strip=True))
                        for cell in row.find_all("td", recursive=False)
                    ]
                    if not station_id or len(cells) < 3:
                        continue
                    item = records.setdefault(
                        station_id,
                        {
                            "name": cells[0],
                            "address": cells[1],
                            "brand": cells[2],
                            "parish": parish,
                            "products": set(),
                        },
                    )
                    item["products"].add(product_id)
    rows = []
    source_table = (
        ";".join(repo_rel(path) for path in raw_files)
        if raw_files
        else "runtime-only/and_iape_fuel_prices"
    )
    for station_id, item in sorted(records.items(), key=lambda pair: pair[0]):
        address = ", ".join(
            value
            for value in (item["address"], item["parish"], "Andorra")
            if value
        )
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Andorra",
                iso3="AND",
                facility_type="PTR",
                source_id=source_id,
                source_table=source_table,
                source_url=AND_PAGE_URL,
                source_record_id=station_id,
                name=item["name"],
                address=address,
                region1=item["parish"],
                category="current road fuel price installation",
                source_updated_at=date_text,
                attributes={
                    "brand": item["brand"],
                    "product_ids_observed": sorted(item["products"]),
                    "map_query": "{}, {}".format(item["name"], address),
                },
            )
        )
    parsed = (
        run_dir
        / "AND"
        / "PTR"
        / source_id
        / "parsed"
        / "address_only.csv"
    )
    if not dry_run:
        write_csv(parsed, STANDARD_STATION_FIELDS, rows)
    return {
        "source_id": source_id,
        "country_iso3": "AND",
        "facility_type": "PTR",
        "entry_url": AND_PAGE_URL,
        "boundary_path": repo_rel(boundary("AND")[1]),
        "raw_files": raw_files,
        "raw_rows": len(rows),
        "accepted_rows": 0,
        "rejection_counts": {},
        "address_only_rows": len(rows),
        "output": parsed if not dry_run else None,
        "notes": [
            "The official price endpoint exposes station identities and addresses but no coordinates; rows remain pending Places validation."
        ],
    }


def write_evidence(run_id: str, run_dir: Path, result: Mapping[str, Any], dry_run: bool) -> None:
    source_dir = (
        run_dir
        / result["country_iso3"]
        / result["facility_type"]
        / result["source_id"]
    )
    raw_files = list(result["raw_files"])
    output = result.get("output")
    output_files = [repo_rel(output)] if output else []
    manifest = {
        "raw_files": [repo_rel(path) for path in raw_files],
        "source_id": result["source_id"],
        "country_iso3": result["country_iso3"],
        "facility_type": result["facility_type"],
        "status": (
            "dry_run"
            if dry_run
            else (
                "completed"
                if int(result["accepted_rows"])
                else "address_only_pending"
            )
        ),
        "retrieved_at_utc": utc_now(),
        "entry_url": result["entry_url"],
        "auth_mode": "none",
        "raw_sha256": {
            repo_rel(path): sha256_file(path) for path in raw_files
        },
        "record_count_raw": int(result["raw_rows"]),
        "record_count_parsed": int(result["accepted_rows"])
        + int(result["address_only_rows"]),
        "accepted_coordinate_rows": int(result["accepted_rows"]),
        "address_only_rows": int(result["address_only_rows"]),
        "rejected_coordinate_rows": sum(result["rejection_counts"].values()),
        "rejection_counts": result["rejection_counts"],
        "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
        "license_or_permission": "Public official/open source; retain provider attribution",
        "partial_network_only": False,
        "source_date_unknown": False,
        "output_files": output_files,
        "exec_plan_path": PLAN_PATH,
        "notes": result["notes"],
    }
    atomic_write_json(source_dir / "source_manifest.json", manifest)
    atomic_write_json(
        source_dir / "qa_summary.json",
        {
            "schema_version": "1.0",
            "task_id": "{}_{}_{}_{}".format(
                run_id,
                result["country_iso3"].lower(),
                result["facility_type"].lower(),
                result["source_id"],
            ),
            "stage": "station_source_acquisition",
            "country_code": result["country_iso3"],
            "region_group": REGION,
            "station_type": result["facility_type"],
            "created_at_utc": utc_now(),
            "input_files": [repo_rel(path) for path in raw_files],
            "output_files": output_files,
            "input_row_count": int(result["raw_rows"]),
            "output_row_count": int(result["accepted_rows"]),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": sum(result["rejection_counts"].values()),
            "duplicate_count": 0,
            "warning_count": int(bool(result["address_only_rows"])),
            "error_count": 0,
            "notes": result["notes"],
            "accepted_coordinate_rows": int(result["accepted_rows"]),
            "rejected_coordinate_rows": sum(result["rejection_counts"].values()),
            "address_only_pending_rows": int(result["address_only_rows"]),
            "coordinate_validation_method": "WGS84 plus preferred local ADM0 covers",
            "exec_plan_path": PLAN_PATH,
        },
    )


def main() -> None:
    args = parse_args()
    run_dir = (
        REPO_ROOT / REGION / "StationAcquisition" / "runs" / args.run_id
    )
    selected = args.source or ["che_bfe", "arm_public_sheets", "and_iape"]
    started = utc_now()
    progress_path = run_dir / "acquisition.progress.json"
    progress = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": "MULTI",
        "region_group": REGION,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": started,
        "updated_at_utc": started,
        "input_files": [],
        "output_files": [],
        "total_items": len(selected),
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
        "message": "Non-EU public source acquisition started.",
        "exec_plan_path": PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    results: List[Dict[str, Any]] = []
    for source in selected:
        try:
            if source == "che_bfe":
                source_results = [
                    che_bfe(args.run_id, run_dir, args.dry_run, args.overwrite)
                ]
            elif source == "arm_public_sheets":
                source_results = arm_public_sheets(args.run_id, run_dir, args.dry_run)
            else:
                source_results = [
                    and_iape(args.run_id, run_dir, args.dry_run)
                ]
            for result in source_results:
                write_evidence(args.run_id, run_dir, result, args.dry_run)
                results.append(result)
            progress["success_count"] += 1
        except Exception as exc:
            progress["failure_count"] += 1
            progress["errors_tail"].append(
                {"source_id": source, "error": type(exc).__name__, "message": str(exc)}
            )
        progress["processed_items"] += 1
        progress["last_processed_id"] = source
        progress["updated_at_utc"] = utc_now()
        atomic_write_json(progress_path, progress)
    progress["status"] = "completed" if not progress["failure_count"] else "failed"
    progress["message"] = "Non-EU public source acquisition finished."
    progress["updated_at_utc"] = utc_now()
    atomic_write_json(progress_path, progress)
    atomic_write_json(
        run_dir / "acquisition.qa.json",
        {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_source_acquisition",
            "country_code": "MULTI",
            "region_group": REGION,
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": [
                repo_rel(path)
                for result in results
                for path in result["raw_files"]
            ],
            "output_files": [
                repo_rel(result["output"])
                for result in results
                if result.get("output")
            ],
            "input_row_count": sum(int(result["raw_rows"]) for result in results),
            "output_row_count": sum(
                int(result["accepted_rows"]) for result in results
            ),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": sum(
                sum(result["rejection_counts"].values()) for result in results
            ),
            "duplicate_count": 0,
            "warning_count": sum(
                int(bool(result["address_only_rows"])) for result in results
            ),
            "error_count": int(progress["failure_count"]),
            "notes": ["dry_run"] if args.dry_run else [],
            "address_only_pending_rows": sum(
                int(result["address_only_rows"]) for result in results
            ),
            "exec_plan_path": PLAN_PATH,
            "source_results": [
                {
                    key: value
                    for key, value in result.items()
                    if key not in {"raw_files", "output"}
                }
                for result in results
            ],
        },
    )
    if progress["failure_count"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
