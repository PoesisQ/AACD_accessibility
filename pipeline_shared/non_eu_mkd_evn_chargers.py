from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Tuple
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup
from shapely.geometry import Point, shape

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
REGION = "Non_EU_European_countries"
ISO3 = "MKD"
SOURCE_ID = "mkd_evn_charger_map"
SOURCE_URL = "https://emobility.evn.mk/charging-stations/ChargerMap.aspx?lang=en"
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
EXPECTED_CONNECTOR_ROWS = 58
EXPECTED_PHYSICAL_SITES = 53


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def fetch(url: str) -> Tuple[bytes, str, int, str]:
    request = Request(url, headers={"User-Agent": "AAACDEIM/1.0"})
    with urlopen(request, timeout=90) as response:
        return (
            response.read(),
            response.geturl(),
            int(response.status),
            str(response.headers.get("Content-Type", "")),
        )


def parse_page(payload: bytes) -> List[Dict[str, str]]:
    soup = BeautifulSoup(payload, "html.parser")
    grid = soup.select_one(".grid2")
    if grid is None:
        raise ValueError("EVN page no longer contains .grid2")
    rows: List[Dict[str, str]] = []
    fields: List[str] = []
    for child in grid.find_all(recursive=False):
        classes = child.get("class") or []
        if child.name == "h1" and "map-info-text2" in classes:
            fields.append(child.get_text(" ", strip=True))
        elif child.name == "a" and "gps-link" in classes:
            if len(fields) != 4:
                raise ValueError(
                    "EVN row grouping changed: {} text fields before map link".format(
                        len(fields)
                    )
                )
            rows.append(
                {
                    "city": fields[0],
                    "address": fields[1],
                    "socket_type": fields[2],
                    "power": fields[3],
                    "map_url": str(child.get("href") or "").strip(),
                }
            )
            fields = []
    if fields or len(rows) != EXPECTED_CONNECTOR_ROWS:
        raise ValueError(
            "EVN connector count changed: expected {}, found {}".format(
                EXPECTED_CONNECTOR_ROWS, len(rows)
            )
        )
    return rows


def coordinates_from_url(url: str) -> Tuple[float, float]:
    matches = re.findall(r"!3d(-?\d+(?:\.\d+)?)!4d(-?\d+(?:\.\d+)?)", url)
    if matches:
        lat, lon = matches[-1]
        return float(lon), float(lat)
    match = re.search(r"/@(-?\d+(?:\.\d+)?),(-?\d+(?:\.\d+)?)", url)
    if match:
        return float(match.group(2)), float(match.group(1))
    match = re.search(
        r"/maps/(?:search|place)/(-?\d+(?:\.\d+)?),[+ ]*(-?\d+(?:\.\d+)?)",
        url,
    )
    if match:
        return float(match.group(2)), float(match.group(1))
    raise ValueError("Resolved map URL has no coordinate pair")


def main() -> None:
    args = parse_args()
    run_dir = (
        REPO_ROOT / REGION / "StationAcquisition" / "runs" / args.run_id
    )
    source_dir = run_dir / ISO3 / "EV" / SOURCE_ID
    raw_dir = source_dir / "raw"
    parsed_dir = source_dir / "parsed"
    target = (
        REPO_ROOT
        / REGION
        / ISO3
        / "EV"
        / "Stations"
        / "stations_mkd_ev_mkd_evn_charger_map_standardized.csv"
    )
    progress_path = run_dir / "acquisition.progress.json"
    started = utc_now()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": ISO3,
        "region_group": REGION,
        "station_type": "EV",
        "status": "running",
        "started_at_utc": started,
        "updated_at_utc": started,
        "total_items": EXPECTED_PHYSICAL_SITES,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "message": "EVN source preflight started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    run_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(progress_path, progress)
    if args.dry_run:
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": EXPECTED_PHYSICAL_SITES,
                "skipped_count": EXPECTED_PHYSICAL_SITES,
                "message": "Dry run completed without network calls.",
            }
        )
        atomic_write_json(progress_path, progress)
        return
    if target.exists() and not args.overwrite:
        raise FileExistsError("Refusing overwrite without --overwrite: {}".format(target))
    payload, final_page_url, status, content_type = fetch(SOURCE_URL)
    raw_dir.mkdir(parents=True, exist_ok=True)
    page_path = raw_dir / "page.html"
    page_path.write_bytes(payload)
    rows = parse_page(payload)
    by_site: Dict[Tuple[str, str], List[Dict[str, str]]] = defaultdict(list)
    for row in rows:
        by_site[(row["city"].casefold(), row["address"].casefold())].append(row)
    if len(by_site) != EXPECTED_PHYSICAL_SITES:
        raise ValueError(
            "EVN physical-site count changed: expected {}, found {}".format(
                EXPECTED_PHYSICAL_SITES, len(by_site)
            )
        )
    redirect_path = raw_dir / "map_link_redirects.csv"
    partial_redirect_path = raw_dir / "map_link_redirects.partial.csv"
    redirect_fields = [
        "map_url",
        "final_url",
        "status_code",
        "content_type",
        "longitude",
        "latitude",
        "retrieved_at_utc",
    ]
    redirect_rows = []
    if partial_redirect_path.is_file():
        with partial_redirect_path.open(
            "r", encoding="utf-8-sig", newline=""
        ) as handle:
            redirect_rows = list(csv.DictReader(handle))
    resolved: Dict[str, Tuple[str, float, float]] = {
        row["map_url"]: (
            row["final_url"],
            float(row["longitude"]),
            float(row["latitude"]),
        )
        for row in redirect_rows
    }
    for map_url in sorted({row["map_url"] for row in rows}):
        if map_url in resolved:
            continue
        _, final_url, map_status, map_content_type = fetch(map_url)
        lon, lat = coordinates_from_url(final_url)
        resolved[map_url] = (final_url, lon, lat)
        redirect_rows.append(
            {
                "map_url": map_url,
                "final_url": final_url,
                "status_code": map_status,
                "content_type": map_content_type,
                "longitude": lon,
                "latitude": lat,
                "retrieved_at_utc": utc_now(),
            }
        )
        write_csv(partial_redirect_path, redirect_fields, redirect_rows)
        progress["processed_items"] = min(
            EXPECTED_PHYSICAL_SITES, progress["processed_items"] + 1
        )
        progress["updated_at_utc"] = utc_now()
        progress["message"] = "Resolving official EVN map links."
        atomic_write_json(progress_path, progress)
    write_csv(redirect_path, redirect_fields, redirect_rows)
    partial_redirect_path.unlink()
    boundary_path = (
        REPO_ROOT
        / REGION
        / ISO3
        / "MapData"
        / "Basemap"
        / "geoboundaries_gbopen_mkd_adm0.geojson"
    )
    boundary_data = json.loads(boundary_path.read_text(encoding="utf-8"))
    boundary = shape(boundary_data["features"][0]["geometry"])
    output_rows = []
    for site_rows in by_site.values():
        first = site_rows[0]
        coordinates = {
            (resolved[row["map_url"]][1], resolved[row["map_url"]][2])
            for row in site_rows
        }
        if len(coordinates) != 1:
            raise ValueError("One EVN address resolved to multiple coordinates")
        lon, lat = next(iter(coordinates))
        if not boundary.covers(Point(lon, lat)):
            raise ValueError("EVN site resolved outside MKD ADM0")
        identity = "{}|{}".format(first["city"], first["address"])
        output_rows.append(
            make_station_record(
                run_id=args.run_id,
                country_name="North Macedonia",
                iso3=ISO3,
                facility_type="EV",
                source_id=SOURCE_ID,
                source_table=rel(redirect_path),
                source_url=SOURCE_URL,
                source_record_id="mkd-evn-{}".format(
                    hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
                ),
                name="EVN {} {}".format(first["city"], first["address"]),
                lon=lon,
                lat=lat,
                address=first["address"],
                region1=first["city"],
                category="public EV charging station",
                attributes={
                    "coverage_scope": "PARTIAL_NETWORK_ONLY",
                    "connector_types": sorted(
                        {row["socket_type"] for row in site_rows}
                    ),
                    "power_labels": sorted({row["power"] for row in site_rows}),
                    "official_map_urls": sorted(
                        {row["map_url"] for row in site_rows}
                    ),
                    "coordinate_method": "official_google_map_link_redirect",
                },
            )
        )
    parsed_path = parsed_dir / "records_standardized.csv"
    write_csv(parsed_path, STANDARD_STATION_FIELDS, output_rows)
    write_csv(target, STANDARD_STATION_FIELDS, output_rows)
    manifest = {
        "source_id": SOURCE_ID,
        "country_iso3": ISO3,
        "facility_type": "EV",
        "status": "completed",
        "retrieved_at_utc": utc_now(),
        "entry_url": SOURCE_URL,
        "resolved_download_url": final_page_url,
        "auth_mode": "none",
        "http_statuses": [status],
        "content_type": content_type,
        "raw_files": [rel(page_path), rel(redirect_path)],
        "raw_sha256": {
            rel(page_path): sha256_file(page_path),
            rel(redirect_path): sha256_file(redirect_path),
        },
        "record_count_raw": len(rows),
        "record_count_parsed": len(output_rows),
        "accepted_coordinate_rows": len(output_rows),
        "address_only_rows": 0,
        "rejected_coordinate_rows": 0,
        "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
        "license_or_permission": "Official public locator; redistribution license not stated.",
        "partial_network_only": True,
        "source_date_unknown": True,
        "output_files": [rel(parsed_path), rel(target)],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(source_dir / "source_manifest.json", manifest)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": ISO3,
        "region_group": REGION,
        "station_type": "EV",
        "created_at_utc": utc_now(),
        "input_files": manifest["raw_files"],
        "output_files": manifest["output_files"],
        "input_row_count": len(rows),
        "output_row_count": len(output_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": len(rows) - len(output_rows),
        "warning_count": 1,
        "error_count": 0,
        "notes": [
            "Connector rows were grouped to physical sites by official city/address.",
            "This is the EVN network, not a complete national EV register.",
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(source_dir / "qa_summary.json", qa)
    atomic_write_json(run_dir / "acquisition.qa.json", qa)
    progress.update(
        {
            "status": "completed",
            "updated_at_utc": utc_now(),
            "processed_items": EXPECTED_PHYSICAL_SITES,
            "success_count": EXPECTED_PHYSICAL_SITES,
            "output_files": manifest["output_files"],
            "message": "EVN physical-site acquisition completed.",
        }
    )
    atomic_write_json(progress_path, progress)


if __name__ == "__main__":
    main()
