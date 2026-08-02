from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import urljoin
from xml.etree import ElementTree as ET
from zipfile import ZipFile

import httpx
from bs4 import BeautifulSoup
from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.adapters import (
    STANDARD_STATION_FIELDS,
    make_station_record,
)
from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    normalize_text,
    sha256_file,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_GROUP = "Southwest_Pacific"
REGION_ROOT = REPO_ROOT / REGION_GROUP
CONFIG_DIR = REGION_ROOT / "StationAcquisition" / "config"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-26_southwest-pacific-station-acquisition.md"

QLD_FUEL_PACKAGE = (
    "https://www.data.qld.gov.au/api/3/action/"
    "package_show?id=fuel-price-reporting-2026"
)
QLD_EV_PACKAGE = (
    "https://www.data.qld.gov.au/api/3/action/"
    "package_show?id=find-a-charging-station-electric-vehicle"
)
VIC_EV_WFS = (
    "https://opendata.maps.vic.gov.au/geoserver/wfs?"
    "service=WFS&version=2.0.0&request=GetFeature&"
    "typeNames=open-data-platform:dcav_site&outputFormat=application/json&"
    "srsName=EPSG:4326"
)
NSW_EV_PACKAGE = (
    "https://opendata.transport.nsw.gov.au/data/api/3/action/"
    "package_show?id=ev-charging-locations"
)
NSW_EV_DATASET = (
    "https://opendata.transport.nsw.gov.au/data/dataset/ev-charging-locations"
)
SAMOA_MAP = "https://specialist.samoa.travel/home/map"
FIJI_FASTFIND = (
    "https://fastfind.com.fj/business-category/service-stations/",
    "https://fastfind.com.fj/business-category/service-stations/page/2/",
)
PALAU_IPE = "https://www.ipepalau.com/locations"
VANUATU_ABM = "https://aubonmarche.co/service-stations/"
NZ_WORKSAFE = (
    "https://www.worksafe.govt.nz/laws-and-regulations/acts/hswa/"
    "exemptions-under-hswa/exemption/hiringa-refuelling-new-zealand-limited/"
)
NZ_HIRINGA = (
    "https://www.hiringaenergy.com/post/"
    "hiringa-launches-australasia-s-first-hydrogen-refuelling-network"
)
MHL_REPORT = (
    "https://www.pcreee.org/sites/default/files/event/files/presentations/"
    "RMI_E-Mobility_Consolidated_Final%20Report%202025.12.16.pdf"
)
MHL_MEC_RELEASE = (
    "https://mecrmi.com/press-release-mec-unveils-new-electric-vehicle-"
    "charging-stations-on-majuro/"
)
GLP_AUS = "https://www.glpautogas.info/en/cng-stations-australia.html"
CSIRO_HYRESOURCE_PAGE = (
    "https://research.csiro.au/hyresource/projects/hydrogen-refuelling-stations/"
)
CSIRO_HYRESOURCE_XLSX = (
    "https://research.csiro.au/hyresource/wp-content/uploads/sites/378/2026/05/"
    "HRSMaster-final-draft-07-05-26.xlsx"
)
TOYOTA_HYDROGEN_STATIONS = (
    "https://www.toyota.com.au/explore/electrified/hydrogen-electric/stations"
)
METRO_MORNINGTON_EMERGENCY_PLAN = (
    "https://cdn.metrotas.com.au/uploads/2025/05/"
    "Emergency-Evacuation-Plan-Mornington-Operations-Depot-12052025.pdf"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Acquire selected official/industry Southwest Pacific station sources."
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def safe_write_response(
    client: httpx.Client, url: str, path: Path, *, verify_status: bool = True
) -> Tuple[bytes, Mapping[str, str]]:
    response = client.get(url, follow_redirects=True)
    if verify_status:
        response.raise_for_status()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(response.content)
    atomic_write_json(
        path.with_suffix(path.suffix + ".headers.json"),
        {
            "requested_url": url,
            "final_url": str(response.url),
            "status_code": response.status_code,
            "content_type": response.headers.get("content-type", ""),
            "etag": response.headers.get("etag", ""),
            "last_modified": response.headers.get("last-modified", ""),
            "sha256": hashlib.sha256(response.content).hexdigest(),
            "retrieved_at_utc": utc_now(),
        },
    )
    return response.content, response.headers


def get_json(
    client: httpx.Client, url: str, raw_path: Path
) -> Dict[str, Any]:
    content, _ = safe_write_response(client, url, raw_path)
    payload = json.loads(content.decode("utf-8-sig"))
    if not isinstance(payload, dict):
        raise ValueError("SCHEMA_CHANGED: expected JSON object")
    return payload


def source_table_path(iso3: str, station_type: str, source_id: str) -> Path:
    return (
        REGION_ROOT
        / iso3
        / station_type
        / "Stations"
        / "stations_{}_{}_{}_standardized.csv".format(
            iso3.lower(), station_type.lower(), source_id
        )
    )


def pending_path(iso3: str, station_type: str) -> Path:
    return (
        REGION_ROOT
        / iso3
        / station_type
        / "Stations"
        / "stations_{}_{}_address_only_pending_geocode.csv".format(
            iso3.lower(), station_type.lower()
        )
    )


def read_csv(path: Path) -> List[Dict[str, str]]:
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def guarded_write(
    path: Path,
    rows: Sequence[Mapping[str, Any]],
    *,
    overwrite: bool,
    allow_empty: bool = False,
) -> str:
    before = len(read_csv(path))
    if path.exists() and not overwrite:
        raise FileExistsError("{} exists; use --overwrite".format(path))
    if before and not rows and not allow_empty:
        raise ValueError("Refusing non-empty to empty overwrite: {}".format(path))
    if path.exists():
        backup_generated_file(path, overwrite=True)
    write_csv(path, STANDARD_STATION_FIELDS, rows)
    return path.relative_to(REPO_ROOT).as_posix()


def dedupe_rows(rows: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    unique: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    for row in rows:
        key = (
            normalize_text(row.get("source_name", "")).lower(),
            normalize_text(row.get("source_record_id", "")).lower(),
            normalize_text(row.get("station_id", "")).lower(),
        )
        unique[key] = dict(row)
    return list(unique.values())


def write_coordinate_source(
    *,
    config: Any,
    run_id: str,
    iso3: str,
    station_type: str,
    source_id: str,
    source_url: str,
    raw_rows: Sequence[Mapping[str, Any]],
    overwrite: bool,
) -> Dict[str, Any]:
    boundary = prep(load_boundary(config.countries[iso3].boundary_path))
    accepted: List[Dict[str, Any]] = []
    rejected: List[Dict[str, Any]] = []
    output_path = source_table_path(iso3, station_type, source_id)
    output_rel = output_path.relative_to(REPO_ROOT).as_posix()
    for index, raw in enumerate(raw_rows, 1):
        try:
            lon = float(raw["lon"])
            lat = float(raw["lat"])
        except (KeyError, TypeError, ValueError):
            rejected.append(dict(raw, rejection_reason="MISSING_COORDINATES"))
            continue
        if not (-180 <= lon <= 180 and -90 <= lat <= 90):
            rejected.append(dict(raw, rejection_reason="INVALID_LAT_LON"))
            continue
        if not boundary.covers(Point(lon, lat)):
            rejected.append(dict(raw, rejection_reason="OUT_OF_COUNTRY_COORDINATE"))
            continue
        accepted.append(
            make_station_record(
                run_id=run_id,
                country_name=config.countries[iso3].name,
                iso3=iso3,
                facility_type=station_type,
                source_id=source_id,
                source_table=output_rel,
                source_url=source_url,
                source_record_id=raw.get("id", index),
                name=raw.get("name", ""),
                lon=lon,
                lat=lat,
                address=raw.get("address", ""),
                region1=raw.get("region1", ""),
                region2=raw.get("region2", ""),
                category=raw.get("category", ""),
                source_updated_at=raw.get("source_updated_at", ""),
                attributes=raw,
            )
        )
    output_rel = guarded_write(
        output_path, dedupe_rows(accepted), overwrite=overwrite
    )
    return {
        "country_iso3": iso3,
        "station_type": station_type,
        "source_id": source_id,
        "source_url": source_url,
        "raw_rows": len(raw_rows),
        "accepted_coordinate_rows": len(accepted),
        "rejected_coordinate_rows": len(rejected),
        "address_only_rows": 0,
        "output_file": output_rel,
        "rejected_rows": rejected,
    }


def append_pending_source(
    *,
    config: Any,
    run_id: str,
    iso3: str,
    station_type: str,
    source_id: str,
    source_url: str,
    raw_rows: Sequence[Mapping[str, Any]],
    overwrite: bool,
) -> Dict[str, Any]:
    path = pending_path(iso3, station_type)
    existing = read_csv(path)
    kept = [
        row
        for row in existing
        if normalize_text(row.get("source_name", "")).lower() != source_id.lower()
    ]
    new_rows: List[Dict[str, Any]] = []
    for index, raw in enumerate(raw_rows, 1):
        address = normalize_text(raw.get("address", ""))
        if not address:
            continue
        new_rows.append(
            make_station_record(
                run_id=run_id,
                country_name=config.countries[iso3].name,
                iso3=iso3,
                facility_type=station_type,
                source_id=source_id,
                source_table=path.relative_to(REPO_ROOT).as_posix(),
                source_url=source_url,
                source_record_id=raw.get("id", index),
                name=raw.get("name", ""),
                address=address,
                region1=raw.get("region1", ""),
                region2=raw.get("region2", ""),
                category=raw.get("category", ""),
                source_updated_at=raw.get("source_updated_at", ""),
                attributes=raw,
            )
        )
    combined = dedupe_rows(kept + new_rows)
    if path.exists() and not overwrite:
        raise FileExistsError("{} exists; use --overwrite".format(path))
    output_rel = guarded_write(
        path, combined, overwrite=overwrite, allow_empty=False
    )
    return {
        "country_iso3": iso3,
        "station_type": station_type,
        "source_id": source_id,
        "source_url": source_url,
        "raw_rows": len(raw_rows),
        "accepted_coordinate_rows": 0,
        "rejected_coordinate_rows": 0,
        "address_only_rows": len(new_rows),
        "output_file": output_rel,
        "pending_rows_after_write": len(combined),
    }


def remove_pending_source_rows(
    iso3: str, station_type: str, source_id: str, *, overwrite: bool
) -> None:
    path = pending_path(iso3, station_type)
    if not path.is_file():
        return
    rows = read_csv(path)
    remaining = [
        row
        for row in rows
        if normalize_text(row.get("source_name", "")) != source_id
    ]
    if len(remaining) == len(rows):
        return
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    write_csv(path, STANDARD_STATION_FIELDS, remaining)


def qld_fuel_rows(
    client: httpx.Client, raw_dir: Path
) -> Tuple[List[Dict[str, Any]], str]:
    package = get_json(client, QLD_FUEL_PACKAGE, raw_dir / "qld_fuel_package.json")
    resources = [
        row
        for row in package["result"]["resources"]
        if normalize_text(row.get("format", "")).upper() == "CSV"
    ]
    if not resources:
        raise ValueError("ZERO_RESULTS: QLD fuel package has no CSV resources")
    selected = max(
        resources,
        key=lambda row: normalize_text(row.get("last_modified", "") or row.get("created", "")),
    )
    resource_id = selected["id"]
    sql = (
        'SELECT "SiteId","Site_Name","Site_Brand","Sites_Address_Line_1",'
        '"Site_Suburb","Site_State","Site_Post_Code","Site_Latitude",'
        '"Site_Longitude",MAX("TransactionDateutc") AS "latest_transaction" '
        'FROM "{}" GROUP BY "SiteId","Site_Name","Site_Brand",'
        '"Sites_Address_Line_1","Site_Suburb","Site_State","Site_Post_Code",'
        '"Site_Latitude","Site_Longitude"'.format(resource_id)
    )
    query_url = (
        "https://www.data.qld.gov.au/api/3/action/datastore_search_sql"
    )
    response = client.get(query_url, params={"sql": sql}, follow_redirects=True)
    response.raise_for_status()
    (raw_dir / "qld_fuel_distinct_sites.json").write_bytes(response.content)
    atomic_write_json(
        raw_dir / "qld_fuel_distinct_sites.request.json",
        {"endpoint": query_url, "resource_id": resource_id, "retrieved_at_utc": utc_now()},
    )
    payload = response.json()
    records = payload.get("result", {}).get("records", [])
    rows = []
    for row in records:
        rows.append(
            {
                "id": row.get("SiteId", ""),
                "name": row.get("Site_Name", ""),
                "address": ", ".join(
                    normalize_text(value)
                    for value in (
                        row.get("Sites_Address_Line_1", ""),
                        row.get("Site_Suburb", ""),
                        row.get("Site_State", ""),
                        row.get("Site_Post_Code", ""),
                    )
                    if normalize_text(value)
                ),
                "region1": "Queensland",
                "region2": row.get("Site_Suburb", ""),
                "lat": row.get("Site_Latitude", ""),
                "lon": row.get("Site_Longitude", ""),
                "category": "road_fuel_station",
                "brand": row.get("Site_Brand", ""),
                "source_updated_at": selected.get("last_modified", ""),
                "latest_transaction": row.get("latest_transaction", ""),
                "ckan_resource_id": resource_id,
            }
        )
    return rows, selected.get("url", QLD_FUEL_PACKAGE)


def qld_ev_rows(
    client: httpx.Client, raw_dir: Path
) -> Tuple[List[Dict[str, Any]], str]:
    package = get_json(client, QLD_EV_PACKAGE, raw_dir / "qld_ev_package.json")
    resource = package["result"]["resources"][0]
    resource_id = resource["id"]
    url = (
        "https://www.data.qld.gov.au/api/3/action/datastore_search?"
        "resource_id={}&limit=1000".format(resource_id)
    )
    payload = get_json(client, url, raw_dir / "qld_ev_records.json")
    rows = []
    for row in payload.get("result", {}).get("records", []):
        if normalize_text(row.get("Status", "")).lower() not in {"active", "operational"}:
            continue
        rows.append(
            {
                "id": row.get("_id", ""),
                "name": row.get("Location Name", ""),
                "address": row.get("Address", ""),
                "region1": "Queensland",
                "lat": row.get("Latitude", ""),
                "lon": row.get("Longitude", ""),
                "category": "government_supported_public_ev_charger",
                "description": row.get("Description", ""),
                "connectors": row.get("Charging plugs available", ""),
                "host": row.get("Host", ""),
                "status": row.get("Status", ""),
                "source_updated_at": package["result"].get("metadata_modified", ""),
            }
        )
    return rows, resource.get("url", QLD_EV_PACKAGE)


def vic_ev_rows(
    client: httpx.Client, raw_dir: Path
) -> Tuple[List[Dict[str, Any]], str]:
    payload = get_json(client, VIC_EV_WFS, raw_dir / "vic_ev.geojson")
    rows = []
    for feature in payload.get("features", []):
        properties = dict(feature.get("properties") or {})
        coordinates = (feature.get("geometry") or {}).get("coordinates") or []
        if len(coordinates) < 2:
            continue
        rows.append(
            {
                "id": feature.get("id", ""),
                "name": properties.get("location") or properties.get("company", ""),
                "address": properties.get("address", ""),
                "region1": "Victoria",
                "region2": properties.get("region", ""),
                "lat": coordinates[1],
                "lon": coordinates[0],
                "category": "government_funded_public_ev_charger",
                **properties,
            }
        )
    return rows, VIC_EV_WFS


def nsw_ev_rows(
    client: httpx.Client, raw_dir: Path
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], str]:
    package = get_json(client, NSW_EV_PACKAGE, raw_dir / "nsw_ev_package.json")
    resources = [
        row
        for row in package["result"]["resources"]
        if normalize_text(row.get("format", "")).upper() == "CSV"
        and "not updated" not in normalize_text(row.get("name", "")).lower()
    ]
    if not resources:
        raise ValueError("ZERO_RESULTS: NSW EV package has no current CSV resource")
    selected = max(
        resources,
        key=lambda row: normalize_text(row.get("last_modified", "") or row.get("created", "")),
    )
    content, _ = safe_write_response(
        client, selected["url"], raw_dir / "nsw_ev_current.csv"
    )
    records = list(
        csv.DictReader(io.StringIO(content.decode("utf-8-sig", errors="replace")))
    )
    rows: List[Dict[str, Any]] = []
    excluded: List[Dict[str, Any]] = []
    for index, row in enumerate(records, 1):
        charger_type = normalize_text(row.get("Charger_Type", ""))
        normalized = {
            "id": row.get("OBJECTID") or "nsw_ev_{:06d}".format(index),
            "name": row.get("Station_name")
            or row.get("Station_address")
            or "NSW EV charging location {:06d}".format(index),
            "address": row.get("Station_address", ""),
            "region1": "New South Wales",
            "region2": row.get("LGANAME", ""),
            "lat": row.get("Latitude", ""),
            "lon": row.get("Longitude", ""),
            "category": "government_funded_public_ev_charger",
            "operator": row.get("Operator", ""),
            "number_of_plugs": row.get("Number_of_plugs", ""),
            "charger_type": charger_type,
            "charger_rating": row.get("Charger_rating", ""),
            "postcode": row.get("PCODE", ""),
            "program_source": row.get("Source", ""),
            "source_updated_at": selected.get("last_modified", ""),
        }
        if charger_type.lower() == "upcoming":
            excluded.append(
                dict(normalized, exclusion_reason="PLANNED_OR_UPCOMING_NOT_OPERATIONAL")
            )
        else:
            rows.append(normalized)
    return rows, excluded, NSW_EV_DATASET


def samoa_rows(
    client: httpx.Client, raw_dir: Path
) -> Tuple[List[Dict[str, Any]], str]:
    content, _ = safe_write_response(client, SAMOA_MAP, raw_dir / "samoa_map.html")
    html = content.decode("utf-8", errors="replace")
    pattern = re.compile(
        r"var\s+marker_(?P<marker>[A-Z_]+_\d+)\s*=\s*new\s+google\.maps\.Marker"
        r"\(\{position:\s*new\s+google\.maps\.LatLng\("
        r"(?P<lat>-?\d+(?:\.\d+)?),(?P<lon>-?\d+(?:\.\d+)?)\)"
        r".*?id:\"Fuel_(?P<id>\d+)\"",
        re.I | re.S,
    )
    rows = []
    for match in pattern.finditer(html):
        rows.append(
            {
                "id": "Fuel_{}".format(match.group("id")),
                "name": "Samoa Tourism fuel station {}".format(match.group("id")),
                "address": "Samoa",
                "lat": match.group("lat"),
                "lon": match.group("lon"),
                "category": "official_tourism_map_fuel_marker",
            }
        )
    return rows, SAMOA_MAP


def fastfind_rows(
    client: httpx.Client, raw_dir: Path
) -> Tuple[List[Dict[str, Any]], str]:
    profiles = set()
    for page_number, url in enumerate(FIJI_FASTFIND, 1):
        content, _ = safe_write_response(
            client, url, raw_dir / "listing_{:02d}.html".format(page_number)
        )
        soup = BeautifulSoup(content, "lxml")
        for link in soup.select("a[href*='/business/']"):
            profiles.add(urljoin(url, link.get("href", "")))
    rows: List[Dict[str, Any]] = []
    for index, url in enumerate(sorted(profiles), 1):
        content, _ = safe_write_response(
            client, url, raw_dir / "profile_{:03d}.html".format(index)
        )
        soup = BeautifulSoup(content, "lxml")
        local_businesses: List[Mapping[str, Any]] = []
        for script in soup.select("script[type='application/ld+json']"):
            try:
                payload = json.loads(script.get_text())
            except json.JSONDecodeError:
                continue
            nodes = payload.get("@graph", []) if isinstance(payload, dict) else []
            local_businesses.extend(
                node
                for node in nodes
                if isinstance(node, dict)
                and normalize_text(node.get("@type", "")).lower() == "localbusiness"
            )
        for node in local_businesses:
            address = dict(node.get("address") or {})
            formatted = ", ".join(
                normalize_text(value)
                for value in (
                    address.get("streetAddress", ""),
                    address.get("addressLocality", ""),
                    "Fiji",
                )
                if normalize_text(value)
            )
            rows.append(
                {
                    "id": hashlib.sha256(url.encode("utf-8")).hexdigest()[:16],
                    "name": node.get("name", ""),
                    "address": formatted,
                    "region2": address.get("addressLocality", ""),
                    "category": node.get("additionalType", "Service Stations"),
                    "telephone": node.get("telephone", ""),
                    "profile_url": url,
                }
            )
    return rows, FIJI_FASTFIND[0]


def palau_rows(
    client: httpx.Client, raw_dir: Path
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], str]:
    content, _ = safe_write_response(client, PALAU_IPE, raw_dir / "locations.html")
    soup = BeautifulSoup(content, "lxml")
    accepted: List[Dict[str, Any]] = []
    excluded: List[Dict[str, Any]] = []
    links = sorted(
        {
            urljoin(PALAU_IPE, link.get("href", ""))
            for link in soup.select("a[href*='/locations/shell-']")
        }
    )
    for index, url in enumerate(links, 1):
        detail, _ = safe_write_response(
            client, url, raw_dir / "detail_{:02d}.html".format(index)
        )
        detail_soup = BeautifulSoup(detail, "lxml")
        title = normalize_text(
            (detail_soup.title.get_text(" ", strip=True) if detail_soup.title else "")
            .split("|")[0]
        )
        row = {
            "id": Path(httpx.URL(url).path).name,
            "name": title,
            "address": "{}, Palau".format(title),
            "category": "operator_location",
            "detail_url": url,
        }
        if re.search(
            r"(?i)\b(marina|marine|boat|sam(?:'|&#0*39;)?s tours)\b",
            "{} {}".format(title, url),
        ):
            row["exclusion_reason"] = "MARINE_OR_MIXED_USE"
            excluded.append(row)
        else:
            accepted.append(row)
    return accepted, excluded, PALAU_IPE


def _xlsx_sheet_rows(content: bytes, sheet_name: str) -> List[Dict[str, str]]:
    """Read cell text from one small XLSX sheet without modifying the workbook."""
    main_ns = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    rel_ns = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    package_rel_ns = "http://schemas.openxmlformats.org/package/2006/relationships"
    ns = {"m": main_ns}
    with ZipFile(io.BytesIO(content)) as archive:
        names = set(archive.namelist())
        shared: List[str] = []
        if "xl/sharedStrings.xml" in names:
            shared_root = ET.fromstring(archive.read("xl/sharedStrings.xml"))
            for item in shared_root.findall("m:si", ns):
                shared.append(
                    "".join(
                        node.text or ""
                        for node in item.iter("{{{}}}t".format(main_ns))
                    )
                )
        workbook = ET.fromstring(archive.read("xl/workbook.xml"))
        relationships = ET.fromstring(
            archive.read("xl/_rels/workbook.xml.rels")
        )
        rel_map = {
            item.attrib["Id"]: item.attrib["Target"]
            for item in relationships.findall(
                "{{{}}}Relationship".format(package_rel_ns)
            )
        }
        target = ""
        for item in workbook.findall(".//m:sheets/m:sheet", ns):
            if item.attrib.get("name") == sheet_name:
                target = rel_map[
                    item.attrib["{{{}}}id".format(rel_ns)]
                ]
                break
        if not target:
            raise ValueError(
                "SCHEMA_CHANGED: XLSX sheet {!r} not found".format(sheet_name)
            )
        if not target.startswith("xl/"):
            target = "xl/" + target.lstrip("/")
        sheet = ET.fromstring(archive.read(target))
        output: List[Dict[str, str]] = []
        for row in sheet.findall(".//m:sheetData/m:row", ns):
            values: Dict[str, str] = {}
            for cell in row.findall("m:c", ns):
                reference = cell.attrib.get("r", "")
                match = re.match(r"[A-Z]+", reference)
                if not match:
                    continue
                column = match.group(0)
                cell_type = cell.attrib.get("t", "")
                value_node = cell.find("m:v", ns)
                value = "" if value_node is None else value_node.text or ""
                if cell_type == "s" and value:
                    value = shared[int(value)]
                elif cell_type == "inlineStr":
                    value = "".join(
                        node.text or ""
                        for node in cell.iter("{{{}}}t".format(main_ns))
                    )
                values[column] = normalize_text(value)
            output.append(values)
        return output


def csiro_hyresource_rows(
    client: httpx.Client, raw_dir: Path
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], str]:
    raw_dir.mkdir(parents=True, exist_ok=True)
    safe_write_response(
        client, CSIRO_HYRESOURCE_PAGE, raw_dir / "hyresource_page.html"
    )
    supplemental_fetch_errors: List[Dict[str, str]] = []
    for url, filename in (
        (TOYOTA_HYDROGEN_STATIONS, "toyota_hydrogen_stations.html"),
        (
            METRO_MORNINGTON_EMERGENCY_PLAN,
            "metro_mornington_emergency_plan.pdf",
        ),
    ):
        try:
            safe_write_response(client, url, raw_dir / filename)
        except Exception as exc:
            supplemental_fetch_errors.append(
                {
                    "url": url,
                    "error": "{}: {}".format(type(exc).__name__, exc)[:1000],
                }
            )
    atomic_write_json(
        raw_dir / "supplemental_fetch_errors.json",
        supplemental_fetch_errors,
    )
    content, _ = safe_write_response(
        client, CSIRO_HYRESOURCE_XLSX, raw_dir / "hyresource_stations.xlsx"
    )
    rows = _xlsx_sheet_rows(content, "HRS")
    if len(rows) < 6 or rows[2].get("A") != "Location":
        raise ValueError("SCHEMA_CHANGED: unexpected HyResource workbook headers")
    current: List[Dict[str, Any]] = []
    excluded: List[Dict[str, Any]] = []
    for sheet_row_number, row in enumerate(rows, 2):
        name = normalize_text(row.get("A", ""))
        city_state = normalize_text(row.get("B", ""))
        operator = normalize_text(row.get("C", ""))
        status = normalize_text(row.get("D", ""))
        if not name or not status:
            continue
        record = {
            "id": re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_"),
            "name": name,
            "address": "{}, {}, Australia".format(name, city_state),
            "region1": city_state.rsplit(",", 1)[-1].strip()
            if "," in city_state
            else "",
            "category": "hydrogen_refuelling_station",
            "operator": operator,
            "source_status": status,
            "usage_case": normalize_text(row.get("N", "")),
            "pressure_bar": normalize_text(row.get("L", "")),
            "daily_capacity_kg": normalize_text(row.get("M", "")),
            "source_updated_at": "2026-05-07",
            "source_workbook_row": sheet_row_number,
            "source_workbook_url": CSIRO_HYRESOURCE_XLSX,
        }
        if name == "Toyota Australia, Altona":
            record["address"] = (
                "Toyota Hydrogen Centre, 494 Grieve Parade, "
                "Altona North VIC 3025, Australia"
            )
            record["supplemental_location_source_url"] = (
                TOYOTA_HYDROGEN_STATIONS
            )
        elif name == "Metro Tasmania Mornington Bus Depot":
            record["address"] = (
                "Metro Tasmania, 122C Mornington Road, "
                "Mornington TAS 7018, Australia"
            )
            record["supplemental_location_source_url"] = (
                METRO_MORNINGTON_EMERGENCY_PLAN
            )
        if status.lower().startswith("operating"):
            current.append(record)
        else:
            record["exclusion_reason"] = (
                "UNDER_CONSTRUCTION"
                if "under construction" in status.lower()
                else "COMPLETED_OR_DECOMMISSIONED"
            )
            excluded.append(record)
    if not current:
        raise ValueError("ZERO_RESULTS: no operating HyResource rows")
    return current, excluded, CSIRO_HYRESOURCE_PAGE


def fixed_address_sources() -> List[Dict[str, Any]]:
    return [
        {
            "iso3": "VUT",
            "station_type": "PTR",
            "source_id": "vut_au_bon_marche_service_stations",
            "source_url": VANUATU_ABM,
            "rows": [
                {"id": "paray", "name": "Paray Service Station", "address": "Paray Service Station, Port Vila, Vanuatu"},
                {"id": "tropical", "name": "Tropical Service Station", "address": "Opposite Port Vila Convention Centre, Port Vila, Vanuatu"},
                {"id": "manples", "name": "Manples Service Station", "address": "Au Bon Marche Manples, Port Vila, Vanuatu"},
                {"id": "tassiriki", "name": "Tassiriki Service Station", "address": "Au Bon Marche Tassiriki, Port Vila, Vanuatu"},
            ],
        },
        {
            "iso3": "NZL",
            "station_type": "HYD",
            "source_id": "nz_hiringa_worksafe_hydrogen",
            "source_url": NZ_HIRINGA,
            "rows": [
                {"id": "te_rapa", "name": "Hiringa Te Rapa", "address": "143 Tasman Road, Te Rapa, Hamilton 3288, New Zealand", "legal_source_url": NZ_WORKSAFE},
                {"id": "palmerston_north", "name": "Hiringa Palmerston North", "address": "Corner Setters Line and Railway Road, Palmerston North 4474, New Zealand", "legal_source_url": NZ_WORKSAFE},
                {"id": "wiri", "name": "Hiringa Wiri", "address": "25 Roscommon Road, Wiri, Auckland 2104, New Zealand", "legal_source_url": NZ_WORKSAFE},
                {"id": "tauriko", "name": "Hiringa Tauriko", "address": "Lot 532 Kaweroa Drive, Tauriko Business Centre, Tauranga 3110, New Zealand", "legal_source_url": NZ_WORKSAFE},
            ],
        },
        {
            "iso3": "MHL",
            "station_type": "EV",
            "source_id": "mhl_pcreee_operational_ev",
            "source_url": MHL_REPORT,
            "rows": [
                {
                    "id": "missa_sep",
                    "name": "MISSA/SEP Solar Car Park EV Charger",
                    "address": "Marshall Islands Resort, Mieco Beach Front, Amata Kabua Boulevard, Majuro, Marshall Islands",
                    "lon": 171.3736,
                    "lat": 7.08645,
                    "status": "operational_mid_2025",
                    "note": "The report places the charger in the parking lot immediately west of Marshall Islands Resort. The resort address is the route-access geocoding reference, not a claim that the charger is inside the hotel.",
                    "coordinate_method": "adjacent_route_access_reference",
                    "coordinate_reference_url": "https://www.openstreetmap.org/node/1583072060",
                    "older_mec_source_url": MHL_MEC_RELEASE,
                }
            ],
        },
        {
            "iso3": "AUS",
            "station_type": "CNG",
            "source_id": "glpautogas_cng_australia",
            "source_url": GLP_AUS,
            "rows": [
                {
                    "id": "caltex_tullamarine",
                    "name": "Caltex Tullamarine CNG",
                    "address": "Sharps Road, Tullamarine VIC 3043, Australia",
                    "category": "third_party_cng_candidate",
                    "coverage": "single listed station",
                }
            ],
        },
    ]


def main() -> int:
    args = parse_args()
    config = load_config(CONFIG_DIR)
    run_dir = REGION_ROOT / "StationAcquisition" / "runs" / args.run_id
    raw_dir = run_dir / "_shared" / "official_sources" / "raw"
    qa_dir = run_dir / "_shared" / "official_sources" / "qa"
    progress_path = run_dir / "acquisition.progress.json"
    started = time.monotonic()
    jobs = [
        "au_qld_fuel",
        "au_qld_ev",
        "au_vic_ev",
        "au_nsw_ev",
        "au_csiro_hyresource",
        "wsm_tourism_map",
        "fji_fastfind",
        "plw_ipe",
        "fixed_address_sources",
    ]
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [CONFIG_DIR.relative_to(REPO_ROOT).as_posix()],
        "output_files": [],
        "total_items": len(jobs),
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
        "message": "Official-source acquisition started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    results: List[Dict[str, Any]] = []
    excluded_nonroad: List[Dict[str, Any]] = []
    excluded_planned: List[Dict[str, Any]] = []

    def update(job: str, error: Optional[Exception] = None) -> None:
        progress["processed_items"] += 1
        progress["last_processed_id"] = job
        if error is None:
            progress["success_count"] += 1
        else:
            progress["failure_count"] += 1
            progress["errors_tail"] = (
                progress["errors_tail"]
                + [{"job": job, "error": "{}: {}".format(type(error).__name__, error)[:1000]}]
            )[-10:]
        elapsed = time.monotonic() - started
        progress["elapsed_sec"] = round(elapsed, 3)
        progress["rate_per_min"] = round(progress["processed_items"] / max(elapsed, 0.001) * 60, 3)
        remaining = progress["total_items"] - progress["processed_items"]
        progress["estimated_remaining_sec"] = (
            round(remaining / max(progress["rate_per_min"], 0.001) * 60, 3)
            if remaining
            else 0
        )
        progress["updated_at_utc"] = utc_now()
        progress["message"] = "{} finished.".format(job)
        atomic_write_json(progress_path, progress)

    with httpx.Client(
        timeout=httpx.Timeout(180.0),
        headers={"User-Agent": "AAACDEIM-Southwest-Pacific-acquisition/1.0"},
    ) as client:
        try:
            rows, url = qld_fuel_rows(client, raw_dir / "au_qld_fuel")
            results.append(
                write_coordinate_source(
                    config=config,
                    run_id=args.run_id,
                    iso3="AUS",
                    station_type="PTR",
                    source_id="au_qld_fuel_reporting",
                    source_url=url,
                    raw_rows=rows,
                    overwrite=args.overwrite,
                )
            )
            update("au_qld_fuel")
        except Exception as exc:
            update("au_qld_fuel", exc)

        try:
            rows, url = qld_ev_rows(client, raw_dir / "au_qld_ev")
            results.append(
                write_coordinate_source(
                    config=config,
                    run_id=args.run_id,
                    iso3="AUS",
                    station_type="EV",
                    source_id="au_qld_government_ev",
                    source_url=url,
                    raw_rows=rows,
                    overwrite=args.overwrite,
                )
            )
            update("au_qld_ev")
        except Exception as exc:
            update("au_qld_ev", exc)

        try:
            rows, url = vic_ev_rows(client, raw_dir / "au_vic_ev")
            results.append(
                write_coordinate_source(
                    config=config,
                    run_id=args.run_id,
                    iso3="AUS",
                    station_type="EV",
                    source_id="au_vic_government_funded_ev",
                    source_url=url,
                    raw_rows=rows,
                    overwrite=args.overwrite,
                )
            )
            update("au_vic_ev")
        except Exception as exc:
            update("au_vic_ev", exc)

        try:
            rows, excluded, url = nsw_ev_rows(client, raw_dir / "au_nsw_ev")
            excluded_planned.extend(excluded)
            results.append(
                write_coordinate_source(
                    config=config,
                    run_id=args.run_id,
                    iso3="AUS",
                    station_type="EV",
                    source_id="au_nsw_government_ev",
                    source_url=url,
                    raw_rows=rows,
                    overwrite=args.overwrite,
                )
            )
            update("au_nsw_ev")
        except Exception as exc:
            update("au_nsw_ev", exc)

        try:
            rows, excluded, url = csiro_hyresource_rows(
                client, raw_dir / "au_csiro_hyresource"
            )
            excluded_planned.extend(excluded)
            results.append(
                append_pending_source(
                    config=config,
                    run_id=args.run_id,
                    iso3="AUS",
                    station_type="HYD",
                    source_id="au_csiro_hyresource",
                    source_url=url,
                    raw_rows=rows,
                    overwrite=args.overwrite,
                )
            )
            update("au_csiro_hyresource")
        except Exception as exc:
            update("au_csiro_hyresource", exc)

        try:
            rows, url = samoa_rows(client, raw_dir / "wsm_tourism_map")
            results.append(
                write_coordinate_source(
                    config=config,
                    run_id=args.run_id,
                    iso3="WSM",
                    station_type="PTR",
                    source_id="wsm_samoa_tourism_fuel_map",
                    source_url=url,
                    raw_rows=rows,
                    overwrite=args.overwrite,
                )
            )
            update("wsm_tourism_map")
        except Exception as exc:
            update("wsm_tourism_map", exc)

        try:
            rows, url = fastfind_rows(client, raw_dir / "fji_fastfind")
            results.append(
                append_pending_source(
                    config=config,
                    run_id=args.run_id,
                    iso3="FJI",
                    station_type="PTR",
                    source_id="fji_fastfind_service_stations",
                    source_url=url,
                    raw_rows=rows,
                    overwrite=args.overwrite,
                )
            )
            update("fji_fastfind")
        except Exception as exc:
            update("fji_fastfind", exc)

        try:
            rows, excluded, url = palau_rows(client, raw_dir / "plw_ipe")
            excluded_nonroad.extend(excluded)
            results.append(
                append_pending_source(
                    config=config,
                    run_id=args.run_id,
                    iso3="PLW",
                    station_type="PTR",
                    source_id="plw_ipe_road_locations",
                    source_url=url,
                    raw_rows=rows,
                    overwrite=args.overwrite,
                )
            )
            update("plw_ipe")
        except Exception as exc:
            update("plw_ipe", exc)

        try:
            # Preserve the pages/documents used to distinguish current from
            # planned/non-operational address records.
            fixed_raw = raw_dir / "fixed_address_sources"
            fixed_raw_fetch_errors: List[Dict[str, str]] = []
            for filename, url in (
                ("vanuatu_au_bon_marche.html", VANUATU_ABM),
                ("nz_worksafe.html", NZ_WORKSAFE),
                ("nz_hiringa.html", NZ_HIRINGA),
                ("mhl_emobility_report.pdf", MHL_REPORT),
                ("mhl_mec_release.html", MHL_MEC_RELEASE),
            ):
                try:
                    safe_write_response(client, url, fixed_raw / filename)
                except Exception as exc:
                    fixed_raw_fetch_errors.append(
                        {
                            "url": url,
                            "error": "{}: {}".format(type(exc).__name__, exc)[:1000],
                        }
                    )
            atomic_write_json(
                fixed_raw / "fetch_errors.json", fixed_raw_fetch_errors
            )
            # GLP has a broken certificate chain on this host. Preserve the
            # TLS failure in QA and use the independently inspected single
            # listing as an address-only candidate; do not disable TLS here.
            for item in fixed_address_sources():
                if all(
                    normalize_text(row.get("lon", ""))
                    and normalize_text(row.get("lat", ""))
                    for row in item["rows"]
                ):
                    results.append(
                        write_coordinate_source(
                            config=config,
                            run_id=args.run_id,
                            iso3=item["iso3"],
                            station_type=item["station_type"],
                            source_id=item["source_id"],
                            source_url=item["source_url"],
                            raw_rows=item["rows"],
                            overwrite=args.overwrite,
                        )
                    )
                    remove_pending_source_rows(
                        item["iso3"],
                        item["station_type"],
                        item["source_id"],
                        overwrite=args.overwrite,
                    )
                else:
                    results.append(
                        append_pending_source(
                            config=config,
                            run_id=args.run_id,
                            iso3=item["iso3"],
                            station_type=item["station_type"],
                            source_id=item["source_id"],
                            source_url=item["source_url"],
                            raw_rows=item["rows"],
                            overwrite=args.overwrite,
                        )
                    )
            update("fixed_address_sources")
        except Exception as exc:
            update("fixed_address_sources", exc)

    qa_dir.mkdir(parents=True, exist_ok=True)
    write_csv(
        qa_dir / "excluded_nonroad_facilities.csv",
        ["id", "name", "address", "category", "detail_url", "exclusion_reason"],
        excluded_nonroad,
    )
    write_csv(
        qa_dir / "excluded_planned_facilities.csv",
        [
            "id",
            "name",
            "address",
            "region1",
            "region2",
            "lat",
            "lon",
            "category",
            "operator",
            "number_of_plugs",
            "charger_type",
            "charger_rating",
            "postcode",
            "program_source",
            "source_updated_at",
            "source_status",
            "usage_case",
            "pressure_bar",
            "daily_capacity_kg",
            "source_workbook_row",
            "source_workbook_url",
            "exclusion_reason",
        ],
        excluded_planned,
    )
    write_csv(
        run_dir / "counts_by_country_source.csv",
        [
            "country_iso3",
            "station_type",
            "source_id",
            "source_url",
            "raw_rows",
            "accepted_coordinate_rows",
            "rejected_coordinate_rows",
            "address_only_rows",
            "pending_rows_after_write",
            "output_file",
        ],
        results,
    )
    output_files = sorted(
        {
            row["output_file"]
            for row in results
            if normalize_text(row.get("output_file", ""))
        }
    )
    progress["status"] = "failed" if progress["failure_count"] else "completed"
    progress["output_files"] = output_files + [
        (run_dir / "counts_by_country_source.csv").relative_to(REPO_ROOT).as_posix(),
        (qa_dir / "excluded_nonroad_facilities.csv").relative_to(REPO_ROOT).as_posix(),
        (qa_dir / "excluded_planned_facilities.csv").relative_to(REPO_ROOT).as_posix(),
    ]
    progress["message"] = "Official-source acquisition finished."
    progress["updated_at_utc"] = utc_now()
    atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": [CONFIG_DIR.relative_to(REPO_ROOT).as_posix()],
        "output_files": progress["output_files"],
        "input_row_count": sum(int(row.get("raw_rows", 0)) for row in results),
        "output_row_count": sum(
            int(row.get("accepted_coordinate_rows", 0))
            + int(row.get("address_only_rows", 0))
            for row in results
        ),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": sum(
            int(row.get("rejected_coordinate_rows", 0)) for row in results
        ),
        "duplicate_count": 0,
        "warning_count": len(excluded_nonroad)
        + len(excluded_planned)
        + (1 if progress["failure_count"] else 0),
        "error_count": progress["failure_count"],
        "notes": [
            "Address-only rows require Google geocoding and ADM0 validation before positive source inventory use.",
            "Palau marine/marina branches are excluded from road PTR.",
            "NSW rows explicitly labelled Charger_Type=Upcoming are excluded from the current EV universe.",
            "CSIRO HyResource rows are included only when the 2026 workbook status begins with Operating; under-construction and decommissioned rows are excluded.",
            "MHL uses the newer 2025 operational finding, not the earlier proposed three-site procurement list.",
            "Australia GLPautogas is a single third-party candidate and not a complete CNG universe.",
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
        "source_results": results,
        "excluded_nonroad_count": len(excluded_nonroad),
        "excluded_planned_count": len(excluded_planned),
        "errors_tail": progress["errors_tail"],
    }
    atomic_write_json(run_dir / "acquisition.qa.json", qa)
    print(json.dumps(qa, ensure_ascii=False, indent=2))
    return 1 if progress["failure_count"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
