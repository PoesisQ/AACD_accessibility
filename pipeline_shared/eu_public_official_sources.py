from __future__ import annotations

import argparse
import csv
import gc
import gzip
import hashlib
import io
import json
import re
import time
import xml.etree.ElementTree as ET
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import urljoin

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
REGION = "EU"
PLAN_PATH = (
    ".agent/plans/active/2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
SOURCES = (
    "cyp_nap_datex",
    "cze_arcgis",
    "deu_bnetza",
    "fra_fuel",
    "fra_gnv",
    "fra_irve",
    "ita_mimit",
    "esp_miteco",
    "fin_digitraffic",
    "gr_myfai",
    "hrv_zagreb_gis",
    "hun_mobiliti_emobi",
    "ltu_ocpi",
    "lva_nap_datex",
    "lux_datex",
    "nld_dot_nl",
)
CYP_NAP_ENTRY_URL = (
    "https://traffic4cyprus.org.cy/dataset/electricvehiclecharges"
)
CYP_NAP_XML_URL = (
    "https://fixcyprus.cy/gnosis/open/api/nap/datasets/"
    "electric_vehicle_chargers/"
)
CZE_ENTRY_URL = (
    "https://data.gov.cz/dataset?iri=https%3A%2F%2Fdata.gov.cz%2Fzdroj%2F"
    "datov%C3%A9-sady%2F44992785%2F86ea2ee70870ed560996b293d8472369"
)
CZE_ARCGIS_URL = (
    "https://gis.brno.cz/ags1/rest/services/ODAE/"
    "cz_mm_brno_sde_data_brno_ODAE_dobijeci_stanice_elektro/FeatureServer/0"
)
GERMANY_ENTRY_URL = (
    "https://www.bundesnetzagentur.de/DE/Fachthemen/"
    "ElektrizitaetundGas/E-Mobilitaet/DownloadundKontakt.html"
)
FRANCE_ENTRY_URL = (
    "https://transport.data.gouv.fr/datasets/"
    "base-nationale-des-irve-infrastructures-de-recharge-pour-vehicules-electriques"
)
FRANCE_RESOURCE_URL = (
    "https://www.data.gouv.fr/api/1/datasets/r/"
    "eb76d20a-8501-400e-b336-d85724de5435"
)
FRANCE_FUEL_ENTRY_URL = (
    "https://www.data.gouv.fr/datasets/"
    "prix-des-carburants-en-france-flux-instantane-v2-amelioree"
)
FRANCE_FUEL_RESOURCE_URL = (
    "https://www.data.gouv.fr/api/1/datasets/r/"
    "edd67f5b-46d0-4663-9de9-e5db1c880160"
)
FRANCE_GNV_ENTRY_URL = (
    "https://transport.data.gouv.fr/datasets/stations-gnv-publiques-en-france"
)
FRANCE_GNV_CSV_URL = (
    "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/"
    "stations-gnv/exports/csv?use_labels=true"
)
ITALY_URL = (
    "https://www.mimit.gov.it/images/exportCSV/anagrafica_impianti_attivi.csv"
)
SPAIN_URL = (
    "https://energia.serviciosmin.gob.es/ServiciosRestCarburantes/"
    "PreciosCarburantes/EstacionesTerrestres/"
)
FINLAND_URL = "https://afir.digitraffic.fi/api/charging-network/v1/locations"
GREECE_URL = (
    "https://electrokinisi.yme.gov.gr/public/static_files/"
    "GR.IDRO.static.data.latest.json.zip"
)
HRV_ZAGREB_CKAN_API = "https://data.gov.hr/ckan/api/3/action/package_show"
HRV_ZAGREB_DATASETS = {
    "EV": {
        "package_id": "geoportal-elektricne-punionice",
        "entry_url": (
            "https://data.gov.hr/ckan/dataset/geoportal-elektricne-punionice"
        ),
        "source_id": "hrv_zagreb_ev_gis",
    },
    "PTR": {
        "package_id": "geoportal-benzinske-postaje",
        "entry_url": (
            "https://data.gov.hr/ckan/en/dataset/geoportal-benzinske-postaje"
        ),
        "source_id": "hrv_zagreb_fuel_gis",
    },
}
HUN_MOBILITI_EMOBI_URL = (
    "https://www.mobiliti.hu/emobilitas/nyilvanos-toltes/"
    "hol-tolthetek/e-mobi-toltok"
)
LITHUANIA_URL = "https://ev.vialietuva.lt/ocpi/2.3.0/locations"
LATVIA_STATIC_CARD_ID = "d8e419c3-1585-4666-9067-85712befd2c4"
LATVIA_STATIC_ENTRY_URL = (
    "https://transportdata.gov.lv/en/card/" + LATVIA_STATIC_CARD_ID
)
LATVIA_METADATA_URL = (
    "https://transportdata.gov.lv/api/v1/metadata/data/"
    + LATVIA_STATIC_CARD_ID
)
LUXEMBOURG_ENTRY_URL = (
    "https://data.public.lu/en/datasets/"
    "bornes-de-chargement-publiques-pour-voitures-electriques-du-plusieurs-operateurs-1/"
)
LUXEMBOURG_RESOURCE_PERMALINK = (
    "https://data.public.lu/en/datasets/r/"
    "6ef40d69-b8f5-453c-bd27-b644d0969cc6"
)
NETHERLANDS_DOT_NL_ENTRY_URL = (
    "https://docs.ndw.nu/en/data-uitwisseling/"
    "interface-beschrijvingen/dafne-api/dafne_api_consumer_pull/"
)
NETHERLANDS_DOT_NL_OCPI_URL = (
    "https://opendata.ndw.nu/charging_point_locations_ocpi.json.gz"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=SOURCES, action="append")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def load_boundary(iso3: str):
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
        timeout=httpx.Timeout(180.0),
        headers={
            "User-Agent": "AAACDEIM station-source research/1.0",
            "Accept": "application/json, application/geo+json, text/csv, */*",
        },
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


def iter_gzip_json_array(binary_handle: Any) -> Iterable[Mapping[str, Any]]:
    """Yield a top-level JSON array without materializing the expanded payload."""
    decoder = json.JSONDecoder()
    with gzip.GzipFile(fileobj=binary_handle, mode="rb") as compressed:
        text_handle = io.TextIOWrapper(compressed, encoding="utf-8")
        buffer = ""
        started = False
        eof = False
        while True:
            if not eof and len(buffer) < 1024 * 1024:
                chunk = text_handle.read(1024 * 1024)
                if chunk:
                    buffer += chunk
                else:
                    eof = True
            if not started:
                index = 0
                while index < len(buffer) and buffer[index].isspace():
                    index += 1
                if index >= len(buffer):
                    if eof:
                        raise ValueError("Compressed JSON payload is empty")
                    continue
                if buffer[index] != "[":
                    raise ValueError("Expected a top-level JSON array")
                buffer = buffer[index + 1 :]
                started = True
            index = 0
            while index < len(buffer) and (
                buffer[index].isspace() or buffer[index] == ","
            ):
                index += 1
            if index < len(buffer) and buffer[index] == "]":
                return
            if index >= len(buffer):
                buffer = ""
                if eof:
                    raise ValueError("Compressed JSON array ended unexpectedly")
                continue
            try:
                item, end = decoder.raw_decode(buffer, index)
            except json.JSONDecodeError:
                if eof:
                    raise ValueError("Compressed JSON contains a truncated item")
                chunk = text_handle.read(1024 * 1024)
                if chunk:
                    buffer += chunk
                else:
                    eof = True
                continue
            if not isinstance(item, Mapping):
                raise ValueError("Expected objects inside the top-level JSON array")
            yield item
            buffer = buffer[end:]


def write_raw(path: Path, data: bytes) -> None:
    if path.exists():
        raise FileExistsError("Immutable raw evidence already exists: {}".format(path))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def coordinate(
    raw_lon: Any,
    raw_lat: Any,
    preferred: Any,
    rejected: Counter,
) -> Optional[Tuple[float, float]]:
    try:
        lon = float(str(raw_lon).strip().replace(",", "."))
        lat = float(str(raw_lat).strip().replace(",", "."))
    except (TypeError, ValueError):
        rejected["invalid_coordinate"] += 1
        return None
    if not (-180 <= lon <= 180 and -90 <= lat <= 90):
        rejected["invalid_coordinate"] += 1
        return None
    if not preferred.covers(Point(lon, lat)):
        rejected["outside_adm0"] += 1
        return None
    return lon, lat


def target_path(iso3: str, facility_type: str, source_id: str) -> Path:
    return (
        REPO_ROOT
        / REGION
        / iso3
        / facility_type
        / "Stations"
        / "stations_{}_{}_{}_standardized.csv".format(
            iso3.lower(), facility_type.lower(), source_id
        )
    )


def make_result(
    *,
    source_id: str,
    iso3: str,
    facility_type: str,
    entry_url: str,
    boundary_path: Path,
    raw_files: Sequence[Path],
    raw_rows: int,
    rows: Sequence[Mapping[str, Any]],
    rejected: Mapping[str, int],
    source_updated_at: str,
    notes: Sequence[str],
    dry_run: bool,
    overwrite: bool,
    partial_network_only: bool = False,
    license_or_permission: str = (
        "Official public endpoint; retain provider attribution and dataset terms"
    ),
) -> Dict[str, Any]:
    source_record_ids = [
        normalize_text(row.get("source_record_id")) for row in rows
    ]
    missing_source_record_ids = sum(not value for value in source_record_ids)
    duplicate_source_record_ids = len(source_record_ids) - len(
        set(source_record_ids)
    )
    if missing_source_record_ids or duplicate_source_record_ids:
        raise ValueError(
            "Source record IDs failed uniqueness gate: missing={}, duplicates={}".format(
                missing_source_record_ids, duplicate_source_record_ids
            )
        )
    target = target_path(iso3, facility_type, source_id)
    if target.exists() and not overwrite:
        raise FileExistsError("{} exists; use --overwrite".format(target))
    if not dry_run:
        write_csv(target, STANDARD_STATION_FIELDS, rows)
    return {
        "source_id": source_id,
        "country_iso3": iso3,
        "facility_type": facility_type,
        "entry_url": entry_url,
        "boundary_path": repo_rel(boundary_path),
        "raw_files": list(raw_files),
        "raw_rows": raw_rows,
        "accepted_rows": len(rows),
        "rejection_counts": dict(rejected),
        "address_only_rows": 0,
        "source_updated_at": source_updated_at,
        "output": target if not dry_run else None,
        "notes": list(notes),
        "partial_network_only": partial_network_only,
        "license_or_permission": license_or_permission,
    }


def stable_group_id(prefix: str, values: Sequence[Any]) -> str:
    payload = "|".join(normalize_text(value).casefold() for value in values)
    return "{}_{}".format(
        prefix,
        hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20],
    )


def safe_float(value: Any) -> Optional[float]:
    try:
        return float(str(value).strip().replace(",", "."))
    except (TypeError, ValueError):
        return None


def current_bnetza_csv(c: httpx.Client) -> Tuple[str, httpx.Response]:
    page = fetch(c, GERMANY_ENTRY_URL)
    page_text = page.content.decode("utf-8", errors="replace")
    matches = re.findall(
        r"""href=["']([^"']*Ladesaeulenregister_BNetzA_[^"']+\.csv)["']""",
        page_text,
        flags=re.IGNORECASE,
    )
    if not matches:
        raise ValueError("Bundesnetzagentur page contains no charging-register CSV")
    return urljoin(GERMANY_ENTRY_URL, matches[0]), page


def cze_arcgis(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "cze_national_ev_arcgis"
    raw_dir = run_dir / "CZE" / "EV" / source_id / "raw"
    raw_files: List[Path] = []
    features: List[Mapping[str, Any]] = []
    with client() as c:
        metadata_response = fetch(c, CZE_ARCGIS_URL, params={"f": "json"})
        metadata = metadata_response.json()
        max_records = int(metadata.get("maxRecordCount") or 2000)
        if not dry_run:
            metadata_path = raw_dir / "layer_metadata.json"
            write_raw(metadata_path, metadata_response.content)
            raw_files.append(metadata_path)
        offset = 0
        for page_number in range(1, 101):
            page_response = fetch(
                c,
                CZE_ARCGIS_URL + "/query",
                params={
                    "f": "geojson",
                    "where": "1=1",
                    "outFields": "*",
                    "outSR": "4326",
                    "orderByFields": "objectid",
                    "resultOffset": offset,
                    "resultRecordCount": max_records,
                },
            )
            page = page_response.json()
            page_features = list(page.get("features") or [])
            features.extend(page_features)
            if not dry_run:
                page_path = raw_dir / "features_page_{:03d}.geojson".format(
                    page_number
                )
                write_raw(page_path, page_response.content)
                raw_files.append(page_path)
            offset += len(page_features)
            if not page.get("exceededTransferLimit"):
                break
            if not page_features:
                raise RuntimeError("Czech ArcGIS pagination stalled")
        else:
            raise RuntimeError("Czech ArcGIS pagination exceeded 100 pages")

    preferred, boundary_path = load_boundary("CZE")
    rejected: Counter = Counter()
    rows: List[Dict[str, Any]] = []
    source_table = (
        ";".join(repo_rel(path) for path in raw_files)
        if raw_files
        else "runtime-only/cze_arcgis_pages"
    )
    for feature in features:
        geometry = dict(feature.get("geometry") or {})
        coords = list(geometry.get("coordinates") or [])
        point = coordinate(
            coords[0] if len(coords) >= 2 else None,
            coords[1] if len(coords) >= 2 else None,
            preferred,
            rejected,
        )
        if not point:
            continue
        lon, lat = point
        properties = dict(feature.get("properties") or {})
        object_id = properties.get("objectid") or feature.get("id")
        address = ", ".join(
            value
            for value in (
                normalize_text(properties.get("ulice")),
                normalize_text(properties.get("psč")),
                normalize_text(properties.get("obec")),
                "Czechia",
            )
            if value
        )
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Czechia",
                iso3="CZE",
                facility_type="EV",
                source_id=source_id,
                source_table=source_table,
                source_url=CZE_ENTRY_URL,
                source_record_id=object_id,
                name=properties.get("provozovatel"),
                lon=lon,
                lat=lat,
                address=address,
                region1="",
                region2=properties.get("obec"),
                category="public EV charging station",
                source_updated_at="2026-01-31",
                attributes={
                    "operator": properties.get("provozovatel"),
                    "cpo_id": properties.get(
                        "id_cpo__identifi_kátor_provozo_"
                    ),
                    "same_address_position": properties.get(
                        "pozice__pořadí_stanice_na_stejn"
                    ),
                    "commissioned_at_epoch_ms": properties.get(
                        "datum_uvedení_do_provozu"
                    ),
                    "charging_type": properties.get("typ_dobíjení"),
                    "connector_power": properties.get("výkon_konektorů"),
                    "connector_standard": properties.get("standard_konektoru"),
                    "connection_method": properties.get("způsob_připojení"),
                },
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="CZE",
            facility_type="EV",
            entry_url=CZE_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=raw_files,
            raw_rows=len(features),
            rows=rows,
            rejected=rejected,
            source_updated_at="2026-01-31",
            notes=[
                "The national catalogue describes this quarterly WGS84 layer as sourced from the Ministry of Industry and Trade register and licensed CC BY 4.0.",
                "Each feature is retained because the official layer explicitly distinguishes multiple station positions at the same address.",
                "This coordinate-bearing January snapshot is a stale provisional baseline pending reconciliation to the newer MPO workbook.",
            ],
            dry_run=dry_run,
            overwrite=overwrite,
            license_or_permission="CC BY 4.0",
        )
    ]


def deu_bnetza(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "deu_bnetza_charging_register"
    raw_dir = run_dir / "DEU" / "EV" / source_id / "raw"
    raw_page_path = raw_dir / "download_page.html"
    raw_path = raw_dir / "charging_register.csv"
    with client() as c:
        resolved_url, page_response = current_bnetza_csv(c)
        response = fetch(c, resolved_url)
    if not dry_run:
        write_raw(raw_page_path, page_response.content)
        write_raw(raw_path, response.content)
    decoded_text = response.content.decode("utf-8-sig", errors="replace")
    decode_replacement_count = decoded_text.count("\ufffd")
    lines = decoded_text.splitlines()
    if len(lines) < 12 or "Ladeeinrichtungs-ID" not in lines[10]:
        raise ValueError("Unexpected Bundesnetzagentur CSV preamble/header")
    source_updated_at = normalize_text(lines[7]).replace(
        "Letzte Aktualisierung vom:", ""
    ).strip(" ;")
    source_rows = list(csv.DictReader(lines[10:], delimiter=";"))
    preferred, boundary_path = load_boundary("DEU")
    rejected: Counter = Counter()
    active_rows: List[Tuple[Mapping[str, Any], float, float]] = []
    for row in source_rows:
        if normalize_text(row.get("Status")).casefold() != "in betrieb":
            rejected["not_in_service"] += 1
            continue
        point = coordinate(
            row.get("Längengrad"), row.get("Breitengrad"), preferred, rejected
        )
        if point:
            active_rows.append((row, point[0], point[1]))

    groups: Dict[Tuple[str, ...], List[Tuple[Mapping[str, Any], float, float]]] = (
        defaultdict(list)
    )
    for row, lon, lat in active_rows:
        key = (
            "{:.5f}".format(lon),
            "{:.5f}".format(lat),
            normalize_text(row.get("Straße")).casefold(),
            normalize_text(row.get("Hausnummer")).casefold(),
            normalize_text(row.get("Postleitzahl")).casefold(),
            normalize_text(row.get("Ort")).casefold(),
        )
        groups[key].append((row, lon, lat))

    source_table = (
        repo_rel(raw_path) if not dry_run else "runtime-only/deu_bnetza.csv"
    )
    rows: List[Dict[str, Any]] = []
    for key, members in sorted(groups.items()):
        representative, lon, lat = members[0]
        operators = sorted(
            {
                normalize_text(member.get("Betreiber"))
                for member, _, _ in members
                if normalize_text(member.get("Betreiber"))
            }
        )
        facility_ids = sorted(
            {
                normalize_text(member.get("Ladeeinrichtungs-ID"))
                for member, _, _ in members
                if normalize_text(member.get("Ladeeinrichtungs-ID"))
            }
        )
        address = ", ".join(
            value
            for value in (
                " ".join(
                    value
                    for value in (
                        normalize_text(representative.get("Straße")),
                        normalize_text(representative.get("Hausnummer")),
                    )
                    if value
                ),
                normalize_text(representative.get("Postleitzahl")),
                normalize_text(representative.get("Ort")),
                "Germany",
            )
            if value
        )
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Germany",
                iso3="DEU",
                facility_type="EV",
                source_id=source_id,
                source_table=source_table,
                source_url=resolved_url,
                source_record_id=stable_group_id("bnetza_site", key),
                name=(
                    representative.get("Standortbezeichnung")
                    or representative.get("Anzeigename (Karte)")
                    or representative.get("Betreiber")
                ),
                lon=lon,
                lat=lat,
                address=address,
                region1=representative.get("Bundesland"),
                region2=representative.get("Kreis/kreisfreie Stadt"),
                category="public EV charging site",
                source_updated_at=source_updated_at,
                attributes={
                    "operators": operators,
                    "charging_equipment_ids": facility_ids,
                    "charging_equipment_count": len(members),
                    "charge_point_count": sum(
                        int(safe_float(member.get("Anzahl Ladepunkte")) or 0)
                        for member, _, _ in members
                    ),
                    "facility_types": sorted(
                        {
                            normalize_text(member.get("Art der Ladeeinrichtung"))
                            for member, _, _ in members
                            if normalize_text(member.get("Art der Ladeeinrichtung"))
                        }
                    ),
                },
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="DEU",
            facility_type="EV",
            entry_url=GERMANY_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=[raw_page_path, raw_path] if not dry_run else [],
            raw_rows=len(source_rows),
            rows=rows,
            rejected=rejected,
            source_updated_at=source_updated_at,
            notes=[
                "Only rows marked In Betrieb are retained.",
                "Charging-equipment rows sharing rounded coordinates and a normalized postal address are aggregated to physical-site granularity.",
                "UTF-8 decode replacement count: {}.".format(
                    decode_replacement_count
                ),
            ],
            dry_run=dry_run,
            overwrite=overwrite,
        )
    ]


def fra_irve(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "fra_national_irve"
    raw_path = run_dir / "FRA" / "EV" / source_id / "raw" / "national_irve.csv"
    with client() as c:
        response = fetch(c, FRANCE_RESOURCE_URL)
    content = response.content
    if not dry_run:
        write_raw(raw_path, content)
    del response

    station_id_counts: Counter = Counter()
    raw_row_count = 0
    with io.TextIOWrapper(
        io.BytesIO(content),
        encoding="utf-8-sig",
        newline="",
    ) as text_stream:
        for row in csv.DictReader(text_stream):
            raw_row_count += 1
            station_id = normalize_text(row.get("id_station_itinerance"))
            if station_id:
                station_id_counts[station_id] += 1

    preferred, boundary_path = load_boundary("FRA")
    rejected: Counter = Counter()
    connector_fields = (
        "prise_type_ef",
        "prise_type_2",
        "prise_type_combo_ccs",
        "prise_type_chademo",
        "prise_type_autre",
    )
    groups: Dict[Tuple[str, ...], Dict[str, Any]] = {}
    source_updated_at = ""
    retrieval_date = utc_now()[:10]
    future_source_date_count = 0
    with io.TextIOWrapper(
        io.BytesIO(content),
        encoding="utf-8-sig",
        newline="",
    ) as text_stream:
        for row in csv.DictReader(text_stream):
            raw_row_date = normalize_text(row.get("date_maj"))
            row_date = (
                raw_row_date
                if raw_row_date[:10] and raw_row_date[:10] <= retrieval_date
                else ""
            )
            if raw_row_date and not row_date:
                future_source_date_count += 1
            source_updated_at = max(source_updated_at, row_date)
            point = coordinate(
                row.get("consolidated_longitude"),
                row.get("consolidated_latitude"),
                preferred,
                rejected,
            )
            if not point:
                continue
            lon, lat = point
            station_id = normalize_text(row.get("id_station_itinerance"))
            if station_id and station_id_counts[station_id] > 1:
                key = ("station_id", station_id.casefold())
            else:
                key = (
                    "site_fingerprint",
                    "{:.5f}".format(lon),
                    "{:.5f}".format(lat),
                    normalize_text(row.get("adresse_station")).casefold(),
                    normalize_text(row.get("nom_station")).casefold(),
                )
            raw_last_modified = normalize_text(row.get("last_modified"))
            last_modified = (
                raw_last_modified
                if raw_last_modified[:10]
                and raw_last_modified[:10] <= retrieval_date
                else ""
            )
            if raw_last_modified and not last_modified:
                future_source_date_count += 1
            update_key = (row_date, last_modified)
            state = groups.get(key)
            if state is None:
                state = {
                    "representative_key": update_key,
                    "representative": {
                        "nom_station": normalize_text(row.get("nom_station")),
                        "nom_enseigne": normalize_text(row.get("nom_enseigne")),
                        "nom_operateur": normalize_text(row.get("nom_operateur")),
                        "adresse_station": normalize_text(
                            row.get("adresse_station")
                        ),
                        "consolidated_code_postal": normalize_text(
                            row.get("consolidated_code_postal")
                        ),
                        "consolidated_commune": normalize_text(
                            row.get("consolidated_commune")
                        ),
                        "date_maj": row_date,
                        "lon": lon,
                        "lat": lat,
                    },
                    "pdc_ids": set(),
                    "station_ids": set(),
                    "operators": set(),
                    "brands": set(),
                    "connector_types": set(),
                    "max_nominal_power_kw": None,
                    "member_count": 0,
                }
                groups[key] = state
            elif update_key > state["representative_key"]:
                state["representative_key"] = update_key
                state["representative"] = {
                    "nom_station": normalize_text(row.get("nom_station")),
                    "nom_enseigne": normalize_text(row.get("nom_enseigne")),
                    "nom_operateur": normalize_text(row.get("nom_operateur")),
                    "adresse_station": normalize_text(
                        row.get("adresse_station")
                    ),
                    "consolidated_code_postal": normalize_text(
                        row.get("consolidated_code_postal")
                    ),
                    "consolidated_commune": normalize_text(
                        row.get("consolidated_commune")
                    ),
                    "date_maj": row_date,
                    "lon": lon,
                    "lat": lat,
                }
            state["member_count"] += 1
            for target_set, value in (
                (state["pdc_ids"], row.get("id_pdc_itinerance")),
                (state["station_ids"], station_id),
                (state["operators"], row.get("nom_operateur")),
                (state["brands"], row.get("nom_enseigne")),
            ):
                normalized = normalize_text(value)
                if normalized:
                    target_set.add(normalized)
            for field in connector_fields:
                if normalize_text(row.get(field)).casefold() == "true":
                    state["connector_types"].add(field)
            power = safe_float(row.get("puissance_nominale"))
            if power is not None:
                current_power = state["max_nominal_power_kw"]
                state["max_nominal_power_kw"] = (
                    power if current_power is None else max(current_power, power)
                )
    del content
    gc.collect()

    source_table = (
        repo_rel(raw_path) if not dry_run else "runtime-only/fra_national_irve.csv"
    )
    rows: List[Dict[str, Any]] = []
    for key, state in sorted(groups.items()):
        representative = state["representative"]
        pdc_ids = sorted(state["pdc_ids"])
        station_ids = sorted(state["station_ids"])
        source_record_id = (
            station_ids[0]
            if key[0] == "station_id"
            else stable_group_id("irve_site", key)
        )
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="France",
                iso3="FRA",
                facility_type="EV",
                source_id=source_id,
                source_table=source_table,
                source_url=FRANCE_ENTRY_URL,
                source_record_id=source_record_id,
                name=(
                    representative.get("nom_station")
                    or representative.get("nom_enseigne")
                    or representative.get("nom_operateur")
                ),
                lon=representative["lon"],
                lat=representative["lat"],
                address=", ".join(
                    value
                    for value in (
                        normalize_text(representative.get("adresse_station")),
                        normalize_text(representative.get("consolidated_code_postal")),
                        normalize_text(representative.get("consolidated_commune")),
                        "France",
                    )
                    if value
                ),
                region1="",
                region2=representative.get("consolidated_commune"),
                category="public EV charging station",
                source_updated_at=representative.get("date_maj"),
                attributes={
                    "station_ids": station_ids,
                    "charge_point_ids": pdc_ids,
                    "charge_point_count": len(pdc_ids)
                    or state["member_count"],
                    "operators": sorted(state["operators"]),
                    "brands": sorted(state["brands"]),
                    "connector_types": sorted(state["connector_types"]),
                    "max_nominal_power_kw": state["max_nominal_power_kw"],
                },
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="FRA",
            facility_type="EV",
            entry_url=FRANCE_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=raw_row_count,
            rows=rows,
            rejected=rejected,
            source_updated_at=source_updated_at,
            notes=[
                "The stable data.gouv.fr resource redirects to the current national IRVE consolidation at retrieval time.",
                "Repeated station IDs are grouped directly; singleton or malformed station IDs are grouped by rounded coordinates, normalized address, and station name.",
                "Future-dated source timestamps excluded from recency ordering: {}.".format(
                    future_source_date_count
                ),
            ],
            dry_run=dry_run,
            overwrite=overwrite,
        )
    ]


def fra_fuel(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "fra_official_open_fuel_stations"
    raw_path = run_dir / "FRA" / "PTR" / source_id / "raw" / "fuel_stations.csv"
    with client() as c:
        response = fetch(c, FRANCE_FUEL_RESOURCE_URL)
    if not dry_run:
        write_raw(raw_path, response.content)
    source_rows = list(
        csv.DictReader(
            response.content.decode("utf-8-sig").splitlines(),
            delimiter=";",
        )
    )
    preferred, boundary_path = load_boundary("FRA")
    rejected: Counter = Counter()
    rows: List[Dict[str, Any]] = []
    source_table = (
        repo_rel(raw_path) if not dry_run else "runtime-only/fra_fuel.csv"
    )
    update_fields = [
        "Prix Gazole mis à jour le",
        "Prix SP95 mis à jour le",
        "Prix E85 mis à jour le",
        "Prix GPLc mis à jour le",
        "Prix E10 mis à jour le",
        "Prix SP98 mis à jour le",
    ]
    for row in source_rows:
        geom = normalize_text(row.get("geom"))
        parts = [part.strip() for part in geom.split(",")]
        point = coordinate(
            parts[1] if len(parts) == 2 else None,
            parts[0] if len(parts) == 2 else None,
            preferred,
            rejected,
        )
        if not point:
            continue
        lon, lat = point
        row_updated_at = max(
            (
                normalize_text(row.get(field))
                for field in update_fields
                if normalize_text(row.get(field))
            ),
            default="",
        )
        prices = {
            fuel: {
                "updated_at": row.get(updated_field),
                "price": row.get(price_field),
            }
            for fuel, updated_field, price_field in (
                ("diesel", "Prix Gazole mis à jour le", "Prix Gazole"),
                ("sp95", "Prix SP95 mis à jour le", "Prix SP95"),
                ("e85", "Prix E85 mis à jour le", "Prix E85"),
                ("lpg", "Prix GPLc mis à jour le", "Prix GPLc"),
                ("e10", "Prix E10 mis à jour le", "Prix E10"),
                ("sp98", "Prix SP98 mis à jour le", "Prix SP98"),
            )
            if normalize_text(row.get(price_field))
        }
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="France",
                iso3="FRA",
                facility_type="PTR",
                source_id=source_id,
                source_table=source_table,
                source_url=FRANCE_FUEL_ENTRY_URL,
                source_record_id=row.get("id"),
                name="",
                lon=lon,
                lat=lat,
                address=", ".join(
                    value
                    for value in (
                        normalize_text(row.get("Adresse")),
                        normalize_text(row.get("Code postal")),
                        normalize_text(row.get("Ville")),
                        "France",
                    )
                    if value
                ),
                region1=row.get("Région"),
                region2=row.get("Département"),
                category="open public road-fuel point of sale",
                source_updated_at=row_updated_at,
                attributes={
                    "population_type": row.get("pop"),
                    "available_fuels": row.get("Carburants disponibles"),
                    "unavailable_fuels": row.get("Carburants indisponibles"),
                    "temporary_outages": row.get(
                        "Carburants en rupture temporaire"
                    ),
                    "definitive_outages": row.get(
                        "Carburants en rupture definitive"
                    ),
                    "automatic_24h": row.get("Automate 24-24 (oui/non)"),
                    "services": row.get("Services proposés"),
                    "opening_hours": row.get("horaires détaillés"),
                    "prices": prices,
                },
            )
        )
    source_updated_at = max(
        (
            normalize_text(row.get(field))
            for row in source_rows
            for field in update_fields
            if normalize_text(row.get(field))
        ),
        default="",
    )
    return [
        make_result(
            source_id=source_id,
            iso3="FRA",
            facility_type="PTR",
            entry_url=FRANCE_FUEL_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=len(source_rows),
            rows=rows,
            rejected=rejected,
            source_updated_at=source_updated_at,
            notes=[
                "The official dataset describes these rows as open referenced points of sale and refreshes the instantaneous feed every ten minutes.",
                "WGS84 coordinates are parsed from geom; the legacy latitude/longitude columns contain scaled integer-like values and are not used as degrees.",
                "Fuel price absence or outage fields are retained as attributes and do not by themselves delete the physical station.",
            ],
            dry_run=dry_run,
            overwrite=overwrite,
        )
    ]


def repair_mojibake(text: str) -> str:
    if any(marker in text for marker in ("Ã", "ï»¿", "Â")):
        try:
            return text.encode("latin1").decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            return text
    return text


def fra_gnv(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "fra_public_gnv"
    raw_path = run_dir / "FRA" / "CNG" / source_id / "raw" / "stations_gnv.csv"
    with client() as c:
        response = fetch(c, FRANCE_GNV_CSV_URL)
    if not dry_run:
        write_raw(raw_path, response.content)
    text = repair_mojibake(response.content.decode("utf-8-sig"))
    source_rows = list(csv.DictReader(text.splitlines(), delimiter=";"))
    preferred, boundary_path = load_boundary("FRA")
    rejected: Counter = Counter()
    rows: List[Dict[str, Any]] = []
    seen_site_keys = set()
    source_table = (
        repo_rel(raw_path) if not dry_run else "runtime-only/fra_gnv.csv"
    )
    for row in source_rows:
        status = normalize_text(row.get("Statut")).casefold()
        if status not in {"ouverte", "ouvert"}:
            rejected["not_open"] += 1
            continue
        fuels = " ".join(
            (
                normalize_text(row.get("Carburant")),
                normalize_text(row.get("Carburant(s)")),
            )
        ).casefold()
        if not any(marker in fuels for marker in ("gnc", "biognc")):
            rejected["not_cng"] += 1
            continue
        point = coordinate(
            row.get("Longitude"), row.get("Latitude"), preferred, rejected
        )
        if not point:
            continue
        lon, lat = point
        site_key = (
            normalize_text(row.get("Exploitant")).casefold(),
            normalize_text(row.get("Rue")).casefold(),
            normalize_text(row.get("Code postal")).casefold(),
            normalize_text(row.get("Commune")).casefold(),
            "{:.6f}".format(lon),
            "{:.6f}".format(lat),
        )
        if site_key in seen_site_keys:
            rejected["duplicate_physical_site"] += 1
            continue
        seen_site_keys.add(site_key)
        source_record_id = stable_group_id("gnv", site_key)
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="France",
                iso3="FRA",
                facility_type="CNG",
                source_id=source_id,
                source_table=source_table,
                source_url=FRANCE_GNV_ENTRY_URL,
                source_record_id=source_record_id,
                name=row.get("Exploitant"),
                lon=lon,
                lat=lat,
                address=", ".join(
                    value
                    for value in (
                        normalize_text(row.get("Rue")),
                        normalize_text(row.get("Code postal")),
                        normalize_text(row.get("Commune")),
                        "France",
                    )
                    if value
                ),
                region1=row.get("Région"),
                region2=row.get("Département"),
                category="open public CNG/bioCNG station",
                source_updated_at="",
                attributes={
                    "status": row.get("Statut"),
                    "opening_year": row.get("Année ouverture"),
                    "opening_month": row.get("Mois ouverture"),
                    "operator": row.get("Exploitant"),
                    "fuel_types": row.get("Carburant(s)")
                    or row.get("Carburant"),
                    "cng": row.get("GNC"),
                    "bio_cng": row.get("BioGNC"),
                    "lng": row.get("GNL"),
                    "heavy_vehicle_access": row.get("Accès PL"),
                    "payment": row.get("Paiement"),
                },
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="FRA",
            facility_type="CNG",
            entry_url=FRANCE_GNV_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=len(source_rows),
            rows=rows,
            rejected=rejected,
            source_updated_at="",
            notes=[
                "Only currently open rows that explicitly offer GNC or bioGNC are mapped to the project CNG type; LNG-only and planned rows are excluded.",
                "The OpenDataSoft CSV is decoded with an explicit reversible mojibake repair when the export is double-encoded.",
            ],
            dry_run=dry_run,
            overwrite=overwrite,
        )
    ]


def ita_mimit(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "ita_mimit_active_fuel"
    raw_path = run_dir / "ITA" / "PTR" / source_id / "raw" / "active_stations.csv"
    with client() as c:
        response = fetch(c, ITALY_URL)
    if not dry_run:
        write_raw(raw_path, response.content)
    text = response.content.decode("utf-8-sig")
    lines = text.splitlines()
    source_updated_at = normalize_text(lines[0] if lines else "")
    source_rows = list(csv.DictReader(lines[1:], delimiter="|"))
    preferred, boundary_path = load_boundary("ITA")
    rejected: Counter = Counter()
    rows: List[Dict[str, Any]] = []
    source_table = repo_rel(raw_path) if not dry_run else "runtime-only/ita_mimit.csv"
    for row in source_rows:
        point = coordinate(
            row.get("Longitudine"), row.get("Latitudine"), preferred, rejected
        )
        if not point:
            continue
        lon, lat = point
        address = ", ".join(
            value
            for value in (
                normalize_text(row.get("Indirizzo")),
                normalize_text(row.get("Comune")),
                normalize_text(row.get("Provincia")),
                "Italy",
            )
            if value
        )
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Italy",
                iso3="ITA",
                facility_type="PTR",
                source_id=source_id,
                source_table=source_table,
                source_url=ITALY_URL,
                source_record_id=row.get("idImpianto"),
                name=row.get("Nome Impianto") or row.get("Bandiera"),
                lon=lon,
                lat=lat,
                address=address,
                region1=row.get("Provincia"),
                region2=row.get("Comune"),
                category=row.get("Tipo Impianto"),
                source_updated_at=source_updated_at,
                attributes={
                    "operator": row.get("Gestore"),
                    "brand": row.get("Bandiera"),
                    "installation_type": row.get("Tipo Impianto"),
                },
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="ITA",
            facility_type="PTR",
            entry_url=ITALY_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=len(source_rows),
            rows=rows,
            rejected=rejected,
            source_updated_at=source_updated_at,
            notes=["MIMIT active-installation registry; all published types are road-facing."],
            dry_run=dry_run,
            overwrite=overwrite,
        )
    ]


def esp_miteco(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    raw_path = run_dir / "ESP" / "PTR" / "esp_miteco_fuel" / "raw" / "stations.json"
    with client() as c:
        response = fetch(c, SPAIN_URL)
    if not dry_run:
        write_raw(raw_path, response.content)
    payload = response.json()
    source_rows = list(payload.get("ListaEESSPrecio") or [])
    source_updated_at = normalize_text(payload.get("Fecha"))
    preferred, boundary_path = load_boundary("ESP")
    type_fields = {
        "PTR": (
            "Precio Biodiesel",
            "Precio Bioetanol",
            "Precio Diésel Renovable",
            "Precio Gasoleo A",
            "Precio Gasoleo B",
            "Precio Gasoleo Premium",
            "Precio Gasolina 95 E10",
            "Precio Gasolina 95 E25",
            "Precio Gasolina 95 E5",
            "Precio Gasolina 95 E5 Premium",
            "Precio Gasolina 95 E85",
            "Precio Gasolina 98 E10",
            "Precio Gasolina 98 E5",
            "Precio Gasolina Renovable",
        ),
        "CNG": (
            "Precio Gas Natural Comprimido",
            "Precio Biogas Natural Comprimido",
        ),
        "HYD": ("Precio Hidrogeno",),
    }
    rows_by_type: Dict[str, List[Dict[str, Any]]] = {
        station_type: [] for station_type in type_fields
    }
    rejected_by_type: Dict[str, Counter] = {
        station_type: Counter() for station_type in type_fields
    }
    source_table = repo_rel(raw_path) if not dry_run else "runtime-only/esp_miteco.json"
    for source_row in source_rows:
        station_types = [
            station_type
            for station_type, fields in type_fields.items()
            if any(normalize_text(source_row.get(field)) for field in fields)
        ]
        for station_type in station_types:
            point = coordinate(
                source_row.get("Longitud (WGS84)"),
                source_row.get("Latitud"),
                preferred,
                rejected_by_type[station_type],
            )
            if not point:
                continue
            lon, lat = point
            address = ", ".join(
                value
                for value in (
                    normalize_text(source_row.get("Dirección")),
                    normalize_text(source_row.get("Localidad")),
                    normalize_text(source_row.get("Municipio")),
                    normalize_text(source_row.get("Provincia")),
                    normalize_text(source_row.get("C.P.")),
                    "Spain",
                )
                if value
            )
            rows_by_type[station_type].append(
                make_station_record(
                    run_id=run_id,
                    country_name="Spain",
                    iso3="ESP",
                    facility_type=station_type,
                    source_id="esp_miteco_fuel",
                    source_table=source_table,
                    source_url=SPAIN_URL,
                    source_record_id=source_row.get("IDEESS"),
                    name=source_row.get("Rótulo"),
                    lon=lon,
                    lat=lat,
                    address=address,
                    region1=source_row.get("Provincia"),
                    region2=source_row.get("Municipio"),
                    region3=source_row.get("Localidad"),
                    category="official retail fuel price station",
                    source_updated_at=source_updated_at,
                    attributes={
                        "opening_hours": source_row.get("Horario"),
                        "sale_type": source_row.get("Tipo Venta"),
                        "prices": {
                            key: value
                            for key, value in source_row.items()
                            if key.startswith("Precio ") and normalize_text(value)
                        },
                    },
                )
            )
    return [
        make_result(
            source_id="esp_miteco_fuel",
            iso3="ESP",
            facility_type=station_type,
            entry_url=SPAIN_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=len(source_rows),
            rows=rows,
            rejected=rejected_by_type[station_type],
            source_updated_at=source_updated_at,
            notes=[
                "Station types are assigned only when the current official response contains a non-empty matching fuel-price field."
            ],
            dry_run=dry_run,
            overwrite=overwrite,
        )
        for station_type, rows in rows_by_type.items()
    ]


def ev_location_row(
    *,
    run_id: str,
    iso3: str,
    country_name: str,
    source_id: str,
    source_table: str,
    source_url: str,
    location: Mapping[str, Any],
    lon: float,
    lat: float,
    source_updated_at: str,
) -> Dict[str, Any]:
    raw_address = location.get("address")
    address = dict(raw_address) if isinstance(raw_address, Mapping) else {}
    raw_operator = location.get("operator")
    operator = dict(raw_operator) if isinstance(raw_operator, Mapping) else {}
    evses = list(location.get("evses") or [])
    connector_types = sorted(
        {
            str(connector.get("standard") or "")
            for evse in evses
            for connector in evse.get("connectors") or []
            if connector.get("standard")
        }
    )
    powers = sorted(
        {
            str(
                connector.get("maxElectricPower")
                or connector.get("max_electric_power")
                or ""
            )
            for evse in evses
            for connector in evse.get("connectors") or []
            if (
                connector.get("maxElectricPower")
                or connector.get("max_electric_power")
            )
        }
    )
    address_text = ", ".join(
        value
        for value in (
            normalize_text(raw_address)
            if isinstance(raw_address, str)
            else normalize_text(address.get("street")),
            normalize_text(location.get("city") or address.get("city")),
            normalize_text(location.get("postal_code") or address.get("postalCode")),
            country_name,
        )
        if value
    )
    return make_station_record(
        run_id=run_id,
        country_name=country_name,
        iso3=iso3,
        facility_type="EV",
        source_id=source_id,
        source_table=source_table,
        source_url=source_url,
        source_record_id=location.get("id"),
        name=location.get("name"),
        lon=lon,
        lat=lat,
        address=address_text,
        region1=location.get("state"),
        region2=location.get("city") or address.get("city"),
        category="public EV charging location",
        source_updated_at=source_updated_at,
        attributes={
            "party_id": location.get("party_id"),
            "operator_name": operator.get("name"),
            "publish": location.get("publish"),
            "evse_count": len(evses),
            "connector_types": connector_types,
            "max_electric_power_values": powers,
            "parking_type": location.get("parking_type"),
        },
    )


def fin_digitraffic(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "fin_digitraffic_afir"
    raw_dir = run_dir / "FIN" / "EV" / source_id / "raw"
    pages: List[Mapping[str, Any]] = []
    raw_files: List[Path] = []
    cursor = ""
    seen = set()
    with client() as c:
        for page_number in range(1, 101):
            params = {"cursor": cursor} if cursor else {}
            response = fetch(c, FINLAND_URL, params=params)
            payload = response.json()
            pages.append(payload)
            raw_path = raw_dir / "locations_page_{:03d}.json".format(page_number)
            if not dry_run:
                write_raw(raw_path, response.content)
                raw_files.append(raw_path)
            next_cursor = str((payload.get("pagination") or {}).get("nextCursor") or "")
            if not next_cursor:
                break
            if next_cursor in seen:
                raise RuntimeError("Digitraffic pagination cursor repeated")
            seen.add(next_cursor)
            cursor = next_cursor
        else:
            raise RuntimeError("Digitraffic pagination exceeded 100 pages")
    features = [
        feature
        for page in pages
        for feature in page.get("features") or []
    ]
    preferred, boundary_path = load_boundary("FIN")
    rejected: Counter = Counter()
    rows = []
    source_table = (
        ";".join(repo_rel(path) for path in raw_files)
        if raw_files
        else "runtime-only/fin_digitraffic_pages"
    )
    for feature in features:
        geometry = dict(feature.get("geometry") or {})
        coordinates = list(geometry.get("coordinates") or [])
        point = coordinate(
            coordinates[0] if len(coordinates) >= 2 else None,
            coordinates[1] if len(coordinates) >= 2 else None,
            preferred,
            rejected,
        )
        if not point:
            continue
        lon, lat = point
        location = dict(feature.get("properties") or {})
        rows.append(
            ev_location_row(
                run_id=run_id,
                iso3="FIN",
                country_name="Finland",
                source_id=source_id,
                source_table=source_table,
                source_url=FINLAND_URL,
                location=location,
                lon=lon,
                lat=lat,
                source_updated_at=str(location.get("modifiedAt") or ""),
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="FIN",
            facility_type="EV",
            entry_url=FINLAND_URL,
            boundary_path=boundary_path,
            raw_files=raw_files,
            raw_rows=len(features),
            rows=rows,
            rejected=rejected,
            source_updated_at=max(
                (str(page.get("modifiedAt") or "") for page in pages), default=""
            ),
            notes=["All cursor pages were fetched and the GeoJSON feature represents one physical location."],
            dry_run=dry_run,
            overwrite=overwrite,
        )
    ]


def gr_myfai(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "gr_myfai_static"
    raw_path = run_dir / "GRC" / "EV" / source_id / "raw" / "static.json.zip"
    with client() as c:
        response = fetch(c, GREECE_URL)
    if not dry_run:
        write_raw(raw_path, response.content)
    archive = zipfile.ZipFile(io.BytesIO(response.content))
    json_names = [name for name in archive.namelist() if name.lower().endswith(".json")]
    if len(json_names) != 1:
        raise ValueError("MYFAI ZIP must contain exactly one JSON file")
    payload = json.loads(archive.read(json_names[0]))
    locations = list(payload.get("Locations") or [])
    preferred, boundary_path = load_boundary("GRC")
    rejected: Counter = Counter()
    rows = []
    source_table = repo_rel(raw_path) if not dry_run else "runtime-only/gr_myfai.zip"
    for location in locations:
        if location.get("publish") is False:
            rejected["not_published"] += 1
            continue
        coords = dict(location.get("coordinates") or {})
        point = coordinate(
            coords.get("longitude"), coords.get("latitude"), preferred, rejected
        )
        if not point:
            continue
        lon, lat = point
        rows.append(
            ev_location_row(
                run_id=run_id,
                iso3="GRC",
                country_name="Greece",
                source_id=source_id,
                source_table=source_table,
                source_url=GREECE_URL,
                location=location,
                lon=lon,
                lat=lat,
                source_updated_at=str(location.get("last_updated") or ""),
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="GRC",
            facility_type="EV",
            entry_url=GREECE_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=len(locations),
            rows=rows,
            rejected=rejected,
            source_updated_at=max(
                (str(row.get("last_updated") or "") for row in locations), default=""
            ),
            notes=["Only published MYFAI locations are included; EVSEs remain nested attributes."],
            dry_run=dry_run,
            overwrite=overwrite,
        )
    ]


def ltu_ocpi(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "ltu_public_ocpi"
    raw_path = run_dir / "LTU" / "EV" / source_id / "raw" / "locations.json"
    with client() as c:
        response = fetch(c, LITHUANIA_URL)
    if not dry_run:
        write_raw(raw_path, response.content)
    payload = response.json()
    locations = list(payload.get("data") or [])
    preferred, boundary_path = load_boundary("LTU")
    rejected: Counter = Counter()
    rows = []
    source_table = repo_rel(raw_path) if not dry_run else "runtime-only/ltu_ocpi.json"
    for location in locations:
        if location.get("publish") is False:
            rejected["not_published"] += 1
            continue
        coords = dict(location.get("coordinates") or {})
        point = coordinate(
            coords.get("longitude"), coords.get("latitude"), preferred, rejected
        )
        if not point:
            continue
        lon, lat = point
        rows.append(
            ev_location_row(
                run_id=run_id,
                iso3="LTU",
                country_name="Lithuania",
                source_id=source_id,
                source_table=source_table,
                source_url=LITHUANIA_URL,
                location=location,
                lon=lon,
                lat=lat,
                source_updated_at=str(location.get("last_updated") or ""),
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="LTU",
            facility_type="EV",
            entry_url=LITHUANIA_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=len(locations),
            rows=rows,
            rejected=rejected,
            source_updated_at=str(payload.get("timestamp") or ""),
            notes=["Public OCPI location rows are retained at physical-location granularity."],
            dry_run=dry_run,
            overwrite=overwrite,
        )
    ]


def local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def first_descendant_text(element: ET.Element, name: str) -> str:
    for child in element.iter():
        if local_name(child.tag) == name and normalize_text(child.text):
            return normalize_text(child.text)
    return ""


def text_under(
    element: ET.Element,
    parent_name: str,
    child_name: str,
) -> str:
    for parent in element.iter():
        if local_name(parent.tag) == parent_name:
            return first_descendant_text(parent, child_name)
    return ""


def cyp_nap_datex(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "cyp_nap_datex_ev"
    raw_path = run_dir / "CYP" / "EV" / source_id / "raw" / "chargers.xml"
    with client() as c:
        response = fetch(c, CYP_NAP_XML_URL)
    content_type = normalize_text(response.headers.get("content-type")).casefold()
    if "xml" not in content_type:
        raise ValueError("Cyprus NAP returned non-XML content type")
    if not dry_run:
        write_raw(raw_path, response.content)
    root = ET.fromstring(response.content)
    charging_points = [
        element
        for element in root.iter()
        if local_name(element.tag) == "chargingPoint"
    ]
    publication_time = first_descendant_text(root, "publicationTime")
    preferred, boundary_path = load_boundary("CYP")
    rejected: Counter = Counter()
    groups: Dict[Tuple[str, ...], List[Dict[str, Any]]] = defaultdict(list)
    for element in charging_points:
        point = coordinate(
            first_descendant_text(element, "longitude"),
            first_descendant_text(element, "latitude"),
            preferred,
            rejected,
        )
        if not point:
            continue
        lon, lat = point
        address = text_under(
            element,
            "chargingPointAddress",
            "value",
        )
        operator = first_descendant_text(element, "chargingPointOperator")
        key = (
            "address_operator",
            normalize_text(address).casefold(),
            normalize_text(operator).casefold(),
        )
        if not address:
            key = (
                "coordinate_operator",
                "{:.5f}".format(lon),
                "{:.5f}".format(lat),
                normalize_text(operator).casefold(),
            )
        groups[key].append(
            {
                "name": first_descendant_text(
                    element, "chargingPointIdentification"
                ),
                "owner": first_descendant_text(element, "chargingPointOwner"),
                "operator": operator,
                "status": text_under(
                    element,
                    "chargingPointStatus",
                    "value",
                ),
                "number_of_connectors": int(
                    safe_float(
                        first_descendant_text(element, "numberOfConnectors")
                    )
                    or 0
                ),
                "lon": lon,
                "lat": lat,
                "address": address,
                "maximum_power": safe_float(
                    first_descendant_text(element, "maximumPower")
                ),
                "creation_date": first_descendant_text(
                    element, "creationDate"
                ),
                "charging_mode": first_descendant_text(
                    element, "chargingMode"
                ),
                "connector_types": sorted(
                    {
                        normalize_text(child.text)
                        for child in element.iter()
                        if local_name(child.tag) == "connectorType"
                        and normalize_text(child.text)
                    }
                ),
                "operating_time": text_under(
                    element,
                    "operatingTime",
                    "value",
                ),
                "power_type": first_descendant_text(element, "powerType"),
            }
        )
    source_table = (
        repo_rel(raw_path) if not dry_run else "runtime-only/cyp_nap_datex.xml"
    )
    rows: List[Dict[str, Any]] = []
    for key, members in sorted(groups.items()):
        representative = members[0]
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Cyprus",
                iso3="CYP",
                facility_type="EV",
                source_id=source_id,
                source_table=source_table,
                source_url=CYP_NAP_ENTRY_URL,
                source_record_id=stable_group_id("cyp_nap_site", key),
                name=representative["name"] or representative["operator"],
                lon=representative["lon"],
                lat=representative["lat"],
                address=", ".join(
                    value
                    for value in (
                        representative["address"],
                        "Cyprus",
                    )
                    if value
                ),
                region1="",
                region2="",
                category="public EV charging site",
                source_updated_at=publication_time,
                attributes={
                    "charging_point_names": sorted(
                        {
                            member["name"]
                            for member in members
                            if member["name"]
                        }
                    ),
                    "owners": sorted(
                        {
                            member["owner"]
                            for member in members
                            if member["owner"]
                        }
                    ),
                    "operators": sorted(
                        {
                            member["operator"]
                            for member in members
                            if member["operator"]
                        }
                    ),
                    "statuses": sorted(
                        {
                            member["status"]
                            for member in members
                            if member["status"]
                        }
                    ),
                    "charging_point_count": len(members),
                    "connector_count": sum(
                        member["number_of_connectors"] for member in members
                    ),
                    "connector_types": sorted(
                        {
                            connector
                            for member in members
                            for connector in member["connector_types"]
                        }
                    ),
                    "max_power": max(
                        (
                            member["maximum_power"]
                            for member in members
                            if member["maximum_power"] is not None
                        ),
                        default=None,
                    ),
                    "creation_dates": sorted(
                        {
                            member["creation_date"]
                            for member in members
                            if member["creation_date"]
                        }
                    ),
                    "charging_modes": sorted(
                        {
                            member["charging_mode"]
                            for member in members
                            if member["charging_mode"]
                        }
                    ),
                    "operating_times": sorted(
                        {
                            member["operating_time"]
                            for member in members
                            if member["operating_time"]
                        }
                    ),
                    "power_types": sorted(
                        {
                            member["power_type"]
                            for member in members
                            if member["power_type"]
                        }
                    ),
                },
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="CYP",
            facility_type="EV",
            entry_url=CYP_NAP_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=len(charging_points),
            rows=rows,
            rejected=rejected,
            source_updated_at=publication_time,
            notes=[
                "Operational and temporarily unavailable charging points are retained; availability is not closure evidence.",
                "Charging-point records sharing a normalized address and operator are aggregated to physical-site granularity.",
                "The official NAP describes Pan-Cypriot coverage, but OCM/OSM reconciliation remains required before claiming all commercial CPO coverage.",
            ],
            dry_run=dry_run,
            overwrite=overwrite,
            partial_network_only=True,
            license_or_permission="CC BY 4.0",
        )
    ]


def lva_nap_datex(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "lva_nap_datex_ev_locations"
    raw_dir = run_dir / "LVA" / "EV" / source_id / "raw"
    metadata_path = raw_dir / "metadata.json"
    xml_path = raw_dir / "latvia_static_locations.xml"
    with client() as c:
        metadata_response = fetch(c, LATVIA_METADATA_URL)
        metadata = metadata_response.json()
        file_records = [
            file_item
            for distribution in metadata.get("field_download_url") or []
            if str(distribution.get("status") or "") == "1"
            for file_item in distribution.get("field_file") or []
            if file_item.get("url")
        ]
        if not file_records:
            raise ValueError("Latvia NAP metadata has no active static XML file")
        file_record = max(
            file_records,
            key=lambda item: int(item.get("fid") or 0),
        )
        xml_response = fetch(c, str(file_record["url"]))
    if not dry_run:
        write_raw(metadata_path, metadata_response.content)
        write_raw(xml_path, xml_response.content)
    root = ET.fromstring(xml_response.content)
    sites = [
        element
        for element in root.iter()
        if local_name(element.tag) == "energyInfrastructureSite"
    ]
    preferred, boundary_path = load_boundary("LVA")
    rejected: Counter = Counter()
    rows: List[Dict[str, Any]] = []
    source_table = (
        ";".join((repo_rel(metadata_path), repo_rel(xml_path)))
        if not dry_run
        else "runtime-only/lva_nap_datex"
    )
    source_updated_at = max(
        (
            normalize_text(distribution.get("field_last_changes_datetime"))
            for distribution in metadata.get("field_download_url") or []
            if normalize_text(distribution.get("field_last_changes_datetime"))
        ),
        default=normalize_text(metadata.get("field_update_datetime")),
    )
    for site in sites:
        point = coordinate(
            first_descendant_text(site, "longitude"),
            first_descendant_text(site, "latitude"),
            preferred,
            rejected,
        )
        if not point:
            continue
        lon, lat = point
        station_elements = [
            element
            for element in site.iter()
            if local_name(element.tag) == "energyInfrastructureStation"
        ]
        refill_points = [
            element
            for element in site.iter()
            if local_name(element.tag) == "refillPoint"
        ]
        evse_ids = sorted(
            {
                normalize_text(element.attrib.get("id"))
                for element in refill_points
                if normalize_text(element.attrib.get("id"))
            }
        )
        external_ids = sorted(
            {
                first_descendant_text(element, "externalIdentifier")
                for element in refill_points
                if first_descendant_text(element, "externalIdentifier")
            }
        )
        connector_types = sorted(
            {
                normalize_text(element.text)
                for refill_point in refill_points
                for element in refill_point.iter()
                if local_name(element.tag) == "connectorType"
                and normalize_text(element.text)
            }
        )
        power_values = [
            numeric
            for refill_point in refill_points
            for element in refill_point.iter()
            if local_name(element.tag) == "maxPowerAtSocket"
            for numeric in [safe_float(element.text)]
            if numeric is not None
        ]
        site_names = [
            first_descendant_text(element, "value")
            for element in list(site)
            if local_name(element.tag) == "name"
        ]
        operators = [
            first_descendant_text(element, "value")
            for element in list(site)
            if local_name(element.tag) == "operator"
        ]
        address_lines = [
            first_descendant_text(element, "text")
            for element in site.iter()
            if local_name(element.tag) == "addressLine"
        ]
        city = first_descendant_text(site, "city")
        postcode = first_descendant_text(site, "postcode")
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Latvia",
                iso3="LVA",
                facility_type="EV",
                source_id=source_id,
                source_table=source_table,
                source_url=LATVIA_STATIC_ENTRY_URL,
                source_record_id=site.attrib.get("id"),
                name=next((name for name in site_names if name), ""),
                lon=lon,
                lat=lat,
                address=", ".join(
                    value
                    for value in (
                        *[line for line in address_lines if line],
                        postcode,
                        city,
                        "Latvia",
                    )
                    if value
                ),
                region1="",
                region2=city,
                category="public EV charging site",
                source_updated_at=source_updated_at,
                attributes={
                    "portal_authority": "Latvia National Access Point",
                    "data_owner": metadata.get("field_data_owner_name")
                    or metadata.get("field_data_provider"),
                    "operator_names": sorted(
                        {operator for operator in operators if operator}
                    ),
                    "station_ids": sorted(
                        {
                            normalize_text(element.attrib.get("id"))
                            for element in station_elements
                            if normalize_text(element.attrib.get("id"))
                        }
                    ),
                    "station_count": len(station_elements),
                    "evse_ids": evse_ids,
                    "external_evse_ids": external_ids,
                    "evse_count": len(refill_points),
                    "connector_types": connector_types,
                    "max_power_at_socket_w": max(power_values, default=None),
                    "datex_publication_type": metadata.get(
                        "field_datex_publication_type"
                    ),
                    "format_model": metadata.get("field_format_model"),
                },
            )
        )
    raw_files = [metadata_path, xml_path] if not dry_run else []
    return [
        make_result(
            source_id=source_id,
            iso3="LVA",
            facility_type="EV",
            entry_url=LATVIA_STATIC_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=raw_files,
            raw_rows=len(sites),
            rows=rows,
            rejected=rejected,
            source_updated_at=source_updated_at,
            notes=[
                "The Latvia National Access Point metadata API is resolved on every run; the temporary XML object URL is not hard-coded.",
                "Portal authority and commercial data owner are retained as separate provenance attributes.",
                "DATEX II refill points and connectors remain nested attributes under one physical energy-infrastructure site row.",
            ],
            dry_run=dry_run,
            overwrite=overwrite,
            license_or_permission=(
                "LICENSE_UNKNOWN: current public NAP metadata does not "
                "state a redistribution licence"
            ),
        )
    ]


def lux_datex(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "lux_multi_operator_datex_ev"
    raw_dir = run_dir / "LUX" / "EV" / source_id / "raw"
    xml_path = raw_dir / "luxembourg_multi_operator_locations.xml"
    with client() as c:
        # The stable data.public.lu permalink redirects to the current publisher
        # object.  Never persist the resolved URL because it may contain a
        # short-lived publisher credential.
        xml_response = fetch(c, LUXEMBOURG_RESOURCE_PERMALINK)
    if not dry_run:
        write_raw(xml_path, xml_response.content)
    root = ET.fromstring(xml_response.content)
    sites = [
        element
        for element in root.iter()
        if local_name(element.tag) == "energyInfrastructureSite"
    ]
    publication_time = first_descendant_text(root, "publicationTime")
    preferred, boundary_path = load_boundary("LUX")
    rejected: Counter = Counter()
    rows: List[Dict[str, Any]] = []
    source_table = (
        repo_rel(xml_path) if not dry_run else "runtime-only/lux_datex"
    )
    for site in sites:
        point = coordinate(
            first_descendant_text(site, "longitude"),
            first_descendant_text(site, "latitude"),
            preferred,
            rejected,
        )
        if not point:
            continue
        lon, lat = point
        station_elements = [
            element
            for element in site.iter()
            if local_name(element.tag) == "energyInfrastructureStation"
        ]
        refill_points = [
            element
            for element in site.iter()
            if local_name(element.tag) == "refillPoint"
        ]
        site_names = [
            first_descendant_text(element, "value")
            for element in list(site)
            if local_name(element.tag) == "name"
        ]
        operators = [
            first_descendant_text(element, "value")
            for element in list(site)
            if local_name(element.tag) == "operator"
        ]
        address_lines = [
            first_descendant_text(element, "text")
            for element in site.iter()
            if local_name(element.tag) == "addressLine"
        ]
        city = first_descendant_text(site, "city")
        postcode = first_descendant_text(site, "postcode")
        evse_ids = sorted(
            {
                normalize_text(element.attrib.get("id"))
                for element in refill_points
                if normalize_text(element.attrib.get("id"))
            }
        )
        external_ids = sorted(
            {
                first_descendant_text(element, "externalIdentifier")
                for element in refill_points
                if first_descendant_text(element, "externalIdentifier")
            }
        )
        connector_types = sorted(
            {
                normalize_text(element.text)
                for refill_point in refill_points
                for element in refill_point.iter()
                if local_name(element.tag) == "connectorType"
                and normalize_text(element.text)
            }
        )
        power_values = [
            numeric
            for refill_point in refill_points
            for element in refill_point.iter()
            if local_name(element.tag) == "maxPowerAtSocket"
            for numeric in [safe_float(element.text)]
            if numeric is not None
        ]
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Luxembourg",
                iso3="LUX",
                facility_type="EV",
                source_id=source_id,
                source_table=source_table,
                source_url=LUXEMBOURG_RESOURCE_PERMALINK,
                source_record_id=site.attrib.get("id"),
                name=next((name for name in site_names if name), ""),
                lon=lon,
                lat=lat,
                address=", ".join(
                    value
                    for value in (
                        *[line for line in address_lines if line],
                        postcode,
                        city,
                        "Luxembourg",
                    )
                    if value
                ),
                region1="",
                region2=city,
                category="public EV charging site",
                source_updated_at=publication_time,
                attributes={
                    "portal_authority": "Luxembourg national open-data portal",
                    "operator_names": sorted(
                        {operator for operator in operators if operator}
                    ),
                    "station_ids": sorted(
                        {
                            normalize_text(element.attrib.get("id"))
                            for element in station_elements
                            if normalize_text(element.attrib.get("id"))
                        }
                    ),
                    "station_count": len(station_elements),
                    "evse_ids": evse_ids,
                    "external_evse_ids": external_ids,
                    "evse_count": len(refill_points),
                    "connector_types": connector_types,
                    "max_power_at_socket_w": max(power_values, default=None),
                },
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="LUX",
            facility_type="EV",
            entry_url=LUXEMBOURG_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=[xml_path] if not dry_run else [],
            raw_rows=len(sites),
            rows=rows,
            rejected=rejected,
            source_updated_at=publication_time,
            notes=[
                "The stable data.public.lu resource permalink is resolved on every run; the credential-bearing publisher redirect is never persisted.",
                "DATEX II refill points and connectors remain nested attributes under one physical energy-infrastructure site row.",
                "The official dataset describes multiple operators; OCM, OSM, and Foursquare reconciliation remains required before any exhaustive-coverage claim.",
            ],
            dry_run=dry_run,
            overwrite=overwrite,
            license_or_permission=(
                "LICENSE_UNKNOWN: the current data.public.lu dataset page "
                "shows no specified redistribution licence"
            ),
        )
    ]


def nld_dot_nl(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "nld_dot_nl_ocpi_ev"
    raw_dir = run_dir / "NLD" / "EV" / source_id / "raw"
    raw_path = raw_dir / "charging_point_locations_ocpi.json.gz"
    with client() as c:
        response = fetch(c, NETHERLANDS_DOT_NL_OCPI_URL)
    if not dry_run:
        write_raw(raw_path, response.content)
        binary_handle: Any = raw_path.open("rb")
    else:
        binary_handle = io.BytesIO(response.content)
    preferred, boundary_path = load_boundary("NLD")
    rejected: Counter = Counter()
    rows: List[Dict[str, Any]] = []
    source_table = (
        repo_rel(raw_path) if not dry_run else "runtime-only/nld_dot_nl"
    )
    max_last_updated = ""
    raw_rows = 0
    try:
        for location in iter_gzip_json_array(binary_handle):
            raw_rows += 1
            if location.get("publish") is False:
                rejected["not_published"] += 1
                continue
            if normalize_text(location.get("country")).upper() not in {
                "",
                "NLD",
            } or normalize_text(location.get("country_code")).upper() not in {
                "",
                "NL",
            }:
                rejected["country_mismatch"] += 1
                continue
            coordinates = location.get("coordinates") or {}
            point = coordinate(
                coordinates.get("longitude"),
                coordinates.get("latitude"),
                preferred,
                rejected,
            )
            if not point:
                continue
            lon, lat = point
            evses = location.get("evses") or []
            connectors = [
                connector
                for evse in evses
                for connector in (evse.get("connectors") or [])
            ]
            last_updated = normalize_text(location.get("last_updated"))
            if last_updated > max_last_updated:
                max_last_updated = last_updated
            operator = location.get("operator") or {}
            owner = location.get("owner") or {}
            suboperator = location.get("suboperator") or {}
            power_values = [
                value
                for connector in connectors
                for value in [safe_float(connector.get("max_electric_power"))]
                if value is not None
            ]
            rows.append(
                make_station_record(
                    run_id=run_id,
                    country_name="Netherlands",
                    iso3="NLD",
                    facility_type="EV",
                    source_id=source_id,
                    source_table=source_table,
                    source_url=NETHERLANDS_DOT_NL_OCPI_URL,
                    source_record_id="{}:{}:{}".format(
                        normalize_text(location.get("country_code")).upper()
                        or "NL",
                        normalize_text(location.get("party_id")).upper()
                        or "UNKNOWN_PARTY",
                        normalize_text(location.get("id")),
                    ),
                    name=location.get("name"),
                    lon=lon,
                    lat=lat,
                    address=", ".join(
                        value
                        for value in (
                            normalize_text(location.get("address")),
                            normalize_text(location.get("postal_code")),
                            normalize_text(location.get("city")),
                            "Netherlands",
                        )
                        if value
                    ),
                    region1=location.get("state"),
                    region2=location.get("city"),
                    category="public EV charging site",
                    source_updated_at=last_updated,
                    attributes={
                        "portal_authority": "NDW DOT-NL / NAP-EV",
                        "party_id": location.get("party_id"),
                        "operator_name": operator.get("name"),
                        "owner_name": owner.get("name"),
                        "suboperator_name": suboperator.get("name"),
                        "parking_type": location.get("parking_type"),
                        "time_zone": location.get("time_zone"),
                        "evse_ids": sorted(
                            {
                                normalize_text(
                                    evse.get("evse_id") or evse.get("uid")
                                )
                                for evse in evses
                                if normalize_text(
                                    evse.get("evse_id") or evse.get("uid")
                                )
                            }
                        ),
                        "evse_count": len(evses),
                        "evse_statuses": sorted(
                            {
                                normalize_text(evse.get("status"))
                                for evse in evses
                                if normalize_text(evse.get("status"))
                            }
                        ),
                        "connector_count": len(connectors),
                        "connector_standards": sorted(
                            {
                                normalize_text(connector.get("standard"))
                                for connector in connectors
                                if normalize_text(connector.get("standard"))
                            }
                        ),
                        "power_types": sorted(
                            {
                                normalize_text(connector.get("power_type"))
                                for connector in connectors
                                if normalize_text(connector.get("power_type"))
                            }
                        ),
                        "max_electric_power_w": max(power_values, default=None),
                    },
                )
            )
    finally:
        binary_handle.close()
    return [
        make_result(
            source_id=source_id,
            iso3="NLD",
            facility_type="EV",
            entry_url=NETHERLANDS_DOT_NL_ENTRY_URL,
            boundary_path=boundary_path,
            raw_files=[raw_path] if not dry_run else [],
            raw_rows=raw_rows,
            rows=rows,
            rejected=rejected,
            source_updated_at=(
                max_last_updated
                or normalize_text(response.headers.get("last-modified"))
            ),
            notes=[
                "The anonymous NDW DOT-NL whole-country OCPI location dump is resolved from its stable official URL on every run.",
                "The compressed top-level array is parsed incrementally; each OCPI Location remains one physical station row with nested EVSE and connector attributes.",
                "Rows explicitly marked publish=false, country mismatches, and coordinates outside the preferred ADM0 boundary are excluded with reason counts.",
            ],
            dry_run=dry_run,
            overwrite=overwrite,
            license_or_permission=(
                "Official NDW open-data endpoint; retain NDW/DOT-NL "
                "attribution and re-check portal terms before redistribution"
            ),
        )
    ]


def hrv_zagreb_gis(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    preferred, boundary_path = load_boundary("HRV")
    results: List[Dict[str, Any]] = []
    with client() as c:
        for facility_type, spec in HRV_ZAGREB_DATASETS.items():
            source_id = spec["source_id"]
            raw_dir = run_dir / "HRV" / facility_type / source_id / "raw"
            metadata_path = raw_dir / "ckan_package_show.json"
            geojson_path = raw_dir / "zagreb_locations.geojson"
            metadata_response = fetch(
                c,
                HRV_ZAGREB_CKAN_API,
                params={"id": spec["package_id"]},
            )
            metadata_payload = metadata_response.json()
            if not metadata_payload.get("success"):
                raise ValueError(
                    "Croatia CKAN package_show did not return success=true"
                )
            metadata = metadata_payload["result"]
            geojson_resources = [
                resource
                for resource in metadata.get("resources") or []
                if normalize_text(resource.get("format")).lower() == "geojson"
                and resource.get("url")
            ]
            if not geojson_resources:
                raise ValueError("Croatia CKAN package has no GeoJSON resource")
            geojson_resource = max(
                geojson_resources,
                key=lambda resource: normalize_text(
                    resource.get("last_modified")
                    or resource.get("metadata_modified")
                ),
            )
            geojson_response = fetch(c, str(geojson_resource["url"]))
            geojson = geojson_response.json()
            if not dry_run:
                write_raw(metadata_path, metadata_response.content)
                write_raw(geojson_path, geojson_response.content)
            rejected: Counter = Counter()
            rows: List[Dict[str, Any]] = []
            source_table = (
                ";".join((repo_rel(metadata_path), repo_rel(geojson_path)))
                if not dry_run
                else "runtime-only/hrv_zagreb_gis"
            )
            features = geojson.get("features") or []
            for feature in features:
                geometry = feature.get("geometry") or {}
                coordinates = geometry.get("coordinates") or []
                if geometry.get("type") != "Point" or len(coordinates) < 2:
                    rejected["invalid_coordinate"] += 1
                    continue
                point = coordinate(
                    coordinates[0],
                    coordinates[1],
                    preferred,
                    rejected,
                )
                if not point:
                    continue
                lon, lat = point
                properties = feature.get("properties") or {}
                object_id = normalize_text(
                    properties.get("OBJECTID_1")
                    or properties.get("OBJECTID")
                    or feature.get("id")
                )
                rows.append(
                    make_station_record(
                        run_id=run_id,
                        country_name="Croatia",
                        iso3="HRV",
                        facility_type=facility_type,
                        source_id=source_id,
                        source_table=source_table,
                        source_url=spec["entry_url"],
                        source_record_id="{}:{}".format(
                            spec["package_id"], object_id
                        ),
                        name=properties.get("NAZIV"),
                        lon=lon,
                        lat=lat,
                        address=", ".join(
                            value
                            for value in (
                                normalize_text(properties.get("ADRESA")),
                                "Zagreb",
                                "Croatia",
                            )
                            if value
                        ),
                        region1="City of Zagreb",
                        region2="Zagreb",
                        category=(
                            "public EV charging site"
                            if facility_type == "EV"
                            else "petroleum fuel station"
                        ),
                        source_updated_at=metadata.get("metadata_modified"),
                        attributes={
                            "coverage_scope": "PARTIAL_REGION_ONLY",
                            "publisher": metadata.get("organization", {}).get(
                                "title"
                            ),
                            "ckan_package_id": spec["package_id"],
                            "ckan_resource_id": geojson_resource.get("id"),
                            "socket_count": properties.get("BROJ_UTICNICA"),
                            "socket_type": properties.get("TIP_UTICNICE"),
                            "raw_properties": properties,
                        },
                    )
                )
            results.append(
                make_result(
                    source_id=source_id,
                    iso3="HRV",
                    facility_type=facility_type,
                    entry_url=spec["entry_url"],
                    boundary_path=boundary_path,
                    raw_files=(
                        [metadata_path, geojson_path] if not dry_run else []
                    ),
                    raw_rows=len(features),
                    rows=rows,
                    rejected=rejected,
                    source_updated_at=normalize_text(
                        metadata.get("metadata_modified")
                    ),
                    notes=[
                        "PARTIAL_REGION_ONLY: this official Grad Zagreb GIS covers the City of Zagreb and must not be described as Croatia-wide coverage.",
                        "The CKAN package_show endpoint resolves the current GeoJSON resource on every run; both metadata and coordinate payload are retained.",
                        "The national Croatia baseline remains the reconciled OSM/OCM/Foursquare/open-source universe.",
                    ],
                    dry_run=dry_run,
                    overwrite=overwrite,
                    partial_network_only=True,
                    license_or_permission="Otvorena dozvola (Open Licence)",
                )
            )
    return results


def hun_mobiliti_emobi(
    run_id: str, run_dir: Path, dry_run: bool, overwrite: bool
) -> List[Dict[str, Any]]:
    source_id = "hun_mobiliti_emobi_ev"
    raw_dir = run_dir / "HUN" / "EV" / source_id / "raw"
    html_path = raw_dir / "emobi_charging_sites.html"
    with client() as c:
        response = fetch(c, HUN_MOBILITI_EMOBI_URL)
    if not dry_run:
        write_raw(html_path, response.content)
    soup = BeautifulSoup(response.content, "html.parser")
    items = soup.select("div.faq.faqtolto")
    preferred, boundary_path = load_boundary("HUN")
    rejected: Counter = Counter()
    rows: List[Dict[str, Any]] = []
    source_table = (
        repo_rel(html_path) if not dry_run else "runtime-only/hun_mobiliti_emobi"
    )
    for item in items:
        title = normalize_text(
            item.find("h4").get_text(" ", strip=True) if item.find("h4") else ""
        )
        address_element = item.select_one(".address")
        address = normalize_text(
            address_element.get_text(" ", strip=True)
            if address_element
            else ""
        )
        address = re.sub(r"^Cím:\s*", "", address, flags=re.IGNORECASE)
        connector_element = item.select_one(".connector")
        connector_text = normalize_text(
            connector_element.get_text(" ", strip=True)
            if connector_element
            else ""
        )
        advanced_element = item.select_one(".advancedinfo")
        advanced = normalize_text(
            advanced_element.get_text(" ", strip=True)
            if advanced_element
            else ""
        )
        id_match = re.search(
            r"Töltőazonosító:\s*([A-Za-z0-9_.:/-]+)", advanced
        )
        gps_match = re.search(
            r"GPS koordináták:\s*(-?\d+(?:\.\d+)?)\s*,\s*"
            r"(-?\d+(?:\.\d+)?)",
            advanced,
        )
        if not id_match:
            rejected["missing_source_record_id"] += 1
            continue
        if not gps_match:
            rejected["invalid_coordinate"] += 1
            continue
        point = coordinate(
            gps_match.group(2),
            gps_match.group(1),
            preferred,
            rejected,
        )
        if not point:
            continue
        lon, lat = point
        hardware_match = re.search(
            r"Töltő típusa:\s*(.*?)\s+Mérők hitelesítési", advanced
        )
        meter_match = re.search(
            r"Mérők hitelesítési időszakának vége:\s*(.*?)\s+GPS koordináták:",
            advanced,
        )
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Hungary",
                iso3="HUN",
                facility_type="EV",
                source_id=source_id,
                source_table=source_table,
                source_url=HUN_MOBILITI_EMOBI_URL,
                source_record_id=id_match.group(1),
                name=title,
                lon=lon,
                lat=lat,
                address=", ".join(
                    value for value in (address, "Hungary") if value
                ),
                region1="",
                region2=title.split(" - ", 1)[0] if " - " in title else "",
                category="public EV charging site",
                source_updated_at="",
                attributes={
                    "coverage_scope": "PARTIAL_NETWORK_ONLY",
                    "operator_network": "Mobiliti e-Mobi",
                    "connector_description": connector_text,
                    "hardware_type": (
                        normalize_text(hardware_match.group(1))
                        if hardware_match
                        else ""
                    ),
                    "meter_certification_text": (
                        normalize_text(meter_match.group(1))
                        if meter_match
                        else ""
                    ),
                    "cms_page_date_rejected": "0001-01-01",
                },
            )
        )
    return [
        make_result(
            source_id=source_id,
            iso3="HUN",
            facility_type="EV",
            entry_url=HUN_MOBILITI_EMOBI_URL,
            boundary_path=boundary_path,
            raw_files=[html_path] if not dry_run else [],
            raw_rows=len(items),
            rows=rows,
            rejected=rejected,
            source_updated_at="",
            notes=[
                "PARTIAL_NETWORK_ONLY: this low-frequency public HTML is the Mobiliti e-Mobi list, not the nationwide roaming application database.",
                "Each page card is one physical charger site; connector, hardware, and meter-certification text remain nested attributes.",
                "The CMS date 0001-01-01 is invalid and is never used as source freshness; retrieval time is retained in the immutable source manifest.",
            ],
            dry_run=dry_run,
            overwrite=overwrite,
            partial_network_only=True,
            license_or_permission=(
                "LICENSE_UNKNOWN: public operator page; retain Mobiliti "
                "attribution and re-check reuse terms before redistribution"
            ),
        )
    ]


def write_evidence(
    run_id: str, run_dir: Path, result: Mapping[str, Any], dry_run: bool
) -> None:
    source_dir = (
        run_dir
        / result["country_iso3"]
        / result["facility_type"]
        / result["source_id"]
    )
    raw_files = list(result["raw_files"])
    output = result.get("output")
    output_files = [repo_rel(output)] if output else []
    if not dry_run and result["rejection_counts"]:
        write_csv(
            source_dir / "qa" / "rejected_coordinates.csv",
            ["reason", "sequence", "source_note"],
            [
                {
                    "reason": reason,
                    "sequence": sequence,
                    "source_note": (
                        "Aggregate parser rejection; raw source and exact "
                        "reason totals are retained in this run."
                    ),
                }
                for reason, count in sorted(result["rejection_counts"].items())
                for sequence in range(1, int(count) + 1)
            ],
        )
    manifest = {
        "raw_files": [repo_rel(path) for path in raw_files],
        "source_id": result["source_id"],
        "country_iso3": result["country_iso3"],
        "facility_type": result["facility_type"],
        "status": "dry_run" if dry_run else "completed",
        "retrieved_at_utc": utc_now(),
        "entry_url": result["entry_url"],
        "auth_mode": "none",
        "raw_sha256": {repo_rel(path): sha256_file(path) for path in raw_files},
        "record_count_raw": int(result["raw_rows"]),
        "record_count_parsed": int(result["accepted_rows"]),
        "accepted_coordinate_rows": int(result["accepted_rows"]),
        "address_only_rows": 0,
        "rejected_coordinate_rows": sum(result["rejection_counts"].values()),
        "rejection_counts": result["rejection_counts"],
        "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
        "license_or_permission": result["license_or_permission"],
        "partial_network_only": bool(result["partial_network_only"]),
        "source_date_unknown": not bool(result["source_updated_at"]),
        "source_updated_at": result["source_updated_at"],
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
            "invalid_coordinate_count": int(
                result["rejection_counts"].get("invalid_coordinate", 0)
            )
            + int(result["rejection_counts"].get("outside_adm0", 0)),
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "notes": result["notes"],
            "accepted_coordinate_rows": int(result["accepted_rows"]),
            "rejected_coordinate_rows": sum(result["rejection_counts"].values()),
            "address_only_pending_rows": 0,
            "coordinate_validation_method": "WGS84 plus preferred local ADM0 covers",
            "exec_plan_path": PLAN_PATH,
        },
    )


def main() -> None:
    args = parse_args()
    selected = args.source or list(SOURCES)
    run_dir = REPO_ROOT / REGION / "StationAcquisition" / "runs" / args.run_id
    started = utc_now()
    progress_path = run_dir / "acquisition.progress.json"
    progress: Dict[str, Any] = {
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
        "message": "EU public official source acquisition started.",
        "exec_plan_path": PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    handlers = {
        "cyp_nap_datex": cyp_nap_datex,
        "cze_arcgis": cze_arcgis,
        "deu_bnetza": deu_bnetza,
        "fra_fuel": fra_fuel,
        "fra_gnv": fra_gnv,
        "fra_irve": fra_irve,
        "ita_mimit": ita_mimit,
        "esp_miteco": esp_miteco,
        "fin_digitraffic": fin_digitraffic,
        "gr_myfai": gr_myfai,
        "hrv_zagreb_gis": hrv_zagreb_gis,
        "hun_mobiliti_emobi": hun_mobiliti_emobi,
        "ltu_ocpi": ltu_ocpi,
        "lva_nap_datex": lva_nap_datex,
        "lux_datex": lux_datex,
        "nld_dot_nl": nld_dot_nl,
    }
    results: List[Dict[str, Any]] = []
    for source in selected:
        try:
            source_results = handlers[source](
                args.run_id, run_dir, args.dry_run, args.overwrite
            )
            for result in source_results:
                write_evidence(args.run_id, run_dir, result, args.dry_run)
                results.append(result)
            progress["success_count"] += 1
        except Exception as exc:
            progress["failure_count"] += 1
            progress["errors_tail"].append(
                {
                    "source_id": source,
                    "error": type(exc).__name__,
                    "message": str(exc),
                }
            )
        progress["processed_items"] += 1
        progress["last_processed_id"] = source
        progress["updated_at_utc"] = utc_now()
        atomic_write_json(progress_path, progress)
    progress["status"] = "completed" if not progress["failure_count"] else "failed"
    progress["message"] = "EU public official source acquisition finished."
    progress["updated_at_utc"] = utc_now()
    progress["output_files"] = [
        repo_rel(result["output"]) for result in results if result.get("output")
    ]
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
            "output_files": progress["output_files"],
            "input_row_count": sum(int(result["raw_rows"]) for result in results),
            "output_row_count": sum(
                int(result["accepted_rows"]) for result in results
            ),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": sum(
                int(result["rejection_counts"].get("invalid_coordinate", 0))
                + int(result["rejection_counts"].get("outside_adm0", 0))
                for result in results
            ),
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": int(progress["failure_count"]),
            "notes": ["dry_run"] if args.dry_run else [],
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
