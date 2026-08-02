from __future__ import annotations

import csv
import hashlib
import html as html_module
import json
import os
import re
import time
from io import BytesIO
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Set, Tuple
from urllib.parse import unquote, urljoin, urlsplit
from zipfile import ZipFile

import duckdb
import pandas as pd
from lxml import etree
from shapely.geometry import shape
from bs4 import BeautifulSoup

from .http_client import AcquisitionHttpClient
from .io_utils import (
    atomic_write_json,
    atomic_write_text,
    detect_text_encoding,
    normalize_text,
    sanitize_url,
    schema_hash,
    sha256_file,
    sniff_csv,
    utc_now,
    write_csv,
)


STANDARD_STATION_FIELDS = [
    "task_id",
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
    "source_name",
    "source_record_id",
    "source_url",
    "source_category",
    "source_updated_at",
    "source_attributes_json",
]


def _stable_id(source_id: str, *values: Any) -> str:
    payload = "|".join(normalize_text(value).lower() for value in values)
    return "{}_{}".format(source_id, hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20])


def _float_or_blank(value: Any) -> Any:
    if value in ("", None):
        return ""
    try:
        text = str(value).strip().replace(",", ".")
        return float(text)
    except (TypeError, ValueError):
        return ""


def make_station_record(
    *,
    run_id: str,
    country_name: str,
    iso3: str,
    facility_type: str,
    source_id: str,
    source_table: str,
    source_url: str,
    source_record_id: Any = "",
    name: Any = "",
    lon: Any = "",
    lat: Any = "",
    address: Any = "",
    region1: Any = "",
    region2: Any = "",
    region3: Any = "",
    category: Any = "",
    source_updated_at: Any = "",
    attributes: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    normalized_name = normalize_text(name)
    normalized_address = normalize_text(address)
    record_id = normalize_text(source_record_id)
    station_id = record_id or _stable_id(source_id, normalized_name, normalized_address, lon, lat)
    return {
        "task_id": "{}_{}_{}_{}".format(run_id, iso3.lower(), facility_type.lower(), source_id),
        "country_name": country_name,
        "country_code": iso3,
        "station_type": facility_type,
        "station_id": station_id,
        "station_name": normalized_name,
        "station_lon": _float_or_blank(lon),
        "station_lat": _float_or_blank(lat),
        "station_address": normalized_address,
        "region_level_1": normalize_text(region1),
        "region_level_2": normalize_text(region2),
        "region_level_3": normalize_text(region3),
        "source_station_table": source_table,
        "source_name": source_id,
        "source_record_id": record_id,
        "source_url": sanitize_url(source_url),
        "source_category": normalize_text(category),
        "source_updated_at": normalize_text(source_updated_at),
        "source_attributes_json": json.dumps(
            dict(attributes or {}),
            ensure_ascii=False,
            separators=(",", ":"),
            default=str,
        ),
    }


def walk_jsonld(obj: Any) -> Iterator[Dict[str, Any]]:
    if isinstance(obj, dict):
        yield obj
        for value in obj.values():
            for nested in walk_jsonld(value):
                yield nested
    elif isinstance(obj, list):
        for item in obj:
            for nested in walk_jsonld(item):
                yield nested


class YelloParser:
    ALLOWED_CATEGORY_PATTERN = re.compile(
        r"(?i)^(gas stations?|petrol stations?|service stations(?:\s*-\s*gasoline\s*&\s*oil)?)$"
    )

    @staticmethod
    def advertised_total(html: str) -> Optional[int]:
        text = BeautifulSoup(html, "lxml").get_text(" ", strip=True)
        match = re.search(r"(?i)\b([\d,]+)\s+(?:gas|petrol|service)\s+stations?\s+found\b", text)
        return int(match.group(1).replace(",", "")) if match else None

    @staticmethod
    def showing_range(html: str) -> Tuple[Optional[int], Optional[int], Optional[int]]:
        text = BeautifulSoup(html, "lxml").get_text(" ", strip=True)
        match = re.search(r"(?i)\bshowing\s+([\d,]+)\s*[-–]\s*([\d,]+)\s+of\s+([\d,]+)", text)
        if not match:
            return None, None, None
        return tuple(int(value.replace(",", "")) for value in match.groups())  # type: ignore[return-value]

    @staticmethod
    def pagination_links(html: str, page_url: str) -> List[str]:
        soup = BeautifulSoup(html, "lxml")
        origin = urlsplit(page_url)
        links: List[str] = []
        seen: Set[str] = set()
        selectors = [
            "link[rel~=next][href]",
            "a[rel~=next][href]",
            ".pagination a[href]",
            ".pager a[href]",
            "a.page-link[href]",
        ]
        for selector in selectors:
            for tag in soup.select(selector):
                absolute = urljoin(page_url, str(tag.get("href", "")))
                parsed = urlsplit(absolute)
                if parsed.scheme in {"http", "https"} and parsed.netloc == origin.netloc and absolute not in seen:
                    seen.add(absolute)
                    links.append(absolute)
        return links

    @staticmethod
    def profile_links(html: str, page_url: str) -> List[str]:
        soup = BeautifulSoup(html, "lxml")
        links = []
        seen = set()
        for tag in soup.select("a[href*='/profile/']"):
            absolute = urljoin(page_url, str(tag.get("href", "")))
            if absolute not in seen:
                seen.add(absolute)
                links.append(absolute)
        return links

    @staticmethod
    def view_all_location_links(html: str, page_url: str) -> List[str]:
        soup = BeautifulSoup(html, "lxml")
        links = []
        seen = set()
        for tag in soup.select("a[href]"):
            label = normalize_text(tag.get_text(" ", strip=True))
            href = str(tag.get("href", ""))
            if re.search(r"(?i)view\s+all\s+locations?", label) or re.search(
                r"(?i)(all[-_/]?locations?|locations?[-_/]?all)", href
            ):
                absolute = urljoin(page_url, href)
                if absolute not in seen:
                    seen.add(absolute)
                    links.append(absolute)
        return links

    @classmethod
    def parse_businesses(cls, html: str, page_url: str) -> List[Dict[str, Any]]:
        soup = BeautifulSoup(html, "lxml")
        records: List[Dict[str, Any]] = []
        for script in soup.select("script[type='application/ld+json']"):
            try:
                payload = json.loads(script.string or script.get_text())
            except (TypeError, json.JSONDecodeError):
                continue
            for obj in walk_jsonld(payload):
                object_type = obj.get("@type", "")
                types = object_type if isinstance(object_type, list) else [object_type]
                if not any(value in {"LocalBusiness", "GasStation", "AutomotiveBusiness"} for value in types):
                    continue
                address_obj = obj.get("address", {})
                if isinstance(address_obj, str):
                    address = address_obj
                elif isinstance(address_obj, dict):
                    address = ", ".join(
                        normalize_text(address_obj.get(key, ""))
                        for key in ("streetAddress", "addressLocality", "addressRegion", "postalCode", "addressCountry")
                        if normalize_text(address_obj.get(key, ""))
                    )
                else:
                    address = ""
                geo = obj.get("geo", {}) if isinstance(obj.get("geo"), dict) else {}
                category = normalize_text(obj.get("category", ""))
                records.append(
                    {
                        "name": normalize_text(obj.get("name", "")),
                        "address": address,
                        "telephone": normalize_text(obj.get("telephone", "")),
                        "url": urljoin(page_url, str(obj.get("url", page_url))),
                        "latitude": _float_or_blank(geo.get("latitude")),
                        "longitude": _float_or_blank(geo.get("longitude")),
                        "category": category,
                        "allowed_category": bool(cls.ALLOWED_CATEGORY_PATTERN.match(category)) or "GasStation" in types,
                    }
                )
        if records:
            return records
        name_tag = soup.select_one("h1, .business-name, .profile-name")
        category_tag = soup.select_one(".category, .business-category, [itemprop='category']")
        address_tag = soup.select_one("[itemprop='streetAddress'], .address, .business-address")
        if name_tag:
            records.append(
                {
                    "name": normalize_text(name_tag.get_text(" ", strip=True)),
                    "address": normalize_text(address_tag.get_text(" ", strip=True) if address_tag else ""),
                    "telephone": "",
                    "url": page_url,
                    "latitude": "",
                    "longitude": "",
                    "category": normalize_text(category_tag.get_text(" ", strip=True) if category_tag else ""),
                    "allowed_category": bool(
                        category_tag and cls.ALLOWED_CATEGORY_PATTERN.match(normalize_text(category_tag.get_text(" ", strip=True)))
                    ),
                }
            )
        return records


class CKANAdapter:
    PREFERRED_FORMATS = ("CSV", "GEOJSON", "SHP", "ZIP", "XLSX", "ODS")

    @classmethod
    def discover_resources(cls, package: Mapping[str, Any]) -> List[Dict[str, Any]]:
        resources = []
        for resource in package.get("resources", []) or []:
            if not isinstance(resource, Mapping):
                continue
            fmt = normalize_text(resource.get("format", "")).upper()
            url = normalize_text(resource.get("url", ""))
            if not url:
                continue
            resources.append(
                {
                    "id": normalize_text(resource.get("id", "")),
                    "name": normalize_text(resource.get("name", "")),
                    "format": fmt,
                    "url": url,
                    "created": normalize_text(resource.get("created", "")),
                    "last_modified": normalize_text(resource.get("last_modified", "")),
                    "metadata_modified": normalize_text(package.get("metadata_modified", "")),
                    "priority": cls.PREFERRED_FORMATS.index(fmt) if fmt in cls.PREFERRED_FORMATS else 999,
                }
            )
        return sorted(
            resources,
            key=lambda item: (
                item["priority"],
                item["last_modified"] or item["metadata_modified"] or item["created"],
            ),
            reverse=False,
        )

    @staticmethod
    def validate_package_payload(payload: Mapping[str, Any]) -> Mapping[str, Any]:
        if not payload.get("success"):
            raise ValueError("CKAN package_show did not report success")
        result = payload.get("result")
        if not isinstance(result, Mapping):
            raise ValueError("CKAN package_show has no result object")
        return result


class SocrataAdapter:
    @staticmethod
    def parse_count(payload: Sequence[Mapping[str, Any]]) -> int:
        if not payload:
            raise ValueError("Socrata count query returned no rows")
        value = payload[0].get("count")
        if value is None:
            value = payload[0].get("count_1")
        return int(str(value))

    @staticmethod
    def validate_count(expected: int, actual: int) -> None:
        if expected != actual:
            raise ValueError("COUNT_MISMATCH: expected {}, parsed {}".format(expected, actual))

    @staticmethod
    def fetch_all(
        client: AcquisitionHttpClient,
        domain: str,
        dataset_id: str,
        *,
        select: str = "",
        where: str = "",
        order: str = "",
        page_size: int = 50000,
        app_token: str = "",
    ) -> Tuple[int, List[Dict[str, Any]]]:
        base_url = "{}/resource/{}.json".format(domain.rstrip("/"), dataset_id)
        headers = {"X-App-Token": app_token} if app_token else None
        count_params: Dict[str, Any] = {"$select": "count(*)"}
        if where:
            count_params["$where"] = where
        expected = SocrataAdapter.parse_count(client.get_json(base_url, params=count_params, headers=headers))
        rows: List[Dict[str, Any]] = []
        offset = 0
        while True:
            params: Dict[str, Any] = {"$limit": page_size, "$offset": offset}
            if select:
                params["$select"] = select
            if where:
                params["$where"] = where
            if order:
                params["$order"] = order
            batch = client.get_json(base_url, params=params, headers=headers)
            if not isinstance(batch, list):
                raise ValueError("Socrata response is not a list")
            rows.extend(dict(row) for row in batch)
            if len(batch) < page_size:
                break
            offset += len(batch)
        SocrataAdapter.validate_count(expected, len(rows))
        return expected, rows


class ArcGISAdapter:
    @staticmethod
    def item_service_url(item: Mapping[str, Any], item_data: Optional[Mapping[str, Any]] = None) -> str:
        if item.get("url"):
            return normalize_text(item["url"])
        data = item_data or {}
        for layer in data.get("operationalLayers", []) or []:
            if isinstance(layer, Mapping) and layer.get("url"):
                return normalize_text(layer["url"])
        return ""

    @staticmethod
    def oid_chunks(object_ids: Sequence[Any], max_record_count: int) -> List[List[Any]]:
        if max_record_count <= 0:
            raise ValueError("maxRecordCount must be positive")
        # ArcGIS accepts large record batches but many services reject the resulting
        # GET URI before the query reaches the layer (HTTP 414). Keep ID batches
        # small enough for conservative proxy limits.
        batch_size = min(max_record_count, 100)
        return [
            list(object_ids[index : index + batch_size])
            for index in range(0, len(object_ids), batch_size)
        ]

    @staticmethod
    def feature_to_row(feature: Mapping[str, Any]) -> Dict[str, Any]:
        properties = dict(feature.get("properties") or feature.get("attributes") or {})
        geometry = feature.get("geometry") or {}
        if geometry.get("type") == "Point":
            coordinates = geometry.get("coordinates") or ["", ""]
            properties["_longitude"] = coordinates[0] if len(coordinates) > 0 else ""
            properties["_latitude"] = coordinates[1] if len(coordinates) > 1 else ""
        else:
            if geometry.get("type") in {"Polygon", "MultiPolygon", "LineString", "MultiLineString"}:
                representative = shape(geometry).representative_point()
                properties["_longitude"] = representative.x
                properties["_latitude"] = representative.y
            else:
                properties["_longitude"] = geometry.get("x", "")
                properties["_latitude"] = geometry.get("y", "")
        return properties


class DirectFileAdapter:
    @staticmethod
    def read_rwanda_evci_supplied_workbook(
        path: Path,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Read only named, existing plug-in sites from the supplied workbook."""

        def cell_text(value: Any) -> str:
            return "" if pd.isna(value) else normalize_text(value)

        workbook = pd.ExcelFile(path)
        required_sheet = "Existing Named EVCI"
        if required_sheet not in workbook.sheet_names:
            raise ValueError(
                "SCHEMA_CHANGED: Rwanda supplied workbook is missing '{}'".format(
                    required_sheet
                )
            )
        frame = pd.read_excel(path, sheet_name=required_sheet, header=2)
        required = {
            "Record_ID",
            "Station_Name_Normalized",
            "Area",
            "Province_or_City",
            "Status",
            "Facility_Subtype",
            "Operator_if_Explicit",
            "Source_Page",
        }
        if not required.issubset(set(frame.columns)):
            raise ValueError(
                "SCHEMA_CHANGED: Rwanda EVCI supplied workbook headers changed"
            )
        frame = frame[frame["Record_ID"].notna()].copy()
        rows: List[Dict[str, Any]] = []
        for _, source_row in frame.iterrows():
            status = cell_text(source_row.get("Status", ""))
            subtype = cell_text(source_row.get("Facility_Subtype", ""))
            if "existing" not in status.lower() or "plug-in" not in subtype.lower():
                continue
            area = cell_text(source_row.get("Area", ""))
            province = cell_text(source_row.get("Province_or_City", ""))
            name = cell_text(source_row.get("Station_Name_Normalized", ""))
            rows.append(
                {
                    "id": cell_text(source_row.get("Record_ID", "")),
                    "name": name,
                    "address": ", ".join(
                        value
                        for value in (name, area, province, "Rwanda")
                        if value
                    ),
                    "municipality": area,
                    "region": province,
                    "operator": cell_text(
                        source_row.get("Operator_if_Explicit", "")
                    ),
                    "status": status,
                    "category": subtype,
                    "source_page": cell_text(
                        source_row.get("Source_Page", "")
                    ),
                    "temporal_role": "historical_observation",
                    "source_vintage": "2024-06",
                }
            )
        if len(rows) != 20:
            raise ValueError(
                "COUNT_MISMATCH: expected 20 named existing Rwanda EVCI rows, got {}".format(
                    len(rows)
                )
            )
        return rows, {
            "format": "xlsx",
            "sheets": workbook.sheet_names,
            "selected_sheet": required_sheet,
            "accepted_named_existing_rows": len(rows),
            "planned_rows_excluded": 29,
            "battery_swap_aggregate_rows_excluded": 3,
            "privacy_fields_present": False,
            "encoding_used": "binary",
        }

    @staticmethod
    def read_comoros_logcluster_supplied_workbook(
        path: Path,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Read road-station identities and discard all personal contact fields."""

        def cell_text(value: Any) -> str:
            return "" if pd.isna(value) else normalize_text(value)

        workbook = pd.ExcelFile(path)
        required_sheet = "Road Fuel Stations"
        if required_sheet not in workbook.sheet_names:
            raise ValueError(
                "SCHEMA_CHANGED: Comoros supplied workbook is missing '{}'".format(
                    required_sheet
                )
            )
        frame = pd.read_excel(path, sheet_name=required_sheet, header=2)
        required = {
            "Record_ID",
            "Station_Name_Normalized",
            "Island_or_Location",
            "Physical_Address",
            "Facility_Type",
            "Status",
            "Source_Page",
        }
        if not required.issubset(set(frame.columns)):
            raise ValueError(
                "SCHEMA_CHANGED: Comoros supplied workbook headers changed"
            )
        frame = frame[frame["Record_ID"].notna()].copy()
        rows: List[Dict[str, Any]] = []
        for _, source_row in frame.iterrows():
            name = cell_text(source_row.get("Station_Name_Normalized", ""))
            address = cell_text(source_row.get("Physical_Address", ""))
            island = cell_text(source_row.get("Island_or_Location", ""))
            rows.append(
                {
                    "id": cell_text(source_row.get("Record_ID", "")),
                    "name": name,
                    "address": ", ".join(
                        value for value in (address, island, "Comoros") if value
                    ),
                    "region": island,
                    "status": cell_text(source_row.get("Status", "")),
                    "category": cell_text(
                        source_row.get("Facility_Type", "")
                    ),
                    "source_page": cell_text(
                        source_row.get("Source_Page", "")
                    ),
                    "temporal_role": "historical_observation",
                    "source_vintage": "undated_historical",
                    "current_status": "unknown",
                }
            )
        if len(rows) != 9:
            raise ValueError(
                "COUNT_MISMATCH: expected 9 Comoros road-station rows, got {}".format(
                    len(rows)
                )
            )
        return rows, {
            "format": "xlsx",
            "sheets": workbook.sheet_names,
            "selected_sheet": required_sheet,
            "accepted_historical_station_identities": len(rows),
            "non_road_or_administrative_rows_excluded": 5,
            "personal_contact_columns_discarded": [
                "Contact_Name",
                "Contact_Title",
                "Email",
                "Phone",
            ],
            "encoding_used": "binary",
        }

    @staticmethod
    def read_cardoil_workbook(
        path: Path, iso3: str
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Read the dated Card-Oil network workbook at its real row-4 header."""
        frame = pd.read_excel(path, sheet_name=0, header=3, dtype=object)
        if frame.shape[1] < 14:
            raise ValueError(
                "SCHEMA_CHANGED: Card-Oil workbook has fewer than 14 columns"
            )
        expected_headers = [
            "\u2116",
            "\u0421\u0442\u0440\u0430\u043d\u0430",
            "\u0420\u0435\u0433\u0438\u043e\u043d",
            "\u0413\u043e\u0440\u043e\u0434",
            "\u0422\u0440\u0430\u0441\u0441\u0430",
            "\u041c\u0435\u0441\u0442\u043e\u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d\u0438\u0435",
            "\u0411\u0440\u0435\u043d\u0434",
            "\u0422\u0438\u043f \u043a\u0430\u0440\u0442\u044b",
            "\u0411\u0435\u043d\u0437\u0438\u043d",
            "\u0414\u0422",
            "\u0413\u0410\u0417",
        ]
        if [normalize_text(value) for value in frame.columns[:11]] != expected_headers:
            raise ValueError(
                "SCHEMA_CHANGED: Card-Oil workbook header row changed"
            )
        country_names = {
            "RUS": "\u0420\u041e\u0421\u0421\u0418\u042f",
            "BLR": "\u0411\u0415\u041b\u0410\u0420\u0423\u0421\u042c",
            "KAZ": "\u041a\u0410\u0417\u0410\u0425\u0421\u0422\u0410\u041d",
        }
        if iso3 not in country_names:
            raise ValueError(
                "Card-Oil parser has no country mapping for {}".format(iso3)
            )

        def text(value: Any) -> str:
            return "" if pd.isna(value) else normalize_text(value)

        country_rows = frame[
            frame.iloc[:, 1].map(text).str.upper() == country_names[iso3]
        ].copy()
        petroleum_mask = (
            country_rows.iloc[:, 8].map(text).ne("")
            | country_rows.iloc[:, 9].map(text).ne("")
        )
        accepted = country_rows[petroleum_mask]
        rows: List[Dict[str, Any]] = []
        for _, item in accepted.iterrows():
            record_id = text(item.iloc[0])
            brand = text(item.iloc[6])
            city = text(item.iloc[3])
            region = text(item.iloc[2])
            road = text(item.iloc[4])
            location = text(item.iloc[5])
            address = ", ".join(
                value
                for value in (
                    location,
                    road,
                    city,
                    region,
                    country_names[iso3],
                )
                if value
            )
            rows.append(
                {
                    "id": record_id,
                    "name": "{} {}".format(
                        brand or "Card-Oil", record_id
                    ).strip(),
                    "address": address,
                    "region": region,
                    "municipality": city,
                    "brand": brand,
                    "card_type": text(item.iloc[7]),
                    "petrol": text(item.iloc[8]),
                    "diesel": text(item.iloc[9]),
                    "gas_unspecified_excluded_from_cng": text(item.iloc[10]),
                    "source_row_number": int(item.name) + 5,
                }
            )
        if len({row["id"] for row in rows}) != len(rows):
            raise ValueError(
                "COUNT_MISMATCH: Card-Oil station numbers are duplicated"
            )
        qa = {
            "format": "xlsx",
            "header_row_excel": 4,
            "publisher_rows_all_countries": len(frame),
            "country_rows": len(country_rows),
            "accepted_petrol_or_diesel_rows": len(rows),
            "gas_only_rows_excluded": int((~petroleum_mask).sum()),
            "address_missing_rows": sum(not row["address"] for row in rows),
            "source_generated_at": "2026-07-23",
        }
        return rows, qa

    @staticmethod
    def read_kml_points(
        path: Path,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        raw = path.read_bytes()
        container = "kml"
        member_name = ""
        if raw.startswith(b"PK"):
            container = "kmz"
            with ZipFile(BytesIO(raw)) as archive:
                member_name = next(
                    (
                        name
                        for name in archive.namelist()
                        if name.lower().endswith(".kml")
                    ),
                    "",
                )
                if not member_name:
                    raise ValueError("SCHEMA_CHANGED: KMZ contains no KML member")
                raw = archive.read(member_name)
        if not raw.lstrip().startswith(b"<?xml") and b"<kml" not in raw[:4096]:
            raise ValueError("DOWNLOAD_HTML_NOT_DATA: expected KML or KMZ")
        parser = etree.XMLParser(recover=True, resolve_entities=False, no_network=True)
        root = etree.fromstring(raw, parser=parser)
        namespace = {"k": "http://www.opengis.net/kml/2.2"}
        rows: List[Dict[str, Any]] = []
        nonpoint_count = 0
        for index, placemark in enumerate(root.findall(".//k:Placemark", namespace)):
            coordinates = placemark.findtext(
                ".//k:Point/k:coordinates", default="", namespaces=namespace
            )
            if not normalize_text(coordinates):
                nonpoint_count += 1
                continue
            first_coordinate = normalize_text(coordinates).split()[0]
            parts = [value.strip() for value in first_coordinate.split(",")]
            if len(parts) < 2:
                raise ValueError("SCHEMA_CHANGED: KML Point coordinate is malformed")
            extended = {
                normalize_text(item.get("name")): normalize_text(
                    item.findtext("k:value", default="", namespaces=namespace)
                )
                for item in placemark.findall(".//k:Data", namespace)
                if normalize_text(item.get("name"))
            }
            description_html = placemark.findtext(
                "k:description", default="", namespaces=namespace
            )
            allowed_extended = {
                key: value
                for key, value in extended.items()
                if key
                not in {
                    "Contact number",
                    "Email",
                    "Complaint Reporting Number",
                    "Emergency Contact Number",
                }
            }
            location_value = normalize_text(extended.get("Location"))
            if not location_value:
                location_value = normalize_text(
                    BeautifulSoup(description_html, "lxml")
                    .get_text(" ", strip=True)
                    .split("Contact number:", 1)[0]
                    .removeprefix("Location:")
                )
            rows.append(
                {
                    "id": placemark.get("id") or index,
                    "name": placemark.findtext(
                        "k:name", default="", namespaces=namespace
                    ),
                    "longitude": parts[0],
                    "latitude": parts[1],
                    "address": location_value,
                    "extended_data": allowed_extended,
                    "contact_fields_discarded": [
                        "Contact number",
                        "Email",
                        "Complaint Reporting Number",
                        "Emergency Contact Number",
                    ],
                }
            )
        return rows, {
            "format": container,
            "kml_member": member_name,
            "placemark_count": len(rows) + nonpoint_count,
            "point_count": len(rows),
            "nonpoint_count": nonpoint_count,
            "xml_recovery_error_count": len(parser.error_log),
            "encoding_used": "xml_declared",
        }

    @staticmethod
    def parse_shell_geoapp_payload(
        payload: Any,
    ) -> Tuple[List[Dict[str, Any]], List[Tuple[float, float, float, float]]]:
        """Return station rows and child cluster bounds from Shell Geoapp JSON."""
        if not isinstance(payload, Mapping):
            raise ValueError("SCHEMA_CHANGED: Shell Geoapp response is not an object")
        locations = payload.get("locations", [])
        clusters = payload.get("clusters", [])
        if not isinstance(locations, list) or not isinstance(clusters, list):
            raise ValueError(
                "SCHEMA_CHANGED: Shell Geoapp locations/clusters are not lists"
            )
        if not all(isinstance(row, Mapping) for row in locations):
            raise ValueError("SCHEMA_CHANGED: Shell Geoapp location is not an object")
        bounds: List[Tuple[float, float, float, float]] = []
        for cluster in clusters:
            if not isinstance(cluster, Mapping):
                raise ValueError("SCHEMA_CHANGED: Shell Geoapp cluster is not an object")
            box = cluster.get("bounds")
            if not isinstance(box, Mapping):
                raise ValueError("SCHEMA_CHANGED: Shell Geoapp cluster has no bounds")
            sw = box.get("sw")
            ne = box.get("ne")
            if (
                not isinstance(sw, list)
                or not isinstance(ne, list)
                or len(sw) != 2
                or len(ne) != 2
            ):
                raise ValueError(
                    "SCHEMA_CHANGED: Shell Geoapp cluster bounds are malformed"
                )
            bounds.append((float(sw[1]), float(sw[0]), float(ne[1]), float(ne[0])))
        return [dict(row) for row in locations], bounds

    @staticmethod
    def parse_phoenix_store_locator(payload: Any) -> List[Dict[str, Any]]:
        """Validate and deduplicate the Phoenix public store-locator response."""
        if not isinstance(payload, list) or not all(
            isinstance(row, Mapping) for row in payload
        ):
            raise ValueError(
                "SCHEMA_CHANGED: Phoenix store locator response is not an object list"
            )
        unique: Dict[str, Dict[str, Any]] = {}
        for source_row in payload:
            row = dict(source_row)
            record_id = normalize_text(row.get("id"))
            if not record_id:
                raise ValueError("SCHEMA_CHANGED: Phoenix station row has no ID")
            unique[record_id] = row
        return list(unique.values())

    @staticmethod
    def ensure_data_file(path: Path, content_type: str = "") -> None:
        head = path.read_bytes()[:4096].lstrip()
        lowered_type = content_type.lower()
        if head.lower().startswith((b"<!doctype html", b"<html")) or "text/html" in lowered_type:
            raise ValueError("DOWNLOAD_HTML_NOT_DATA")
        if path.suffix.lower() in {".xlsx", ".xlsm"} and not head.startswith(b"PK"):
            raise ValueError("DOWNLOAD_HTML_NOT_DATA: XLSX zip signature missing")

    @staticmethod
    def read_table(path: Path) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        data = path.read_bytes()
        DirectFileAdapter.ensure_data_file(path)
        suffix = path.suffix.lower()
        if suffix in {".json", ".geojson"} or data.lstrip().startswith((b"{", b"[")):
            payload = json.loads(data.decode("utf-8-sig"))
            if isinstance(payload, list):
                rows = payload
                row_path = "$"
            elif isinstance(payload, Mapping):
                candidate_keys = (
                    "features",
                    "data",
                    "results",
                    "records",
                    "value",
                    "statii",
                )
                selected = next(
                    (
                        key
                        for key in candidate_keys
                        if isinstance(payload.get(key), list)
                    ),
                    "",
                )
                if not selected:
                    raise ValueError("SCHEMA_CHANGED: JSON has no recognized row list")
                rows = payload[selected]
                row_path = "$.{}".format(selected)
                if selected == "features":
                    rows = [ArcGISAdapter.feature_to_row(row) for row in rows]
            else:
                raise ValueError("SCHEMA_CHANGED: JSON root must be an object or list")
            if not all(isinstance(row, Mapping) for row in rows):
                raise ValueError("SCHEMA_CHANGED: JSON row list contains non-object values")
            return [dict(row) for row in rows], {
                "format": "json",
                "encoding_used": "utf-8-sig",
                "row_path": row_path,
            }
        if suffix in {".xlsx", ".xlsm"}:
            workbook = pd.ExcelFile(path)
            rows: List[Dict[str, Any]] = []
            sheets: Dict[str, int] = {}
            for sheet_name in workbook.sheet_names:
                frame = pd.read_excel(path, sheet_name=sheet_name)
                sheets[sheet_name] = len(frame)
                frame["_source_sheet"] = sheet_name
                rows.extend(frame.where(pd.notnull(frame), "").to_dict(orient="records"))
            return rows, {"format": "xlsx", "sheets": sheets, "encoding_used": "binary"}
        encoding, confidence, delimiter = sniff_csv(data)
        text = data.decode(encoding, errors="replace")
        rows = [dict(row) for row in csv.DictReader(text.splitlines(), delimiter=delimiter)]
        return rows, {
            "format": "csv",
            "encoding_used": encoding,
            "encoding_confidence": confidence,
            "delimiter": delimiter,
        }

    @staticmethod
    def read_pea_volta_workbook(
        path: Path,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Read only the 409-site operational PEA VOLTA sheet.

        The workbook's second, hidden sheet is an aggregate/formula sheet and
        must not be interpreted as additional physical stations.
        """
        workbook = pd.ExcelFile(path)
        if not workbook.sheet_names:
            raise ValueError("SCHEMA_CHANGED: PEA VOLTA workbook has no sheets")
        frame = pd.read_excel(path, sheet_name=workbook.sheet_names[0], header=3)
        required = {
            "ลำดับ",
            "ชื่อสถานี PEA ภาษาไทย",
            "ชื่อที่ตั้ง",
            "จังหวัด",
            "ละติดจูด",
            "ลองติดจูด",
        }
        if not required.issubset(set(frame.columns)):
            raise ValueError(
                "SCHEMA_CHANGED: PEA VOLTA operational sheet headers changed"
            )
        frame = frame[pd.to_numeric(frame["ลำดับ"], errors="coerce").notna()].copy()
        rows: List[Dict[str, Any]] = []
        for _, source_row in frame.iterrows():
            attrs = {
                normalize_text(key): ("" if pd.isna(value) else value)
                for key, value in source_row.items()
            }
            address_parts = [
                attrs.get("ชื่อที่ตั้ง", ""),
                attrs.get("ตำบล", ""),
                attrs.get("อำเภอ", ""),
                attrs.get("จังหวัด", ""),
            ]
            rows.append(
                {
                    "id": attrs.get("ลำดับ", ""),
                    "name": attrs.get("ชื่อสถานี PEA ภาษาไทย", ""),
                    "address": ", ".join(
                        normalize_text(value)
                        for value in address_parts
                        if normalize_text(value)
                    ),
                    "municipality": attrs.get("อำเภอ", ""),
                    "region": attrs.get("จังหวัด", ""),
                    "latitude": attrs.get("ละติดจูด", ""),
                    "longitude": attrs.get("ลองติดจูด", ""),
                    "opened_at": attrs.get("วันที่เปิดให้บริการ", ""),
                    "charger_details": attrs.get("ตู้ชาร์จ", ""),
                    "_source_sheet": workbook.sheet_names[0],
                    "_workbook_attributes": attrs,
                }
            )
        return rows, {
            "format": "xlsx",
            "operational_sheet": workbook.sheet_names[0],
            "all_sheets": workbook.sheet_names,
            "excluded_aggregate_sheet_count": max(0, len(workbook.sheet_names) - 1),
            "physical_station_rows": len(rows),
            "encoding_used": "binary",
        }


class StaticHtmlAdapter:
    JAMUNA_MAP_PATTERN = re.compile(
        r"https?://www\.google\.com/maps\?q="
        r"(?P<lat>-?\d{1,2}(?:\.\d+)?),(?P<lon>-?\d{1,12}(?:\.\d+)?)",
        flags=re.IGNORECASE,
    )

    @staticmethod
    def parse_evika_ev_map(html: str) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        soup = BeautifulSoup(html, "lxml")
        rows: List[Dict[str, Any]] = []
        region_counts: List[Dict[str, Any]] = []
        for region in soup.select(".mapregion"):
            title_node = region.select_one(".maptitle")
            title = normalize_text(title_node.get_text(" ", strip=True) if title_node else "")
            match = re.search(r"^(.*?)\s*\((\d+)\)\s*$", title)
            if not match:
                continue
            region_name = normalize_text(match.group(1))
            expected = int(match.group(2))
            addresses = [
                normalize_text(node.get_text(" ", strip=True))
                for node in region.select(".mapcontent li")
                if normalize_text(node.get_text(" ", strip=True))
            ]
            region_counts.append(
                {
                    "region": region_name,
                    "publisher_count": expected,
                    "parsed_count": len(addresses),
                }
            )
            if len(addresses) != expected:
                raise ValueError(
                    "COUNT_MISMATCH: Evika {} parsed {}, expected {}".format(
                        region_name, len(addresses), expected
                    )
                )
            for index, address in enumerate(addresses, start=1):
                rows.append(
                    {
                        "id": hashlib.sha256(
                            address.casefold().encode("utf-8")
                        ).hexdigest()[:20],
                        "name": "Evika EV {}".format(address),
                        "address": "{}, Belarus".format(address),
                        "region": region_name,
                        "source_region_index": index,
                    }
                )
        if not rows:
            raise ValueError("ZERO_PARSED: Evika map has no address rows")
        return rows, {
            "publisher_region_count": len(region_counts),
            "publisher_station_total": sum(
                int(row["publisher_count"]) for row in region_counts
            ),
            "parsed_station_total": len(rows),
            "region_counts": region_counts,
        }

    @staticmethod
    def parse_two_column_address_table(
        html: str, expected_rows: int, name_prefix: str
    ) -> List[Dict[str, Any]]:
        soup = BeautifulSoup(html, "lxml")
        rows: List[Dict[str, Any]] = []
        for table_row in soup.select("table tr"):
            cells = [
                normalize_text(cell.get_text(" ", strip=True))
                for cell in table_row.select("th,td")
            ]
            if len(cells) < 2 or not re.fullmatch(r"\d+", cells[0]):
                continue
            rows.append(
                {
                    "id": cells[0],
                    "name": "{} {}".format(name_prefix, cells[0]),
                    "address": cells[1],
                }
            )
        if len(rows) != expected_rows:
            raise ValueError(
                "COUNT_MISMATCH: {} table parsed {}, expected {}".format(
                    name_prefix, len(rows), expected_rows
                )
            )
        return rows

    @staticmethod
    def parse_saneg_station_table(
        html: str,
    ) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, Any]]:
        soup = BeautifulSoup(html, "lxml")
        physical_rows: List[Dict[str, Any]] = []
        for index, table_row in enumerate(soup.select("table tr"), start=1):
            cells = [
                normalize_text(cell.get_text(" ", strip=True))
                for cell in table_row.select("td")
            ]
            if len(cells) < 2:
                continue
            name, address = cells[-2], cells[-1]
            if not name or not address:
                continue
            physical_rows.append(
                {
                    "id": "SANEG-{:03d}".format(len(physical_rows) + 1),
                    "name": name,
                    "address": "{}, Uzbekistan".format(address),
                    "region": address.split(",", 1)[0],
                }
            )
        if len(physical_rows) != 37:
            raise ValueError(
                "COUNT_MISMATCH: SANEG table parsed {}, expected 37".format(
                    len(physical_rows)
                )
            )
        # The publisher table is ordered by facility section: 15 CNG or
        # multimodal stations, followed by 22 ordinary fuel stations.
        cng = [dict(row, category="CNG") for row in physical_rows[:15]]
        ptr = [dict(row, category="PTR") for row in physical_rows[15:]]
        return {"CNG": cng, "PTR": ptr}, {
            "publisher_rows": len(physical_rows),
            "cng_or_multimodal_rows": len(cng),
            "ordinary_fuel_rows": len(ptr),
        }

    @staticmethod
    def parse_shunkhlai_price_table(
        html: str,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        soup = BeautifulSoup(html, "lxml")
        rows: List[Dict[str, Any]] = []
        for table_row in soup.select("table tr"):
            cells = [
                normalize_text(cell.get_text(" ", strip=True))
                for cell in table_row.select("td")
            ]
            if len(cells) < 3 or not re.fullmatch(r"\d+(?:\.0)?", cells[0]):
                continue
            station_number = str(int(float(cells[0])))
            rows.append(
                {
                    "id": station_number,
                    "name": cells[1] or "Shunkhlai {}".format(station_number),
                    "address": "{}, Mongolia".format(cells[2]),
                    "price_snapshot_fields": cells[3:],
                }
            )
        serials = [int(row["id"]) for row in rows]
        if serials != list(range(1, 110)):
            raise ValueError(
                "COUNT_MISMATCH: Shunkhlai station numbers are not exactly 1..109"
            )
        return rows, {
            "publisher_rows": len(rows),
            "station_number_unique": len({row["id"] for row in rows})
            == len(rows),
        }

    @staticmethod
    def parse_sugdneft_station_javascript(
        html: str, expected_rows: int = 17
    ) -> List[Dict[str, Any]]:
        """Parse the public station array embedded in Sugdneft's locator."""
        block = re.search(
            r"const\s+stations\s*=\s*\[(.*?)\]\s*;",
            html,
            flags=re.DOTALL,
        )
        if not block:
            raise ValueError(
                "SCHEMA_CHANGED: Sugdneft const stations array is absent"
            )
        pattern = re.compile(
            r"""\{\s*id:\s*(?P<id>\d+),\s*
                title:\s*"(?P<title>[^"]*)",\s*
                address:\s*"(?P<address>[^"]*)",\s*
                status:\s*"(?P<status>[^"]*)",\s*
                lat:\s*(?P<lat>-?\d+(?:\.\d+)?),\s*
                lng:\s*(?P<lng>-?\d+(?:\.\d+)?),\s*
                link:\s*"(?P<link>[^"]*)"\s*\}""",
            flags=re.VERBOSE,
        )
        rows = [
            {
                "id": match.group("id"),
                "name": normalize_text(match.group("title")),
                "address": normalize_text(match.group("address")),
                "status": normalize_text(match.group("status")),
                "latitude": float(match.group("lat")),
                "longitude": float(match.group("lng")),
                "map_link": normalize_text(match.group("link")),
            }
            for match in pattern.finditer(block.group(1))
        ]
        serials = [int(row["id"]) for row in rows]
        if len(rows) != expected_rows or serials != list(
            range(1, expected_rows + 1)
        ):
            raise ValueError(
                "COUNT_MISMATCH: Sugdneft parsed {} rows; expected serials 1..{}".format(
                    len(rows), expected_rows
                )
            )
        return rows

    @staticmethod
    def parse_google_mymaps_kml(
        payload: bytes, expected_rows: int
    ) -> List[Dict[str, Any]]:
        """Parse point Placemarks from a publisher-owned Google My Maps KML."""
        soup = BeautifulSoup(payload, "xml")
        rows: List[Dict[str, Any]] = []
        for index, placemark in enumerate(soup.find_all("Placemark"), start=1):
            coordinate_node = placemark.find("coordinates")
            if coordinate_node is None:
                continue
            coordinate_text = normalize_text(
                coordinate_node.get_text(" ", strip=True)
            )
            parts = coordinate_text.split(",")
            if len(parts) < 2:
                raise ValueError(
                    "SCHEMA_CHANGED: My Maps Placemark coordinate is malformed"
                )
            name_node = placemark.find("name")
            description_node = placemark.find("description")
            rows.append(
                {
                    "id": str(index),
                    "name": normalize_text(
                        name_node.get_text(" ", strip=True)
                        if name_node
                        else "Station {}".format(index)
                    ),
                    "address": normalize_text(
                        description_node.get_text(" ", strip=True)
                        if description_node
                        else ""
                    ),
                    "longitude": float(parts[0]),
                    "latitude": float(parts[1]),
                }
            )
        if len(rows) != expected_rows:
            raise ValueError(
                "COUNT_MISMATCH: My Maps KML parsed {}, expected {}".format(
                    len(rows), expected_rows
                )
            )
        return rows

    @staticmethod
    def parse_puma_africa_pdf_tables(
        page_tables: Sequence[Tuple[int, Sequence[Sequence[Sequence[Any]]]]],
        country_iso2: str,
        expected_rows: int,
    ) -> List[Dict[str, Any]]:
        """Parse Puma Energy's public Africa retail-location PDF."""
        rows: List[Dict[str, Any]] = []
        for page_number, tables in page_tables:
            for table in tables:
                for raw_row in table:
                    cells = [
                        normalize_text(value) for value in (raw_row or [])
                    ]
                    if len(cells) != 7 or cells[5].upper() != country_iso2:
                        continue
                    business_name, line1, line2, district, city, _, hours = (
                        cells
                    )
                    if not business_name:
                        continue
                    stable_text = "|".join(
                        value.casefold()
                        for value in (
                            business_name,
                            line1,
                            line2,
                            district,
                            city,
                            country_iso2,
                        )
                    )
                    address = ", ".join(
                        value
                        for value in (line1, line2, district, city)
                        if value
                    )
                    rows.append(
                        {
                            "id": hashlib.sha256(
                                stable_text.encode("utf-8")
                            ).hexdigest()[:20],
                            "name": business_name,
                            "address": address,
                            "locality": city,
                            "region": district,
                            "operating_hours": hours,
                            "source_pdf_page": page_number,
                        }
                    )
        if len(rows) != expected_rows:
            raise ValueError(
                "COUNT_MISMATCH: Puma Africa {} parsed {}, expected {}".format(
                    country_iso2, len(rows), expected_rows
                )
            )
        return rows

    @staticmethod
    def parse_ewura_cng_station_tables(
        first_table: Sequence[Sequence[Any]],
        continuation_table: Sequence[Sequence[Any]],
    ) -> List[Dict[str, Any]]:
        """Parse the 16-row CNG station register in EWURA's fact sheet."""
        rows: List[Dict[str, Any]] = []

        def add_page(
            table: Sequence[Sequence[Any]],
            name_indices: Sequence[int],
            address_indices: Sequence[int],
            year_indices: Sequence[int],
            status_indices: Sequence[int],
        ) -> None:
            current: Optional[Dict[str, Any]] = None
            for raw_row in table:
                cells = [normalize_text(value) for value in (raw_row or [])]
                if not cells:
                    continue
                serial = cells[0] if re.fullmatch(r"\d+", cells[0]) else ""
                if serial:
                    if current:
                        rows.append(current)
                    current = {
                        "id": serial,
                        "name": normalize_text(
                            " ".join(
                                cells[index]
                                for index in name_indices
                                if index < len(cells) and cells[index]
                            )
                        ),
                        "address": normalize_text(
                            " ".join(
                                cells[index]
                                for index in address_indices
                                if index < len(cells) and cells[index]
                            )
                        ),
                        "commissioning_year": next(
                            (
                                cells[index]
                                for index in year_indices
                                if index < len(cells)
                                and re.fullmatch(r"\d{4}|-", cells[index])
                            ),
                            "",
                        ),
                        "status": normalize_text(
                            " ".join(
                                cells[index]
                                for index in status_indices
                                if index < len(cells) and cells[index]
                            )
                        ),
                    }
                    continue
                if current is None:
                    continue
                name_continuation = normalize_text(
                    " ".join(
                        cells[index]
                        for index in name_indices
                        if index < len(cells) and cells[index]
                    )
                )
                address_continuation = normalize_text(
                    " ".join(
                        cells[index]
                        for index in address_indices
                        if index < len(cells) and cells[index]
                    )
                )
                status_continuation = normalize_text(
                    " ".join(
                        cells[index]
                        for index in status_indices
                        if index < len(cells) and cells[index]
                    )
                )
                if name_continuation:
                    current["name"] = normalize_text(
                        "{} {}".format(
                            current["name"], name_continuation
                        )
                    )
                if address_continuation:
                    current["address"] = normalize_text(
                        "{} {}".format(
                            current["address"], address_continuation
                        )
                    )
                if status_continuation:
                    current["status"] = normalize_text(
                        "{} {}".format(
                            current["status"], status_continuation
                        )
                    )
            if current:
                rows.append(current)

        add_page(
            first_table,
            name_indices=(1, 2, 3),
            address_indices=(4,),
            year_indices=(5, 6, 7),
            status_indices=(8,),
        )
        add_page(
            continuation_table,
            name_indices=(1, 2),
            address_indices=(3, 4, 5),
            year_indices=(6, 7, 8),
            status_indices=(9, 10, 11),
        )
        serials = [int(row["id"]) for row in rows]
        if serials != list(range(1, 17)):
            raise ValueError(
                "COUNT_MISMATCH: EWURA CNG serials are not exactly 1..16"
            )
        for row in rows:
            row["status"] = normalize_text(row["status"])
            row["source_pdf_pages"] = [55] if int(row["id"]) <= 6 else [56]
        return rows

    @staticmethod
    def parse_ghana_staroil_station_javascript(
        html: str, minimum_rows: int = 150
    ) -> List[Dict[str, Any]]:
        """Parse StarOil Ghana's public coordinate array."""
        pattern = re.compile(
            r"""\{\s*lat:\s*(?P<lat>-?\d+(?:\.\d+)?),\s*
                lng:\s*(?P<lng>-?\d+(?:\.\d+)?),\s*
                title:\s*'(?P<title>(?:[^'\\]|\\.)*)'\s*\}""",
            flags=re.VERBOSE,
        )
        rows: List[Dict[str, Any]] = []
        for match in pattern.finditer(html):
            title = normalize_text(
                match.group("title").replace("\\'", "'")
            )
            latitude = float(match.group("lat"))
            longitude = float(match.group("lng"))
            stable_text = "{}|{:.7f}|{:.7f}".format(
                title.casefold(), longitude, latitude
            )
            rows.append(
                {
                    "id": hashlib.sha256(
                        stable_text.encode("utf-8")
                    ).hexdigest()[:20],
                    "name": title,
                    "latitude": latitude,
                    "longitude": longitude,
                }
            )
        unique = {
            (row["id"], row["longitude"], row["latitude"]): row
            for row in rows
        }
        rows = list(unique.values())
        if len(rows) < minimum_rows or len(rows) > 500:
            raise ValueError(
                "COUNT_MISMATCH: StarOil Ghana parsed {} unique stations; "
                "expected {}..500".format(len(rows), minimum_rows)
            )
        return rows

    @staticmethod
    def parse_moldova_transautogaz_cng_text(
        text: str,
    ) -> List[Dict[str, Any]]:
        """Parse the one-page historical Transautogaz GNC/GPL register."""
        rows: List[Dict[str, Any]] = []
        current: Optional[Dict[str, Any]] = None
        start = re.compile(
            r"^\s*(\d+)\.\s+(.*?)\s{2,}(GNC(?:,\s*GPL)?)\s{2,}(.*\S)\s*$"
        )
        for line in text.splitlines():
            match = start.match(line.rstrip())
            if match:
                if current:
                    rows.append(current)
                current = {
                    "id": match.group(1),
                    "name": normalize_text(match.group(2)),
                    "category": normalize_text(match.group(3)),
                    "address": normalize_text(match.group(4)),
                    "source_pdf_page": 1,
                    "temporal_role": "historical_observation",
                }
                continue
            if current is None or not normalize_text(line):
                continue
            stripped = normalize_text(line)
            if stripped.startswith("GPL") and "GNC" not in stripped:
                rows.append(current)
                current = None
                continue
            if current["id"] == "9" and stripped == "2":
                current["name"] = "{} 2".format(current["name"])
            elif not re.match(
                r"^(?:Lista|Nr\.|gazului|\(GNC)", stripped
            ):
                current["address"] = normalize_text(
                    "{} {}".format(current["address"], stripped)
                )
        if current:
            rows.append(current)
        if [int(row["id"]) for row in rows] != list(range(1, 13)):
            raise ValueError(
                "COUNT_MISMATCH: Moldova GNC serials are not exactly 1..12"
            )
        return rows

    @staticmethod
    def parse_uzbekistan_ugaz_tables(
        page_tables: Sequence[Tuple[int, Sequence[Sequence[Any]]]],
    ) -> List[Dict[str, Any]]:
        """Parse the official 421-row U-Gas digitized-consumer tables."""
        rows: List[Dict[str, Any]] = []
        for page_number, tables in page_tables:
            for table in tables:
                for cells in table:
                    values = [
                        normalize_text(value).replace("(cid:9)", "")
                        for value in (cells or [])
                    ]
                    if len(values) < 5 or not re.fullmatch(r"\d+", values[0]):
                        continue
                    serial = int(values[0])
                    rows.append(
                        {
                            "id": values[2] or "UGAZ-SERIAL-{:03d}".format(serial),
                            "name": values[1],
                            "address": ", ".join(
                                value
                                for value in (values[3], "Uzbekistan")
                                if value
                            ),
                            "region": values[3],
                            "contract_number": values[2],
                            "digitized_at": values[4],
                            "source_serial": serial,
                            "source_pdf_page": page_number,
                            "temporal_role": "current_partial_register",
                        }
                    )
        rows.sort(key=lambda row: int(row["source_serial"]))
        serials = [int(row["source_serial"]) for row in rows]
        expected_serials = list(range(1, 422))
        missing_serials = sorted(set(expected_serials) - set(serials))
        duplicate_serials = sorted(
            serial for serial in set(serials) if serials.count(serial) > 1
        )
        # The publisher's 2025-06-01 PDF visibly jumps from 62 to 64 at the
        # page break. Preserve the 420 observable rows and expose the anomaly;
        # never synthesize a row 63 merely to satisfy the title's total.
        known_publisher_gap = (
            len(rows) == 420
            and missing_serials == [63]
            and not duplicate_serials
            and min(serials) == 1
            and max(serials) == 421
        )
        if serials != expected_serials and not known_publisher_gap:
            raise ValueError(
                "COUNT_MISMATCH: U-Gas serial sequence changed; missing={}, "
                "duplicates={}".format(missing_serials, duplicate_serials)
            )
        for row in rows:
            row["publisher_missing_serials"] = missing_serials
        return rows

    @staticmethod
    def parse_jamuna_coordinate_text(
        text: str, page_number: int
    ) -> List[Dict[str, Any]]:
        """Extract privacy-minimized station rows from one Jamuna PDF page.

        The official PDF includes proprietor and telephone columns.  Only the
        embedded Google Maps coordinate link and document position are carried
        into parsed data; the source PDF remains immutable restricted evidence.
        """
        rows: List[Dict[str, Any]] = []
        for match_index, match in enumerate(
            StaticHtmlAdapter.JAMUNA_MAP_PATTERN.finditer(text), start=1
        ):
            lat = match.group("lat")
            lon = match.group("lon")
            correction = ""
            lat_value = float(lat)
            lon_value = float(lon)
            # Two publisher-link defects are recoverable without guessing:
            # coordinates are swapped, or the decimal after Bangladesh's
            # two-digit longitude prefix is absent.  Apply a correction only
            # when it moves the pair into a conservative Bangladesh bbox.
            in_bangladesh_bbox = (
                20.0 <= lat_value <= 27.0 and 88.0 <= lon_value <= 93.0
            )
            if (
                not in_bangladesh_bbox
                and 20.0 <= lon_value <= 27.0
                and 88.0 <= lat_value <= 93.0
            ):
                lat, lon = lon, lat
                correction = "swapped_publisher_coordinates"
            elif not in_bangladesh_bbox and lon_value > 180:
                lon_digits = lon.lstrip("-")
                candidate_text = lon_digits[:2] + "." + lon_digits[2:]
                candidate_lon = float(candidate_text)
                if 88.0 <= candidate_lon <= 93.0 and 20.0 <= lat_value <= 27.0:
                    lon = candidate_text
                    correction = "inserted_missing_longitude_decimal"
            rows.append(
                {
                    "id": "p{:02d}-{:03d}".format(page_number, match_index),
                    "name": "Jamuna Oil filling station",
                    "latitude": lat,
                    "longitude": lon,
                    "source_pdf_page": page_number,
                    "map_coordinate_url": match.group(0),
                    "coordinate_correction": correction,
                    "personal_fields_discarded": [
                        "proprietor_name",
                        "personal_contact",
                    ],
                }
            )
        return rows

    @staticmethod
    def parse_padma_page_words(
        words: Sequence[Mapping[str, Any]], page_number: int
    ) -> List[Dict[str, Any]]:
        """Reconstruct Padma's three visual PDF columns from positioned words."""
        lines: List[Tuple[float, List[Mapping[str, Any]]]] = []
        for word in sorted(words, key=lambda item: (float(item["top"]), float(item["x0"]))):
            top = float(word["top"])
            if not lines or abs(lines[-1][0] - top) > 1.0:
                lines.append((top, [word]))
            else:
                lines[-1][1].append(word)

        rows: List[Dict[str, Any]] = []
        current: Optional[Dict[str, Any]] = None
        for _, line_words in lines:
            ordered = sorted(line_words, key=lambda item: float(item["x0"]))
            line_text = " ".join(normalize_text(item.get("text")) for item in ordered)
            account = next(
                (
                    normalize_text(item.get("text"))
                    for item in ordered
                    if float(item["x0"]) < 75
                    and re.fullmatch(r"\d{7}", normalize_text(item.get("text")))
                ),
                "",
            )
            if account:
                if current is not None:
                    rows.append(current)
                current = {
                    "id": account,
                    "_name_parts": [],
                    "_address_parts": [],
                    "source_pdf_page": page_number,
                }
            if current is None:
                continue
            if (
                "TOTAL:" in line_text
                or "PADMA OIL COMPANY" in line_text
                or "A/C No" in line_text
            ):
                continue
            for item in ordered:
                token = normalize_text(item.get("text"))
                if not token or token == account:
                    continue
                x0 = float(item["x0"])
                if 74 <= x0 < 300:
                    current["_name_parts"].append(token)
                elif x0 >= 300:
                    current["_address_parts"].append(token)
        if current is not None:
            rows.append(current)

        output: List[Dict[str, Any]] = []
        for row in rows:
            name = " ".join(row.pop("_name_parts"))
            address = " ".join(row.pop("_address_parts"))
            status_text = "{} {}".format(name, address).upper()
            row.update(
                {
                    "name": name,
                    "address": ", ".join(
                        value for value in (address, "Bangladesh") if value
                    ),
                    "closed_or_revoked": bool(
                        re.search(r"\b(?:TERMINATED|TEMINATED|CANCELLED)\b", status_text)
                    ),
                    "source_vintage": "2019-07-23",
                    "personal_contact_fields_present": False,
                }
            )
            output.append(row)
        return output

    @staticmethod
    def parse_rpgcl_cng_pdf_pages(
        pages: Sequence[Mapping[str, Any]],
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Parse RPGCL's privacy-sensitive historical running-station PDF.

        The publisher table repeats records across page breaks and changes from
        16 to 21 extracted columns. District headings publish an expected
        station count; accepting only the next sequential serial number within
        each district prevents parcel numbers and phone fragments from becoming
        fake records. Proprietor/contact columns are deliberately discarded.
        """
        section_pattern = re.compile(
            r"(?im)^\s*\d+\.\s*([A-Z][A-Z .&'-]+?)-(\d+)\s*$"
        )
        sections: List[Dict[str, Any]] = []
        for page in pages:
            page_number = int(page.get("page_number") or 0)
            positioned_sections = list(page.get("sections") or [])
            if positioned_sections:
                for section in positioned_sections:
                    sections.append(
                        {
                            "district": normalize_text(section["district"]).title(),
                            "expected_count": int(section["expected_count"]),
                            "page_number": page_number,
                            "top": float(section.get("top") or 0.0),
                        }
                    )
            else:
                for fallback_index, (district, expected) in enumerate(
                    section_pattern.findall(str(page.get("text") or ""))
                ):
                    sections.append(
                        {
                            "district": normalize_text(district).title(),
                            "expected_count": int(expected),
                            "page_number": page_number,
                            "top": float(fallback_index),
                        }
                    )
        if not sections:
            raise ValueError("PARSE_ERROR: RPGCL PDF has no district count headings")

        records: List[Dict[str, Any]] = []
        current: Optional[Dict[str, Any]] = None
        current_section: Optional[Dict[str, Any]] = None
        next_serial = 1
        section_record_count = 0

        def append_cells(record: Dict[str, Any], row: Sequence[Any]) -> None:
            width = len(row)
            if width == 1:
                value = normalize_text(row[0])
                if value:
                    record["_site_parts"].append(value)
                return
            if width not in {16, 17, 18, 21}:
                return
            name_index = width - 11
            site_index = name_index + 3
            district_index = name_index + 6
            id_value = normalize_text(row[4] if width > 4 else "")
            if re.fullmatch(r"\d{1,4}", id_value):
                record["_id_candidates"].append(id_value)
            for key, index in (
                ("_name_parts", name_index),
                ("_site_parts", site_index),
                ("_district_parts", district_index),
            ):
                value = normalize_text(row[index] if index < width else "")
                if value and value.casefold() not in {
                    "name and address of firms",
                    "site",
                    "dist",
                }:
                    record[key].append(value)

        def finalize(record: Optional[Dict[str, Any]]) -> None:
            if record is None:
                return

            def unique_join(values: Sequence[str]) -> str:
                output: List[str] = []
                for value in values:
                    if value and value not in output:
                        output.append(value)
                return " ".join(output)

            name_and_address = unique_join(record.pop("_name_parts"))
            site = unique_join(record.pop("_site_parts"))
            extracted_district = unique_join(record.pop("_district_parts"))
            id_candidates = record.pop("_id_candidates")
            publisher_id = id_candidates[0] if id_candidates else ""
            district = record["district"] or extracted_district
            station_name = name_and_address
            if "," in station_name:
                first = station_name.split(",", 1)[0].strip()
                if len(first) >= 5:
                    station_name = first
            if not station_name:
                station_name = site or "RPGCL CNG station"
            address_parts = []
            for value in (site, extracted_district, district, "Bangladesh"):
                if value and value.casefold() not in {
                    item.casefold() for item in address_parts
                }:
                    address_parts.append(value)
            record.update(
                {
                    "id": "{}-{:03d}-{}".format(
                        normalize_text(district).lower().replace(" ", "-"),
                        int(record["district_serial"]),
                        publisher_id or "no-id",
                    ),
                    "publisher_id": publisher_id,
                    "name": station_name,
                    "address": ", ".join(address_parts),
                    "source_pdf_page_start": record.pop("_page_start"),
                    "source_pdf_page_end": record.pop("_page_end"),
                    "source_vintage": "2019-06-30",
                    "temporal_role": "historical_baseline",
                    "status": "unknown_current",
                    "personal_fields_discarded": [
                        "proprietor_name",
                        "personal_contact",
                    ],
                }
            )
            records.append(record)

        for page in pages:
            page_number = int(page.get("page_number") or 0)
            page_sections = [
                section
                for section in sections
                if int(section["page_number"]) == page_number
            ]
            page_sections.sort(key=lambda row: float(row["top"]))
            raw_tables = list(page.get("tables") or [])
            positioned_tables: List[Dict[str, Any]] = []
            for fallback_index, table in enumerate(raw_tables):
                if isinstance(table, Mapping):
                    rows = table.get("rows") or []
                    top = float(table.get("top") or 0.0)
                else:
                    rows = table
                    top = float(fallback_index)
                positioned_tables.append({"top": top, "rows": rows})
            positioned_tables.sort(key=lambda row: float(row["top"]))

            for table in positioned_tables:
                table_top = float(table["top"])
                preceding_sections = [
                    section
                    for section in page_sections
                    if float(section["top"]) < table_top
                ]
                assigned_section = (
                    preceding_sections[-1] if preceding_sections else current_section
                )
                if assigned_section is None and page_sections:
                    assigned_section = page_sections[0]
                if assigned_section is None:
                    continue
                if assigned_section is not current_section:
                    finalize(current)
                    current = None
                    current_section = assigned_section
                    next_serial = 1
                    section_record_count = 0

                for raw_row in table["rows"]:
                    row = list(raw_row or [])
                    serial_text = normalize_text(row[1] if len(row) > 1 else "")
                    if not re.fullmatch(r"0*\d{1,3}", serial_text):
                        serial_text = normalize_text(row[0] if row else "")
                    serial = (
                        int(serial_text)
                        if re.fullmatch(r"0*\d{1,3}", serial_text)
                        else None
                    )
                    first_visible_serial = (
                        section_record_count == 0 and serial in {1, 2}
                    )
                    if serial == next_serial or first_visible_serial:
                        finalize(current)
                        current = {
                            "district": current_section["district"],
                            "district_serial": serial,
                            "section_expected_count": current_section[
                                "expected_count"
                            ],
                            "_page_start": page_number,
                            "_page_end": page_number,
                            "_id_candidates": [],
                            "_name_parts": [],
                            "_site_parts": [],
                            "_district_parts": [],
                        }
                        next_serial = int(serial) + 1
                        section_record_count += 1
                    if current is not None:
                        current["_page_end"] = page_number
                        append_cells(current, row)
        finalize(current)

        district_counts: Dict[str, int] = {}
        for row in records:
            district_counts[row["district"]] = (
                district_counts.get(row["district"], 0) + 1
            )
        section_audit = [
            {
                "district": section["district"],
                "expected_count": section["expected_count"],
                "parsed_count": district_counts.get(section["district"], 0),
                "difference": (
                    district_counts.get(section["district"], 0)
                    - int(section["expected_count"])
                ),
                "heading_page": section["page_number"],
            }
            for section in sections
        ]
        return records, section_audit

    @staticmethod
    def parse_crack_platoon_ev(
        html: str,
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], Dict[str, int]]:
        """Parse public station details and address-only map cards.

        Region tab panels contain nested station panels, so only leaf
        ``tabpanel`` elements are treated as physical station details.
        Explicit private-for-Mercedes sites are returned separately.
        """
        soup = BeautifulSoup(html, "lxml")
        detail_rows: List[Dict[str, Any]] = []
        excluded_private: List[Dict[str, Any]] = []
        for panel in soup.select("[role='tabpanel']"):
            if panel.select_one("[role='tab']"):
                continue
            labelled_by = normalize_text(panel.get("aria-labelledby"))
            title_tag = soup.find(id=labelled_by) if labelled_by else None
            name = normalize_text(
                title_tag.get_text(" ", strip=True) if title_tag else ""
            )
            text = normalize_text(panel.get_text(" ", strip=True))
            coordinate = re.search(
                r"Longitude\s*&\s*Latitude\s*:\s*"
                r"(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)",
                text,
                flags=re.IGNORECASE,
            )
            if not name or coordinate is None:
                continue

            def field(label: str) -> str:
                match = re.search(
                    re.escape(label)
                    + r"\s*:\s*(.*?)"
                    + r"(?=(?:Charger Type|Charger Capacity|Charging Gun|"
                    + r"Number of Charging Gun|Charging Station Type|Location|"
                    + r"District|Division|Longitude\s*&\s*Latitude|Details)\s*:|$)",
                    text,
                    flags=re.IGNORECASE,
                )
                return normalize_text(match.group(1) if match else "")

            row = {
                "id": labelled_by or name,
                "name": name,
                "address": ", ".join(
                    value
                    for value in (field("Location"), "Bangladesh")
                    if value
                ),
                "municipality": field("District"),
                "region": field("Division"),
                "latitude": coordinate.group(1),
                "longitude": coordinate.group(2),
                "charger_type": field("Charger Type"),
                "charger_capacity": field("Charger Capacity"),
                "connector_type": field("Charging Gun"),
                "charging_gun_count": field("Number of Charging Gun"),
                "access_type": field("Charging Station Type"),
            }
            if "private" in row["access_type"].casefold():
                row["exclusion_reason"] = "explicit_private_access"
                excluded_private.append(row)
            else:
                detail_rows.append(row)

        detail_names = {
            normalize_text(row["name"]).casefold()
            for row in detail_rows + excluded_private
        }
        address_only_rows: List[Dict[str, Any]] = []
        map_cards = soup.select(".station.elementor-widget-icon-box")
        for card in map_cards:
            title = card.select_one(".elementor-icon-box-title")
            description = card.select_one(".elementor-icon-box-description")
            name = normalize_text(
                title.get_text(" ", strip=True) if title else ""
            )
            address = normalize_text(
                description.get_text(" ", strip=True) if description else ""
            )
            if (
                not name
                or not address
                or name.casefold() in detail_names
            ):
                continue
            address_only_rows.append(
                {
                    "id": normalize_text(card.get("data-id")) or name,
                    "name": name,
                    "address": "{}, Bangladesh".format(address),
                    "access_type": "public_or_unspecified",
                    "coordinate_recovery_required": True,
                }
            )
        active_rows = detail_rows + address_only_rows
        counts = {
            "map_card_count": len(map_cards),
            "coordinate_detail_count": len(detail_rows) + len(excluded_private),
            "public_coordinate_count": len(detail_rows),
            "address_only_count": len(address_only_rows),
            "private_excluded_count": len(excluded_private),
        }
        return active_rows, excluded_private, counts

    @staticmethod
    def parse_e_amrit_charging_stations(payload_text: str) -> List[Dict[str, Any]]:
        payload = json.loads(payload_text.strip())
        if not isinstance(payload, list):
            raise ValueError(
                "SCHEMA_CHANGED: e-AMRIT charging endpoint is not a list"
            )
        rows: List[Dict[str, Any]] = []
        for item in payload:
            if not isinstance(item, Mapping):
                continue
            station_id = normalize_text(item.get("stationid"))
            if not station_id:
                continue
            rows.append(
                {
                    "id": station_id,
                    "name": item.get("name", ""),
                    "address": ", ".join(
                        normalize_text(value)
                        for value in (
                            item.get("address"),
                            item.get("city"),
                            item.get("state"),
                            item.get("pincode"),
                            "India",
                        )
                        if normalize_text(value)
                    ),
                    "municipality": item.get("city", ""),
                    "region": item.get("state", ""),
                    "latitude": item.get("lattitude", ""),
                    "longitude": item.get("longitude", ""),
                    "publisher_availability_code": item.get("availability", ""),
                    "publisher_issue_code": item.get("issue", ""),
                    "publisher_validation_code": item.get("isValidated", ""),
                    "pricing": item.get("pricing", ""),
                    "personal_fields_discarded": ["contact", "phones"],
                }
            )
        return rows

    @staticmethod
    def parse_ceypetco_district(html: str, page_url: str) -> List[Dict[str, Any]]:
        soup = BeautifulSoup(html, "lxml")
        heading = soup.select_one("h1, h2")
        district = normalize_text(heading.get_text(" ", strip=True) if heading else "")
        rows: List[Dict[str, Any]] = []
        for table_row in soup.select("table tr"):
            cells = [
                normalize_text(cell.get_text(" ", strip=True))
                for cell in table_row.select("th, td")
            ]
            if len(cells) < 3 or not re.fullmatch(r"\d+", cells[0]):
                continue
            rows.append(
                {
                    "id": cells[0],
                    "name": cells[2] or "CEYPETCO {}".format(cells[1]),
                    "address": ", ".join(
                        value for value in (cells[1], district, "Sri Lanka") if value
                    ),
                    "municipality": cells[1],
                    "region": district,
                    "dealer_number": cells[0],
                    "dealer_name": cells[2],
                    "district_page": page_url,
                }
            )
        return rows

    @staticmethod
    def parse_stcb_fuel_locations(html: str) -> List[Dict[str, Any]]:
        text = BeautifulSoup(html, "lxml").get_text(" ", strip=True)
        start = re.search(r"(?i)Petroleum\s+Division\s*:", text)
        scope = text[start.end() : start.end() + 2500] if start else text
        names = re.findall(
            r"\d+\.\s*([^()]+?)\s*\(", scope, flags=re.IGNORECASE
        )
        unique: Dict[str, Dict[str, Any]] = {}
        for index, raw_name in enumerate(names, start=1):
            name = normalize_text(raw_name)
            if name:
                unique[name.casefold()] = {
                    "id": index,
                    "name": "STCBL Fuel Station {}".format(name),
                    "address": "{}, Bhutan".format(name),
                    "municipality": name,
                    "operator": "State Trading Corporation of Bhutan",
                }
        return list(unique.values())

    @staticmethod
    def parse_brightspace_detail(
        html: str, detail_id: str, listing_row: Mapping[str, Any]
    ) -> Dict[str, Any]:
        """Parse a public Pertamina Brightspace SPBU detail page."""
        soup = BeautifulSoup(html, "lxml")
        map_tag = soup.select_one("[data-map-type='spbu'][data-lat][data-lng]")
        if map_tag is None:
            raise ValueError(
                "SCHEMA_CHANGED: Brightspace detail page has no station map"
            )
        title = normalize_text(map_tag.get("data-title"))
        address_tag = soup.select_one(".container-map .address")
        address = normalize_text(
            address_tag.get_text(" ", strip=True) if address_tag else ""
        )
        station_number = normalize_text(
            listing_row.get("agentNo")
            or listing_row.get("agentNoPlain")
            or title.removeprefix("SPBU").strip()
        )
        return {
            "id": detail_id,
            "name": title or "SPBU {}".format(station_number),
            "address": address,
            "municipality": listing_row.get("regencyName", ""),
            "latitude": map_tag.get("data-lat", ""),
            "longitude": map_tag.get("data-lng", ""),
            "spbu_number": station_number,
            "commercial_space_status": listing_row.get("rentStatName", ""),
            "commercial_space_status_not_station_status": True,
            "detail_url": "https://brightspace.pertamina.com/detail/spbu?id={}".format(
                detail_id
            ),
            "_listing": dict(listing_row),
        }

    @staticmethod
    def bhpetrol_page_rows(html: str) -> List[Dict[str, Any]]:
        """Parse one server-rendered BHPetrol station-directory page."""
        soup = BeautifulSoup(html, "lxml")
        rows: List[Dict[str, Any]] = []
        for item in soup.select("li.wp-block-post.station"):
            title = item.select_one(".wp-block-post-title")
            if not title:
                continue
            classes = [normalize_text(value) for value in item.get("class", [])]
            post_id = next(
                (
                    value.removeprefix("post-")
                    for value in classes
                    if re.fullmatch(r"post-\d+", value)
                ),
                "",
            )
            parts = [
                normalize_text(value)
                for value in item.get_text("\n", strip=True).splitlines()
                if normalize_text(value)
            ]
            name = normalize_text(title.get_text(" ", strip=True))
            address = next((value for value in parts if value != name), "")
            locations = [
                value.removeprefix("station_location-").replace("-", " ")
                for value in classes
                if value.startswith("station_location-")
            ]
            facilities = [
                value.removeprefix("station_facility-").replace("-", " ")
                for value in classes
                if value.startswith("station_facility-")
            ]
            rows.append(
                {
                    "id": post_id,
                    "name": name,
                    "address": address,
                    "locations": locations,
                    "facilities": facilities,
                }
            )
        return rows

    @staticmethod
    def bhpetrol_page_numbers(html: str) -> List[int]:
        soup = BeautifulSoup(html, "lxml")
        pages = {1}
        for tag in soup.select("a[href]"):
            match = re.search(r"(?:[?&]query-20-page=)(\d+)", tag.get("href", ""))
            if match:
                pages.add(int(match.group(1)))
        return sorted(pages)

    @staticmethod
    def parse_evone_public_list(html: str) -> List[Dict[str, str]]:
        """Parse EV ONE's dated public network article at physical-site level."""
        soup = BeautifulSoup(html, "lxml")
        article = soup.select_one("article")
        if article is None:
            raise ValueError("SCHEMA_CHANGED: EV ONE article element is absent")
        rows: List[Dict[str, str]] = []
        region = ""
        locality = ""
        for element in article.find_all(["h2", "h3", "li"]):
            text = normalize_text(element.get_text(" ", strip=True))
            if element.name == "h2":
                region = text
                continue
            if element.name == "h3":
                locality = re.sub(r"^\s*\d+\s*[.．]?\s*", "", text).rstrip(":")
                continue
            if not text.upper().startswith("EV ONE"):
                continue
            match = re.match(
                r"^(EV\s*ONE\s*[-–—]\s*.+?)\s*:\s*(.+?)\s*(\([^()]*(?:KW|kW)[^()]*\))?\s*$",
                text,
                flags=re.I,
            )
            if not match:
                continue
            rows.append(
                {
                    "name": match.group(1),
                    "address": match.group(2),
                    "region": region,
                    "municipality": locality,
                    "charger_details": normalize_text(match.group(3) or ""),
                }
            )
        return rows

    @staticmethod
    def parse_single_station_article(
        html: str,
        expected_tokens: Sequence[str],
        station_row: Mapping[str, Any],
    ) -> Dict[str, Any]:
        """Validate a first-party opening article and emit one configured site.

        The configured row is used only for facts stated in the article.  The
        page text must contain every expected token so a redirect, error page,
        or replaced article cannot silently materialize a station.
        """
        text = normalize_text(
            BeautifulSoup(html, "lxml").get_text(" ", strip=True)
        ).casefold()
        missing = [
            normalize_text(token)
            for token in expected_tokens
            if normalize_text(token).casefold() not in text
        ]
        if missing:
            raise ValueError(
                "SCHEMA_CHANGED: station article is missing expected tokens {}".format(
                    missing
                )
            )
        row = dict(station_row)
        if not normalize_text(row.get("id")):
            raise ValueError("CONFIG_MISSING: single-station article row has no id")
        if not normalize_text(row.get("name")):
            raise ValueError("CONFIG_MISSING: single-station article row has no name")
        if not normalize_text(row.get("address")):
            raise ValueError(
                "CONFIG_MISSING: single-station article row has no address"
            )
        return row

    @staticmethod
    def bsm_detail_links(html: str, entry_url: str) -> List[str]:
        soup = BeautifulSoup(html, "lxml")
        links = {
            urljoin(entry_url, tag.get("href", ""))
            for tag in soup.select("a[href]")
            if "/business/shell-station/" in tag.get("href", "")
        }
        entry = entry_url.rstrip("/") + "/"
        return sorted(link for link in links if link.rstrip("/") + "/" != entry)

    @staticmethod
    def parse_bsm_detail(html: str, page_url: str) -> Dict[str, Any]:
        soup = BeautifulSoup(html, "lxml")
        headings = [
            normalize_text(tag.get_text(" ", strip=True))
            for tag in soup.find_all(["h1", "h2", "h3", "h4", "h5", "h6"])
        ]
        page_name = next(
            (
                value
                for value in headings
                if value
                and value.lower()
                not in {
                    "shell station",
                    "station",
                    "products",
                    "site facilities and services",
                    "about us",
                    "our business",
                    "ask bsm",
                }
            ),
            "",
        )
        operator_name = ""
        for tag in soup.find_all(["h2", "h3", "h4"]):
            value = normalize_text(tag.get_text(" ", strip=True))
            if "petrol" in value.lower() or "service station" in value.lower():
                operator_name = value
                break
        fields: Dict[str, str] = {}
        for table in soup.find_all("table"):
            for row in table.find_all("tr"):
                cells = [
                    normalize_text(cell.get_text(" ", strip=True))
                    for cell in row.find_all(["th", "td"])
                ]
                for cell in cells:
                    match = re.match(
                        r"(?i)^(District|Location|Business Hours|BSM Hotline)\s+(.+)$",
                        cell,
                    )
                    if match:
                        fields[match.group(1).lower()] = match.group(2)
        escaped_decoded = html_module.unescape(html)
        map_match = re.search(
            r"maps\.google\.com/maps\?q=([^&\"']+)",
            escaped_decoded,
            flags=re.I,
        )
        map_query = normalize_text(
            unquote(map_match.group(1)) if map_match else ""
        )
        dms_match = re.search(
            r"(\d{1,2})°\s*(\d{1,2})['′]\s*([\d.]+)[\"″]?\s*([NS])"
            r"\s+(\d{1,3})°\s*(\d{1,2})['′]\s*([\d.]+)[\"″]?\s*([EW])",
            map_query,
            flags=re.I,
        )
        decimal_match = re.search(
            r"(-?\d{1,2}(?:\.\d+)?)\s*°?\s*([NS])?\s*,\s*"
            r"(-?\d{1,3}(?:\.\d+)?)\s*°?\s*([EW])?",
            map_query,
            flags=re.I,
        )
        lat: Any = ""
        lon: Any = ""
        if dms_match:
            lat = (
                float(dms_match.group(1))
                + float(dms_match.group(2)) / 60
                + float(dms_match.group(3)) / 3600
            )
            lon = (
                float(dms_match.group(5))
                + float(dms_match.group(6)) / 60
                + float(dms_match.group(7)) / 3600
            )
            if dms_match.group(4).upper() == "S":
                lat = -lat
            if dms_match.group(8).upper() == "W":
                lon = -lon
        elif decimal_match:
            lat = float(decimal_match.group(1))
            lon = float(decimal_match.group(3))
            if (decimal_match.group(2) or "").upper() == "S":
                lat = -abs(lat)
            if (decimal_match.group(4) or "").upper() == "W":
                lon = -abs(lon)
        return {
            "name": page_name or operator_name,
            "operator_name": operator_name,
            "address": fields.get("location", ""),
            "region": fields.get("district", ""),
            "latitude": lat,
            "longitude": lon,
            "business_hours": fields.get("business hours", ""),
            "phone": fields.get("bsm hotline", ""),
            "map_query": map_query,
            "detail_url": page_url,
        }

    @staticmethod
    def parse_denko(html: str) -> List[Dict[str, str]]:
        soup = BeautifulSoup(html, "lxml")
        rows: List[Dict[str, str]] = []
        for table in soup.find_all("table"):
            for tr in table.find_all("tr"):
                cells = [
                    normalize_text(cell.get_text(" ", strip=True))
                    for cell in tr.find_all(["th", "td"])
                ]
                if len(cells) >= 5 and cells[0].isdigit():
                    rows.append(
                        {
                            "id": cells[0],
                            "name": cells[1],
                            "address": cells[2],
                            "municipality": cells[3],
                            "region": cells[4],
                            "phone": cells[5] if len(cells) > 5 else "",
                        }
                    )
        return rows

    @staticmethod
    def parse_max_energy(html: str) -> List[Dict[str, str]]:
        soup = BeautifulSoup(html, "lxml")
        rows: List[Dict[str, str]] = []
        for column in soup.select(".vc_col-sm-3"):
            text = normalize_text(column.get_text(" | ", strip=True))
            name_tag = column.find(
                string=lambda value: bool(
                    value and re.search(r"Max\s+Energy\s*\(", value, flags=re.I)
                )
            )
            if not name_tag:
                continue
            name = normalize_text(str(name_tag))
            parts = [
                normalize_text(part)
                for part in column.get_text("\n", strip=True).splitlines()
                if normalize_text(part)
            ]
            address_parts = [
                part
                for part in parts
                if part != name
                and not re.fullmatch(r"(?:\+?95[- ]?)?0?9[- 0-9]{7,}", part)
                and part.lower() != "image"
            ]
            heading = column.find_previous("h2")
            rows.append(
                {
                    "name": name,
                    "address": ", ".join(address_parts),
                    "region": normalize_text(
                        heading.get_text(" ", strip=True) if heading else ""
                    ),
                    "page_text": text,
                }
            )
        return rows

    @staticmethod
    def parse_gas_south_vehicle_cng(html: str) -> List[Dict[str, str]]:
        soup = BeautifulSoup(html, "lxml")
        rows: List[Dict[str, str]] = []
        for tr in soup.find_all("tr"):
            cells = [
                normalize_text(cell.get_text(" ", strip=True))
                for cell in tr.find_all(["th", "td"])
            ]
            if len(cells) >= 2 and cells[0].lower().startswith("cng refueling"):
                rows.append(
                    {
                        "name": cells[0],
                        "address": cells[1],
                        "productivity": cells[2] if len(cells) > 2 else "",
                        "status_note": cells[3] if len(cells) > 3 else "",
                    }
                )
        return rows

    @staticmethod
    def parse_tls_anp_licensed_snapshot(html: str) -> List[Dict[str, str]]:
        soup = BeautifulSoup(html, "lxml")
        rows: List[Dict[str, str]] = []
        for table in soup.find_all("table"):
            headers = [
                normalize_text(cell.get_text(" ", strip=True)).lower()
                for cell in (table.find("tr") or []).find_all(["th", "td"])
            ] if table.find("tr") else []
            if "name of company" not in headers or "licensing number" not in headers:
                continue
            for tr in table.find_all("tr")[1:]:
                cells = [
                    normalize_text(cell.get_text(" ", strip=True))
                    for cell in tr.find_all(["th", "td"])
                ]
                if len(cells) < 7 or not cells[0].isdigit():
                    continue
                if "home base" in cells[5].lower():
                    continue
                rows.append(
                    {
                        "id": cells[6],
                        "name": cells[1],
                        "owner": cells[2],
                        "address": cells[3],
                        "license_year": cells[4],
                        "category": cells[5],
                        "license_number": cells[6],
                        "historical_snapshot": True,
                    }
                )
        return rows

    @staticmethod
    def parse_shell_singapore_model(payload_text: str) -> List[Dict[str, str]]:
        payload = json.loads(payload_text)
        table_html: List[str] = []

        def visit(value: Any) -> None:
            if isinstance(value, Mapping):
                text = value.get("text")
                if (
                    isinstance(text, str)
                    and "Station Name" in text
                    and "Available Services" in text
                    and "<table" in text
                ):
                    table_html.append(text)
                for child in value.values():
                    visit(child)
            elif isinstance(value, list):
                for child in value:
                    visit(child)

        visit(payload)
        if not table_html:
            raise ValueError(
                "SCHEMA_CHANGED: Shell Singapore model has no station table"
            )
        rows: List[Dict[str, str]] = []
        for table in table_html:
            soup = BeautifulSoup(table, "lxml")
            for tr in soup.find_all("tr"):
                cells = [
                    normalize_text(cell.get_text(" ", strip=True))
                    for cell in tr.find_all(["th", "td"])
                ]
                if len(cells) < 4 or cells[0].lower() == "station name":
                    continue
                postcode_match = re.search(r"\bS?(\d{6})\b", cells[1])
                rows.append(
                    {
                        "name": cells[0],
                        "address": "{}, Singapore".format(cells[1]),
                        "phone": cells[2],
                        "services": cells[3],
                        "postcode": postcode_match.group(1) if postcode_match else "",
                    }
                )
        unique = {
            (
                normalize_text(row["name"]).casefold(),
                normalize_text(row["address"]).casefold(),
            ): row
            for row in rows
        }
        return list(unique.values())

    @staticmethod
    def anp_grant_links(html: str, page_url: str) -> List[str]:
        soup = BeautifulSoup(html, "lxml")
        return sorted(
            {
                urljoin(page_url, tag.get("href", ""))
                for tag in soup.select("a[href]")
                if "granting-of-license" in tag.get("href", "").lower()
                and "fuel-filling-station" in tag.get("href", "").lower()
            }
        )

    @staticmethod
    def parse_anp_grant_detail(html: str, page_url: str) -> List[Dict[str, str]]:
        soup = BeautifulSoup(html, "lxml")
        lines = [
            normalize_text(line)
            for line in soup.get_text("\n", strip=True).splitlines()
            if normalize_text(line)
        ]
        rows: List[Dict[str, str]] = []
        current: Dict[str, str] = {}
        patterns = {
            "name": re.compile(r"(?i)^(?:\d+\.)?\s*Name of Licensee\s*:\s*(.+)$"),
            "activity": re.compile(r"(?i)^Downstream Activity\s*:\s*(.+)$"),
            "address": re.compile(r"(?i)^Location of Activity\s*:\s*(.+)$"),
            "duration": re.compile(r"(?i)^Duration of License\s*:\s*(.+)$"),
            "id": re.compile(r"(?i)^Licensing Number\s*:\s*(.+)$"),
        }
        label_fields = {
            "name of licensee": "name",
            "downstream activity": "activity",
            "location of activity": "address",
            "duration of license": "duration",
            "licensing number": "id",
        }
        index = 0
        while index < len(lines):
            line = lines[index]
            lowered = line.lower().strip()
            if lowered in label_fields:
                value_index = index + 1
                while value_index < len(lines) and lines[value_index].strip() in {
                    "",
                    ":",
                }:
                    value_index += 1
                if value_index < len(lines):
                    field = label_fields[lowered]
                    if field == "name" and current.get("name") and current.get("address"):
                        current["detail_url"] = page_url
                        current["event_type"] = "GRANT"
                        rows.append(current)
                        current = {}
                    current[field] = lines[value_index]
                    index = value_index + 1
                    continue
            name_match = patterns["name"].match(line)
            if name_match:
                if current.get("name") and current.get("address"):
                    current["detail_url"] = page_url
                    current["event_type"] = "GRANT"
                    rows.append(current)
                current = {"name": name_match.group(1)}
                index += 1
                continue
            for field, pattern in patterns.items():
                if field == "name":
                    continue
                match = pattern.match(line)
                if match and current:
                    current[field] = match.group(1)
                    break
            index += 1
        if current.get("name") and current.get("address"):
            current["detail_url"] = page_url
            current["event_type"] = "GRANT"
            rows.append(current)
        return [
            row
            for row in rows
            if "fuel filling station" in row.get("activity", "").lower()
        ]

    @staticmethod
    def parse_npmc(html: str) -> Dict[str, List[Dict[str, str]]]:
        soup = BeautifulSoup(html, "lxml")
        ptr_rows = []
        for item in soup.select(".direc-list"):
            name_tag = item.select_one(".store-name")
            address_tag = item.select_one(".direct_address")
            if not name_tag:
                continue
            ptr_rows.append(
                {
                    "name": normalize_text(name_tag.get_text(" ", strip=True)),
                    "address": normalize_text(address_tag.get_text(" ", strip=True) if address_tag else ""),
                }
            )

        cng_rows = []
        cng_heading = next(
            (
                tag
                for tag in soup.find_all(["h1", "h2", "h3", "h4"])
                if normalize_text(tag.get_text(" ", strip=True)).upper() == "CNG"
            ),
            None,
        )
        if cng_heading:
            container = cng_heading
            for _ in range(4):
                if container.parent is not None:
                    container = container.parent
            text = normalize_text(container.get_text(" ", strip=True))
            marker = re.search(r"(?i)CNG Service stations listing below;\s*(.+)$", text)
            if marker:
                section_text = marker.group(1)
                region_matches = list(re.finditer(r"\b(North|East|Central|South):", section_text, flags=re.I))
                for index, region_match in enumerate(region_matches):
                    start = region_match.end()
                    end = region_matches[index + 1].start() if index + 1 < len(region_matches) else len(section_text)
                    segment = section_text[start:end].strip()
                    candidates = re.split(r"(?=\bNP(?:MC)?\b)", segment)
                    for candidate in candidates:
                        candidate = normalize_text(candidate)
                        if candidate.upper().startswith(("NP ", "NPMC ")):
                            cng_rows.append(
                                {
                                    "name": candidate.split(",", 1)[0],
                                    "address": candidate,
                                    "region": region_match.group(1).title(),
                                }
                            )
        return {"PTR": ptr_rows, "CNG": cng_rows}


class H2StationsAdapter:
    REQUIRED_ENV = (
        "H2_API_BASE_URL",
        "H2_API_KEY",
        "H2_STATIONS_ENDPOINT",
        "H2_COUNTRY_PARAM",
        "H2_PAGE_PARAM",
        "H2_PAGE_SIZE_PARAM",
        "H2_PAGE_SIZE",
    )

    @classmethod
    def missing_config(cls, environ: Optional[Mapping[str, str]] = None) -> List[str]:
        environment = dict(os.environ if environ is None else environ)
        return [name for name in cls.REQUIRED_ENV if not normalize_text(environment.get(name, ""))]


class FSQOpenSourceAdapter:
    REQUIRED_FIELDS = {
        "fsq_place_id",
        "name",
        "latitude",
        "longitude",
        "address",
        "locality",
        "region",
        "country",
        "postcode",
        "fsq_category_ids",
        "fsq_category_labels",
        "date_created",
        "date_refreshed",
        "date_closed",
        "unresolved_flags",
    }

    @classmethod
    def validate_schema(cls, fields: Iterable[str]) -> None:
        missing = cls.REQUIRED_FIELDS - set(fields)
        if missing:
            raise ValueError("SCHEMA_CHANGED: missing FSQ fields {}".format(sorted(missing)))

    @staticmethod
    def credential_configured(environ: Optional[Mapping[str, str]] = None) -> bool:
        environment = dict(os.environ if environ is None else environ)
        return bool(
            normalize_text(environment.get("FSQ_OS_CONNECTION_JSON", ""))
            or normalize_text(environment.get("FSQ_OS_DUCKDB_SQL", ""))
        )


class OvertureAdapter:
    STAC_ROOT = "https://stac.overturemaps.org/catalog.json"
    ALLOWLIST = {
        "PTR": {"gas_station", "fuel_station", "petrol_station"},
        "EV": {"electric_vehicle_charging_station", "ev_charging_station", "charging_station"},
    }

    @staticmethod
    def _resolve(base: str, href: str) -> str:
        return urljoin(base, href)

    @staticmethod
    def _bbox_intersects(left: Sequence[float], right: Sequence[float]) -> bool:
        return not (left[2] < right[0] or left[0] > right[2] or left[3] < right[1] or left[1] > right[3])

    @classmethod
    def discover_release_assets(
        cls,
        client: AcquisitionHttpClient,
        bboxes: Sequence[Sequence[float]],
        raw_dir: Path,
    ) -> Tuple[str, List[str], List[Dict[str, Any]]]:
        root = client.get_json(cls.STAC_ROOT)
        atomic_write_json(raw_dir / "stac_root.json", root)
        latest_link = next(
            link
            for link in root.get("links", [])
            if link.get("rel") == "child" and "Latest" in normalize_text(link.get("title", ""))
        )
        release_url = cls._resolve(cls.STAC_ROOT, latest_link["href"])
        release_id = release_url.rstrip("/").split("/")[-2]
        places_url = cls._resolve(release_url, "./places/catalog.json")
        places = client.get_json(places_url)
        atomic_write_json(raw_dir / "stac_places.json", places)
        collection_link = next(link for link in places.get("links", []) if link.get("rel") == "child" and link.get("title") == "place")
        collection_url = cls._resolve(places_url, collection_link["href"])
        collection = client.get_json(collection_url)
        atomic_write_json(raw_dir / "stac_place_collection.json", collection)
        assets: List[str] = []
        item_metadata: List[Dict[str, Any]] = []
        for link in collection.get("links", []):
            if link.get("rel") != "item":
                continue
            item_url = cls._resolve(collection_url, link["href"])
            item = client.get_json(item_url)
            if not any(
                cls._bbox_intersects(item.get("bbox", []), bbox)
                for bbox in bboxes
            ):
                continue
            aws = (item.get("assets") or {}).get("aws") or {}
            href = aws.get("href")
            if href:
                assets.append(href)
                item_metadata.append({"id": item.get("id"), "bbox": item.get("bbox"), "href": href})
        atomic_write_json(raw_dir / "stac_selected_items.json", item_metadata)
        return release_id, assets, item_metadata

    @classmethod
    def extract_candidates(
        cls,
        asset_urls: Sequence[str],
        bboxes: Sequence[Sequence[float]],
        output_csv: Path,
        schema_path: Path,
        query_path: Path,
        *,
        memory_limit: str = "2GB",
        threads: int = 2,
        temp_directory: Optional[Path] = None,
    ) -> int:
        if not asset_urls:
            raise ValueError("ZERO_RESULTS: no Overture STAC assets intersect regional bbox")
        normalized_memory_limit = normalize_text(memory_limit).upper()
        if not re.fullmatch(r"[1-9][0-9]*(?:\.[0-9]+)?[KMGT]B", normalized_memory_limit):
            raise ValueError(
                "SCHEMA_CHANGED: invalid Overture DuckDB memory_limit {!r}".format(
                    memory_limit
                )
            )
        worker_threads = int(threads)
        if not 1 <= worker_threads <= 64:
            raise ValueError(
                "SCHEMA_CHANGED: Overture DuckDB threads must be between 1 and 64"
            )
        con = duckdb.connect()
        con.execute(
            "SET memory_limit='{}'".format(
                normalized_memory_limit.replace("'", "''")
            )
        )
        con.execute("SET threads={}".format(worker_threads))
        con.execute("SET preserve_insertion_order=false")
        if temp_directory is not None:
            temp_directory.mkdir(parents=True, exist_ok=True)
            con.execute(
                "SET temp_directory='{}'".format(
                    str(temp_directory.resolve())
                    .replace("\\", "/")
                    .replace("'", "''")
                )
            )
        con.execute("LOAD httpfs")
        con.execute("SET http_retries=10")
        con.execute("SET http_retry_wait_ms=1000")
        con.execute("SET http_retry_backoff=2.0")
        con.execute("SET http_timeout=120000")
        urls_literal = "[" + ",".join("'{}'".format(url.replace("'", "''")) for url in asset_urls) + "]"
        describe = con.execute(
            "DESCRIBE SELECT * FROM read_parquet({}, union_by_name=true) LIMIT 0".format(urls_literal)
        ).fetchall()
        atomic_write_json(
            schema_path,
            [{"column": row[0], "type": row[1], "nullable": row[2]} for row in describe],
        )
        bbox_predicates = []
        for bbox in bboxes:
            xmin, ymin, xmax, ymax = [float(value) for value in bbox]
            bbox_predicates.append(
                "(bbox.xmin BETWEEN {xmin} AND {xmax} "
                "AND bbox.ymin BETWEEN {ymin} AND {ymax})".format(
                    xmin=xmin, xmax=xmax, ymin=ymin, ymax=ymax
                )
        )
        bbox_sql = " OR\n    ".join(bbox_predicates)
        allowlist_values = sorted(
            {
                category.lower()
                for categories in cls.ALLOWLIST.values()
                for category in categories
            }
        )
        allowlist_sql = ", ".join(
            "'{}'".format(value.replace("'", "''"))
            for value in allowlist_values
        )
        query = """
SELECT
  id,
  names.primary AS name,
  categories.primary AS category_primary,
  taxonomy.primary AS taxonomy_primary,
  basic_category,
  confidence,
  operating_status,
  bbox.xmin AS longitude,
  bbox.ymin AS latitude,
  CASE WHEN len(addresses) > 0 THEN addresses[1].freeform ELSE NULL END AS address,
  CASE WHEN len(addresses) > 0 THEN addresses[1].locality ELSE NULL END AS locality,
  CASE WHEN len(addresses) > 0 THEN addresses[1].region ELSE NULL END AS region,
  CASE WHEN len(addresses) > 0 THEN addresses[1].postcode ELSE NULL END AS postcode,
  CASE WHEN len(addresses) > 0 THEN addresses[1].country ELSE NULL END AS country,
  to_json(sources) AS sources_json
FROM read_parquet({urls}, union_by_name=true)
WHERE (
    {bbox_sql}
  )
  AND (
    lower(coalesce(categories.primary, '')) IN ({allowlist})
    OR lower(coalesce(taxonomy.primary, '')) IN ({allowlist})
    OR lower(coalesce(basic_category, '')) IN ({allowlist})
  )
""".format(
            urls=urls_literal,
            bbox_sql=bbox_sql,
            allowlist=allowlist_sql,
        )
        atomic_write_text(query_path, query.strip() + "\n")
        output_csv.parent.mkdir(parents=True, exist_ok=True)
        con.execute(
            "COPY ({}) TO '{}' (HEADER, DELIMITER ',', QUOTE '\"', ESCAPE '\"')".format(
                query,
                str(output_csv.resolve()).replace("\\", "/").replace("'", "''"),
            )
        )
        con.close()
        with output_csv.open("r", encoding="utf-8", newline="") as handle:
            return max(0, sum(1 for _ in handle) - 1)


class ANPAdapter:
    @staticmethod
    def total_pages(payload: Mapping[str, Any]) -> int:
        page_filter = payload.get("searchPageFilter") or {}
        return int(page_filter.get("totalPagina", 0))

    @staticmethod
    def total_records(payload: Mapping[str, Any]) -> int:
        page_filter = payload.get("searchPageFilter") or {}
        return int(page_filter.get("totalRegistro", 0))

    @staticmethod
    def is_cng(row: Mapping[str, Any]) -> bool:
        for product in row.get("produtos", []) or []:
            if "GÁS NATURAL VEICULAR" in normalize_text(product.get("produto", "")).upper():
                return True
        return False

    @classmethod
    def fetch_all(
        cls,
        client: AcquisitionHttpClient,
        base_url: str,
        raw_dir: Path,
        progress_callback=None,
    ) -> Tuple[int, List[Dict[str, Any]], List[str]]:
        raw_dir.mkdir(parents=True, exist_ok=True)
        first = client.get_json(base_url, params={"numeropagina": 1})
        total_pages = cls.total_pages(first)
        expected = cls.total_records(first)
        if total_pages < 1:
            raise ValueError("ZERO_RESULTS: ANP returned no pages")
        rows = list(first.get("data") or [])
        raw_paths = []
        first_path = raw_dir / "page_0001.json"
        atomic_write_json(first_path, first)
        raw_paths.append(str(first_path))
        for page_number in range(2, total_pages + 1):
            payload = client.get_json(base_url, params={"numeropagina": page_number})
            path = raw_dir / "page_{:04d}.json".format(page_number)
            atomic_write_json(path, payload)
            raw_paths.append(str(path))
            rows.extend(payload.get("data") or [])
            if progress_callback:
                progress_callback(page_number, total_pages, len(rows))
        if len(rows) != expected:
            raise ValueError("COUNT_MISMATCH: ANP expected {}, parsed {}".format(expected, len(rows)))
        return expected, rows, raw_paths
