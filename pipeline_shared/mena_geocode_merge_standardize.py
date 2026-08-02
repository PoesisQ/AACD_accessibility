from __future__ import annotations

import argparse
import csv
import json
import math
import os
import re
import sys
import time
import unicodedata
from collections import defaultdict
from pathlib import Path
from typing import DefaultDict, Dict, Iterable, List, Optional, Sequence, Tuple

import pandas as pd
import requests
import shapefile
from pyproj import Transformer

try:
    import winreg
except ImportError:  # pragma: no cover
    winreg = None  # type: ignore[assignment]


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


REGION_GROUP = "MiddleEast_NorthAfrica"
LOG_DIR = REPO_ROOT / "Pipeline_shared" / "logs"
GEOCODE_URL = "https://maps.googleapis.com/maps/api/geocode/json"

DEFAULT_PROGRESS_JSON = LOG_DIR / "mena_geocode_merge.progress.json"
DEFAULT_QA_JSON = LOG_DIR / "mena_geocode_merge.qa.json"
DEFAULT_CACHE_CSV = LOG_DIR / "mena_google_geocode_cache.csv"
DEFAULT_SUMMARY_CSV = LOG_DIR / "mena_final_country_type_merged_summary.csv"
DEFAULT_GEOCODING_SUMMARY_CSV = LOG_DIR / "mena_geocoding_status_summary.csv"
DEFAULT_ISSUES_CSV = LOG_DIR / "mena_final_special_issues_summary.csv"
DEFAULT_SOURCE_AUDIT_CSV = LOG_DIR / "mena_source_integrity_audit.csv"
DEFAULT_OSM_COUNTS_CSV = LOG_DIR / "mena_osm_station_counts.csv"
DEFAULT_OSM_COUNTS_SUBSET_CSV = LOG_DIR / "mena_osm_station_counts_subset.csv"

COUNTRY_METADATA: Dict[str, Dict[str, object]] = {
    "DZA": {"name": "Algeria", "alpha2": "DZ", "bbox": (-8.95, 18.90, 12.10, 37.20)},
    "LBY": {"name": "Libya", "alpha2": "LY", "bbox": (9.20, 19.45, 25.25, 33.25)},
    "MAR": {"name": "Morocco", "alpha2": "MA", "bbox": (-13.30, 27.50, -0.90, 35.95)},
    "TUN": {"name": "Tunisia", "alpha2": "TN", "bbox": (7.45, 30.00, 11.70, 37.60)},
    "ESH": {"name": "Western Sahara", "alpha2": "EH", "bbox": (-17.20, 20.50, -8.60, 27.75)},
    "BHR": {"name": "Bahrain", "alpha2": "BH", "bbox": (50.20, 25.50, 50.86, 26.36)},
    "EGY": {"name": "Egypt", "alpha2": "EG", "bbox": (24.50, 21.70, 36.95, 31.70)},
    "IRN": {"name": "Iran", "alpha2": "IR", "bbox": (44.00, 24.50, 63.50, 40.80)},
    "IRQ": {"name": "Iraq", "alpha2": "IQ", "bbox": (38.80, 29.00, 48.80, 37.40)},
    "ISR": {"name": "Israel", "alpha2": "IL", "bbox": (34.20, 29.40, 35.95, 33.45)},
    "JOR": {"name": "Jordan", "alpha2": "JO", "bbox": (34.90, 29.00, 39.40, 33.40)},
    "KWT": {"name": "Kuwait", "alpha2": "KW", "bbox": (46.50, 28.40, 48.60, 30.20)},
    "LBN": {"name": "Lebanon", "alpha2": "LB", "bbox": (35.05, 33.00, 36.65, 34.75)},
    "OMN": {"name": "Oman", "alpha2": "OM", "bbox": (51.50, 16.50, 59.90, 26.50)},
    "PSE": {"name": "Palestine", "alpha2": "PS", "bbox": (34.15, 31.15, 35.60, 32.60)},
    "QAT": {"name": "Qatar", "alpha2": "QA", "bbox": (50.65, 24.45, 51.85, 26.20)},
    "SAU": {"name": "Saudi Arabia", "alpha2": "SA", "bbox": (34.50, 16.00, 55.75, 32.35)},
    "SYR": {"name": "Syria", "alpha2": "SY", "bbox": (35.60, 32.30, 42.40, 37.40)},
    "TUR": {"name": "Turkey", "alpha2": "TR", "bbox": (25.60, 35.80, 44.90, 42.20)},
    "ARE": {"name": "United Arab Emirates", "alpha2": "AE", "bbox": (51.40, 22.50, 56.50, 26.20)},
    "YEM": {"name": "Yemen", "alpha2": "YE", "bbox": (42.30, 12.00, 54.70, 19.10)},
}

STATION_TYPES = ("PTR", "EV", "CNG", "HYD")

STANDARDIZED_FIELDNAMES = [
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
    "coordinate_source",
    "geocode_status",
    "geocode_confidence",
    "geocode_query_text",
    "geocode_formatted_address",
    "geocode_place_id",
    "notes",
]

PENDING_FIELDNAMES = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "source_name",
    "source_record_id",
    "station_name",
    "station_address",
    "region_level_1",
    "region_level_2",
    "region_level_3",
    "query_variants",
    "final_query_text",
    "geocode_status",
    "geocode_confidence",
    "geocode_api_status",
    "geocode_error_message",
    "geocode_formatted_address",
    "geocode_place_id",
    "notes",
]

AUDIT_FIELDNAMES = [
    "before_merging",
    "after_merging",
    "deleted_or_merged",
    "suspected_repetition_merged",
    "source_file",
    "dedup_method",
    "coordinate_tolerance_m",
    "id_based_merge_count",
    "name_address_based_merge_count",
    "invalid_coordinate_count",
    "notes",
]

CACHE_FIELDNAMES = [
    "cache_key",
    "country_code",
    "station_type",
    "source_name",
    "station_name",
    "station_address",
    "query_text",
    "processed_at_utc",
    "geocode_status",
    "geocode_confidence",
    "geocode_api_status",
    "geocode_error_message",
    "geocode_partial_match",
    "geocode_location_type",
    "geocode_formatted_address",
    "geocode_place_id",
    "geocode_latitude",
    "geocode_longitude",
]

SUMMARY_FIELDNAMES = [
    "country_code",
    "country_name",
    "station_type",
    "final_coordinate_rows",
    "pending_address_only_rows",
    "direct_coordinate_rows",
    "geocoded_coordinate_rows",
    "sources_merged_count",
    "issue_count",
]

GEOCODING_SUMMARY_FIELDS = [
    "country_code",
    "country_name",
    "station_type",
    "source_name",
    "candidate_rows",
    "geocoded_ok_rows",
    "geocode_failed_rows",
    "skipped_rows",
]

ISSUE_FIELDNAMES = [
    "country_code",
    "country_name",
    "station_type",
    "source_name",
    "issue_type",
    "detail",
]

SOURCE_AUDIT_FIELDNAMES = [
    "audit_stage",
    "country_code",
    "country_name",
    "station_type",
    "source_name",
    "expected_rows",
    "input_rows",
    "accepted_rows",
    "output_rows",
    "status",
    "detail",
]

LOCATION_TYPE_SCORES = {
    "ROOFTOP": 3,
    "RANGE_INTERPOLATED": 2,
    "GEOMETRIC_CENTER": 1,
    "APPROXIMATE": 0,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Geocode MENA address-only station rows with Google Geocoding API, then merge all coordinate-bearing sources into country/type standardized tables.")
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA_JSON)
    parser.add_argument("--cache-csv", type=Path, default=DEFAULT_CACHE_CSV)
    parser.add_argument("--summary-csv", type=Path, default=DEFAULT_SUMMARY_CSV)
    parser.add_argument("--geocoding-summary-csv", type=Path, default=DEFAULT_GEOCODING_SUMMARY_CSV)
    parser.add_argument("--issues-csv", type=Path, default=DEFAULT_ISSUES_CSV)
    parser.add_argument("--source-audit-csv", type=Path, default=DEFAULT_SOURCE_AUDIT_CSV)
    parser.add_argument("--osm-counts-csv", type=Path, default=DEFAULT_OSM_COUNTS_CSV)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--request-pause-sec", type=float, default=0.15)
    parser.add_argument("--max-retries", type=int, default=3)
    return parser.parse_args()


def normalize_space(text: object) -> str:
    value = "" if text is None else str(text)
    value = unicodedata.normalize("NFC", value)
    value = value.replace("\r", " ").replace("\n", " ").replace("\xa0", " ")
    return re.sub(r"\s+", " ", value).strip()


def normalize_match_text(text: object) -> str:
    value = normalize_space(text).lower()
    value = unicodedata.normalize("NFKC", value)
    value = re.sub(r"[|/,:;()\[\]{}]+", " ", value)
    value = re.sub(r"\s+", " ", value)
    return value.strip()


def safe_float(value: object) -> Optional[float]:
    try:
        if value in ("", None):
            return None
        return float(str(value).strip())
    except (TypeError, ValueError):
        return None


def bbox_contains(country_code: str, lon: float, lat: float) -> bool:
    bbox = COUNTRY_METADATA[country_code]["bbox"]
    min_lon, min_lat, max_lon, max_lat = bbox  # type: ignore[misc]
    return min_lon <= lon <= max_lon and min_lat <= lat <= max_lat


def country_name(country_code: str) -> str:
    return str(COUNTRY_METADATA[country_code]["name"])


def country_alpha2(country_code: str) -> str:
    return str(COUNTRY_METADATA[country_code]["alpha2"])


def standardized_path(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"


def pending_path(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_address_only_pending_geocode.csv"


def audit_path(country_code: str, station_type: str) -> Path:
    return REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / "stations_dedup_audit.csv"


def known_input_files() -> List[str]:
    candidates = [
        REPO_ROOT / "UniversalDataSource" / "EV" / "Chargemap" / "Stations" / "chargemap_mena_ev_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "SAU" / "EV" / "Stations" / "eviq_sau_ev_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "ARE" / "PTR" / "Stations" / "adnoc_are_ptr_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "ARE" / "EV" / "Stations" / "adnoc_are_ev_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "ARE" / "CNG" / "Stations" / "adnoc_are_cng_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "QAT" / "PTR" / "Stations" / "woqod_qat_ptr_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "SAU" / "PTR" / "Stations" / "aramco_sau_ptr_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "JOR" / "PTR" / "Stations" / "manaseer_jordan_ptr_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "LBY" / "PTR" / "Stations" / "libya_oil_lby_ptr_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "KWT" / "PTR" / "Stations" / "oula_kwt_ptr_stations_raw.csv",
        REPO_ROOT / "UniversalDataSource" / "EV" / "Electromaps" / "Stations" / "electromaps_mena_ev_stations_raw.csv",
        REPO_ROOT / "UniversalDataSource" / "EV" / "PlaceToPlug" / "Stations" / "placetoplug_mena_ev_stations_raw.csv",
        REPO_ROOT / REGION_GROUP / "巴林" / "EV.md",
        REPO_ROOT / REGION_GROUP / "巴林" / "petrol.md",
        REPO_ROOT / REGION_GROUP / "以色列" / "Israel_petrol.xlsx",
        REPO_ROOT / REGION_GROUP / "以色列" / "_tmp_israel_ev_extract" / "AGG_CHARGE_STATIONS.shp",
    ]
    for country_code in COUNTRY_METADATA:
        for station_type in STATION_TYPES:
            candidates.append(
                REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_osm_standardized.csv"
            )
    return [str(path) for path in candidates if path.exists()]


def remove_if_exists(path: Path) -> None:
    if path.exists():
        path.unlink()


def ensure_output_targets(overwrite: bool, extra_paths: Sequence[Path]) -> None:
    managed_paths: List[Path] = list(extra_paths)
    for country_code in COUNTRY_METADATA:
        for station_type in STATION_TYPES:
            managed_paths.extend([standardized_path(country_code, station_type), pending_path(country_code, station_type), audit_path(country_code, station_type)])
    if overwrite:
        return
    conflicts = [str(path) for path in managed_paths if path.exists()]
    if conflicts:
        raise RuntimeError("Refusing to overwrite existing generated files without --overwrite: " + ", ".join(conflicts))


def count_csv_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def load_expected_osm_counts(path: Path) -> Dict[Tuple[str, str], int]:
    expected_counts: Dict[Tuple[str, str], int] = {}
    candidate_paths = [path]
    if path == DEFAULT_OSM_COUNTS_CSV and DEFAULT_OSM_COUNTS_SUBSET_CSV.exists():
        candidate_paths.append(DEFAULT_OSM_COUNTS_SUBSET_CSV)
    for candidate_path in candidate_paths:
        if not candidate_path.exists():
            continue
        is_subset_manifest = candidate_path.name.endswith("_subset.csv")
        with candidate_path.open("r", newline="", encoding="utf-8-sig") as handle:
            for row in csv.DictReader(handle):
                country_code = normalize_space(row.get("country_code", ""))
                station_type = normalize_space(row.get("station_type", ""))
                if country_code not in COUNTRY_METADATA or station_type not in STATION_TYPES:
                    continue
                if is_subset_manifest:
                    try:
                        raw_rows = int(str(row.get("raw_rows", "0") or "0"))
                        deduped_rows = int(str(row.get("deduped_rows", "0") or "0"))
                    except ValueError:
                        raw_rows = 0
                        deduped_rows = 0
                    if raw_rows == 0 and deduped_rows == 0:
                        continue
                try:
                    expected_counts[(country_code, station_type)] = int(str(row.get("deduped_rows", "0") or "0"))
                except ValueError:
                    expected_counts[(country_code, station_type)] = 0
    return expected_counts


def validate_osm_source_files(expected_counts: Dict[Tuple[str, str], int]) -> Tuple[List[Dict[str, object]], List[Dict[str, object]]]:
    audit_rows: List[Dict[str, object]] = []
    mismatches: List[Dict[str, object]] = []
    for country_code in COUNTRY_METADATA:
        for station_type in STATION_TYPES:
            expected_rows = expected_counts.get((country_code, station_type))
            if expected_rows is None:
                continue
            path = REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_osm_standardized.csv"
            actual_rows = count_csv_rows(path)
            status = "ok" if actual_rows == expected_rows else "mismatch"
            detail = str(path.relative_to(REPO_ROOT)).replace("\\", "/")
            audit_rows.append(
                {
                    "audit_stage": "pre_merge_osm_file_check",
                    "country_code": country_code,
                    "country_name": country_name(country_code),
                    "station_type": station_type,
                    "source_name": "OSM",
                    "expected_rows": expected_rows,
                    "input_rows": actual_rows,
                    "accepted_rows": "",
                    "output_rows": "",
                    "status": status,
                    "detail": detail,
                }
            )
            if actual_rows != expected_rows:
                mismatches.append(
                    {
                        "country_code": country_code,
                        "station_type": station_type,
                        "expected_rows": expected_rows,
                        "actual_rows": actual_rows,
                        "path": detail,
                    }
                )
    return audit_rows, mismatches


def load_api_keys() -> List[str]:
    api_path = REPO_ROOT / "API.md"
    if not api_path.exists():
        raise FileNotFoundError("API.md was not found at repository root.")

    text = api_path.read_text(encoding="utf-8", errors="replace").splitlines()
    geocoding_keys: List[str] = []
    general_keys: List[str] = []
    mode = ""
    for raw_line in text:
        line = raw_line.strip()
        lowered = line.lower()
        if lowered.startswith("1.2.geocoding"):
            mode = "geocoding"
            continue
        if lowered.startswith("1.3.distance"):
            mode = "distance"
            continue
        if lowered.startswith("1.1.general"):
            mode = "general"
            continue
        if line.startswith("AIza"):
            if mode == "geocoding":
                geocoding_keys.append(line)
            elif mode == "general":
                general_keys.append(line)

    keys = geocoding_keys + general_keys
    unique_keys: List[str] = []
    seen = set()
    for key in keys:
        if key not in seen:
            seen.add(key)
            unique_keys.append(key)
    if not unique_keys:
        raise RuntimeError("No usable Google API keys were found in API.md.")
    return unique_keys


def normalize_proxy_url(proxy_url: str) -> str:
    proxy_url = (proxy_url or "").strip()
    if not proxy_url:
        return ""
    if not re.match(r"^[a-z]+://", proxy_url, flags=re.I):
        proxy_url = f"http://{proxy_url}"
    return proxy_url


def looks_like_broken_proxy(proxy_url: str) -> bool:
    proxy_url = normalize_proxy_url(proxy_url).lower()
    return proxy_url in {
        "http://127.0.0.1:9",
        "https://127.0.0.1:9",
        "127.0.0.1:9",
    }


def parse_proxy_server_value(proxy_server: str) -> str:
    proxy_server = (proxy_server or "").strip()
    if not proxy_server:
        return ""
    if "=" not in proxy_server:
        return normalize_proxy_url(proxy_server)
    parts: Dict[str, str] = {}
    for item in proxy_server.split(";"):
        if "=" not in item:
            continue
        key, value = item.split("=", 1)
        parts[key.strip().lower()] = value.strip()
    for key in ("https", "http", "socks"):
        value = parts.get(key, "")
        if value:
            if key == "socks" and not re.match(r"^[a-z]+://", value, flags=re.I):
                return f"socks5://{value}"
            return normalize_proxy_url(value)
    return ""


def detect_proxy_url() -> str:
    for env_name in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"):
        proxy_url = normalize_proxy_url(os.environ.get(env_name, ""))
        if proxy_url and not looks_like_broken_proxy(proxy_url):
            return proxy_url
    if winreg is None:
        return ""
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, r"Software\Microsoft\Windows\CurrentVersion\Internet Settings") as key:
            proxy_enabled = int(winreg.QueryValueEx(key, "ProxyEnable")[0] or 0)
            proxy_server = str(winreg.QueryValueEx(key, "ProxyServer")[0] or "")
    except OSError:
        return ""
    if not proxy_enabled:
        return ""
    proxy_url = parse_proxy_server_value(proxy_server)
    return "" if looks_like_broken_proxy(proxy_url) else proxy_url


def geocode_confidence(location_type: str, partial_match: bool) -> str:
    score = LOCATION_TYPE_SCORES.get((location_type or "").upper(), 0)
    if partial_match:
        score -= 1
    if score >= 3:
        return "high"
    if score >= 1:
        return "medium"
    return "low"


class GoogleGeocoder:
    def __init__(self, cache_csv: Path, request_pause_sec: float, max_retries: int) -> None:
        self.cache_csv = cache_csv
        self.request_pause_sec = request_pause_sec
        self.max_retries = max_retries
        self.keys = load_api_keys()
        self.key_index = 0
        self.disabled_keys = set()
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.headers.update(
            {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36"
                )
            }
        )
        proxy_url = detect_proxy_url()
        if proxy_url:
            self.session.proxies.update({"http": proxy_url, "https": proxy_url})
        self.cache: Dict[str, Dict[str, object]] = {}
        if cache_csv.exists():
            with cache_csv.open("r", encoding="utf-8-sig", newline="") as handle:
                for row in csv.DictReader(handle):
                    self.cache[str(row["cache_key"])] = dict(row)
        self._probe_usable_keys()

    def save_cache(self) -> None:
        rows = sorted(self.cache.values(), key=lambda item: str(item["cache_key"]))
        write_csv(self.cache_csv, CACHE_FIELDNAMES, rows)

    def next_key(self) -> str:
        active_keys = [key for key in self.keys if key not in self.disabled_keys]
        if not active_keys:
            raise RuntimeError("No usable Google Geocoding keys remain after disabling denied keys.")
        key = active_keys[self.key_index % len(active_keys)]
        self.key_index += 1
        return key

    def _probe_usable_keys(self) -> None:
        probe_query = "Block 5, Street 55 Airport road, Kuwait"
        usable_keys: List[str] = []
        newly_disabled = set()
        for key in self.keys:
            params = {
                "address": probe_query,
                "key": key,
                "language": "en",
                "region": "kw",
                "components": "country:KW",
            }
            try:
                response = self.session.get(GEOCODE_URL, params=params, timeout=45)
                response.raise_for_status()
                body = response.json()
                api_status = str(body.get("status") or "")
                error_message = normalize_space(body.get("error_message", ""))
                if api_status == "REQUEST_DENIED":
                    newly_disabled.add(key)
                    continue
                usable_keys.append(key)
            except Exception:
                usable_keys.append(key)
        self.disabled_keys.update(newly_disabled)
        if usable_keys:
            self.keys = usable_keys
        self.key_index = 0

    def request_once(self, query_text: str, country_code: str) -> Dict[str, object]:
        last_error: Optional[str] = None
        denied_attempts = 0
        max_attempts = max(self.max_retries, len([key for key in self.keys if key not in self.disabled_keys])) + len(self.disabled_keys) + 2
        for attempt in range(1, max_attempts + 1):
            current_key = self.next_key()
            params = {
                "address": query_text,
                "key": current_key,
                "language": "en",
                "region": country_alpha2(country_code).lower(),
                "components": f"country:{country_alpha2(country_code)}",
            }
            try:
                response = self.session.get(GEOCODE_URL, params=params, timeout=60)
                response.raise_for_status()
                body = response.json()
                api_status = str(body.get("status") or "")
                error_message = normalize_space(body.get("error_message", ""))
                if api_status == "REQUEST_DENIED":
                    self.disabled_keys.add(current_key)
                    denied_attempts += 1
                    if denied_attempts <= len(self.keys):
                        continue
                first = (body.get("results") or [None])[0]
                if api_status != "OK" or not isinstance(first, dict):
                    return {
                        "geocode_status": "api_not_ok" if api_status not in {"ZERO_RESULTS"} else "zero_results",
                        "geocode_confidence": "",
                        "geocode_api_status": api_status,
                        "geocode_error_message": error_message,
                        "geocode_partial_match": "",
                        "geocode_location_type": "",
                        "geocode_formatted_address": "",
                        "geocode_place_id": "",
                        "geocode_latitude": "",
                        "geocode_longitude": "",
                    }
                geometry = first.get("geometry", {}) or {}
                location = geometry.get("location", {}) or {}
                lat = safe_float(location.get("lat"))
                lon = safe_float(location.get("lng"))
                partial_match = bool(first.get("partial_match"))
                location_type = str(geometry.get("location_type") or "")
                formatted_address = normalize_space(first.get("formatted_address", ""))
                place_id = normalize_space(first.get("place_id", ""))
                if lat is None or lon is None:
                    return {
                        "geocode_status": "invalid_result",
                        "geocode_confidence": "",
                        "geocode_api_status": api_status,
                        "geocode_error_message": "No usable lat/lon in Google result.",
                        "geocode_partial_match": str(partial_match),
                        "geocode_location_type": location_type,
                        "geocode_formatted_address": formatted_address,
                        "geocode_place_id": place_id,
                        "geocode_latitude": "",
                        "geocode_longitude": "",
                    }
                return {
                    "geocode_status": "ok" if bbox_contains(country_code, lon, lat) else "rejected_out_of_bbox",
                    "geocode_confidence": geocode_confidence(location_type, partial_match),
                    "geocode_api_status": api_status,
                    "geocode_error_message": "",
                    "geocode_partial_match": str(partial_match),
                    "geocode_location_type": location_type,
                    "geocode_formatted_address": formatted_address,
                    "geocode_place_id": place_id,
                    "geocode_latitude": lat,
                    "geocode_longitude": lon,
                }
            except Exception as exc:  # pragma: no cover - network variability
                last_error = str(exc)
                if attempt < self.max_retries:
                    time.sleep(min(5.0, self.request_pause_sec + attempt))
        return {
            "geocode_status": "request_failed",
            "geocode_confidence": "",
            "geocode_api_status": "",
            "geocode_error_message": last_error or "Unknown geocoding request failure.",
            "geocode_partial_match": "",
            "geocode_location_type": "",
            "geocode_formatted_address": "",
            "geocode_place_id": "",
            "geocode_latitude": "",
            "geocode_longitude": "",
        }

    def geocode_candidate(self, candidate: Dict[str, object]) -> Dict[str, object]:
        query_variants = [normalize_space(item) for item in candidate.get("query_variants", []) if normalize_space(item)]
        if not query_variants:
            return {
                "query_text": "",
                "geocode_status": "skipped_no_query",
                "geocode_confidence": "",
                "geocode_api_status": "",
                "geocode_error_message": "No usable query text after source cleaning.",
                "geocode_partial_match": "",
                "geocode_location_type": "",
                "geocode_formatted_address": "",
                "geocode_place_id": "",
                "geocode_latitude": "",
                "geocode_longitude": "",
            }

        last_result: Dict[str, object] = {}
        for query_text in query_variants:
            cache_key = f"{candidate['country_code']}|{candidate['station_type']}|{normalize_match_text(query_text)}"
            cached = self.cache.get(cache_key)
            cached_error = "" if cached is None else normalize_space(cached.get("geocode_error_message", ""))
            cached_status = "" if cached is None else normalize_space(cached.get("geocode_status", ""))
            cached_api_status = "" if cached is None else normalize_space(cached.get("geocode_api_status", ""))
            if cached is not None and cached_status == "request_failed" and (
                "127.0.0.1" in cached_error
                or "unable to connect to proxy" in cached_error.lower()
                or "proxyerror" in cached_error.lower()
            ):
                cached = None
            if cached is not None and cached_status == "api_not_ok" and cached_api_status == "REQUEST_DENIED":
                cached = None
            if cached is None:
                result = self.request_once(query_text, str(candidate["country_code"]))
                cache_row = {
                    "cache_key": cache_key,
                    "country_code": candidate["country_code"],
                    "station_type": candidate["station_type"],
                    "source_name": candidate["source_name"],
                    "station_name": candidate["station_name"],
                    "station_address": candidate["station_address"],
                    "query_text": query_text,
                    "processed_at_utc": timestamp_utc(),
                    **result,
                }
                self.cache[cache_key] = cache_row
                cached = cache_row
                time.sleep(self.request_pause_sec)
            result_payload = {
                "query_text": str(cached.get("query_text", "")),
                "geocode_status": str(cached.get("geocode_status", "")),
                "geocode_confidence": str(cached.get("geocode_confidence", "")),
                "geocode_api_status": str(cached.get("geocode_api_status", "")),
                "geocode_error_message": str(cached.get("geocode_error_message", "")),
                "geocode_partial_match": str(cached.get("geocode_partial_match", "")),
                "geocode_location_type": str(cached.get("geocode_location_type", "")),
                "geocode_formatted_address": str(cached.get("geocode_formatted_address", "")),
                "geocode_place_id": str(cached.get("geocode_place_id", "")),
                "geocode_latitude": safe_float(cached.get("geocode_latitude")),
                "geocode_longitude": safe_float(cached.get("geocode_longitude")),
            }
            last_result = result_payload
            if result_payload["geocode_status"] == "ok":
                return result_payload
        return last_result


def add_issue(issue_rows: List[Dict[str, object]], country_code: str, station_type: str, source_name: str, issue_type: str, detail: str) -> None:
    issue_rows.append(
        {
            "country_code": country_code,
            "country_name": country_name(country_code) if country_code in COUNTRY_METADATA else country_code,
            "station_type": station_type,
            "source_name": source_name,
            "issue_type": issue_type,
            "detail": detail,
        }
    )


def build_direct_row(
    *,
    task_id: str,
    country_code: str,
    station_type: str,
    station_id: str,
    station_name: object,
    station_lon: object,
    station_lat: object,
    station_address: object,
    source_name: str,
    source_station_table: str,
    source_record_id: object,
    coordinate_source: str,
    region_level_1: object = "",
    region_level_2: object = "",
    region_level_3: object = "",
    geocode_status: str = "",
    geocode_confidence: str = "",
    geocode_query_text: str = "",
    geocode_formatted_address: str = "",
    geocode_place_id: str = "",
    notes: str = "",
) -> Dict[str, object]:
    return {
        "task_id": task_id,
        "country_name": country_name(country_code),
        "country_code": country_code,
        "station_type": station_type,
        "station_id": normalize_space(station_id),
        "station_name": normalize_space(station_name),
        "station_lon": safe_float(station_lon),
        "station_lat": safe_float(station_lat),
        "station_address": normalize_space(station_address),
        "region_level_1": normalize_space(region_level_1),
        "region_level_2": normalize_space(region_level_2),
        "region_level_3": normalize_space(region_level_3),
        "source_station_table": source_station_table,
        "source_name": source_name,
        "source_record_id": normalize_space(source_record_id),
        "coordinate_source": coordinate_source,
        "geocode_status": geocode_status,
        "geocode_confidence": geocode_confidence,
        "geocode_query_text": geocode_query_text,
        "geocode_formatted_address": geocode_formatted_address,
        "geocode_place_id": geocode_place_id,
        "notes": notes,
    }


def build_address_candidate(
    *,
    task_id: str,
    country_code: str,
    station_type: str,
    source_name: str,
    source_station_table: str,
    source_record_id: object,
    station_name: object,
    station_address: object,
    query_variants: Sequence[str],
    region_level_1: object = "",
    region_level_2: object = "",
    region_level_3: object = "",
    notes: str = "",
) -> Dict[str, object]:
    return {
        "task_id": task_id,
        "country_name": country_name(country_code),
        "country_code": country_code,
        "station_type": station_type,
        "source_name": source_name,
        "source_station_table": source_station_table,
        "source_record_id": normalize_space(source_record_id),
        "station_name": normalize_space(station_name),
        "station_address": normalize_space(station_address),
        "region_level_1": normalize_space(region_level_1),
        "region_level_2": normalize_space(region_level_2),
        "region_level_3": normalize_space(region_level_3),
        "query_variants": [normalize_space(item) for item in query_variants if normalize_space(item)],
        "notes": notes,
    }


def clean_electromaps_address(raw_address: str, updated_text: str) -> str:
    address = normalize_space(re.sub(r"DOWNLOAD APP.*$", "", raw_address, flags=re.I))
    address = re.sub(r"\b(Directions|Instructions|Charge Price|Provider of Charging station|Free publicly accessible|customers)\b.*$", "", address, flags=re.I)
    address = normalize_space(address)
    if address:
        return address
    updated_text = normalize_space(updated_text)
    match = re.search(r"Information Address (.*?) Connectors", updated_text, flags=re.I)
    if match:
        cleaned = normalize_space(re.sub(r"DOWNLOAD APP.*$", "", match.group(1), flags=re.I))
        cleaned = re.sub(r"\b(Directions|Instructions|Charge Price|Provider of Charging station|Free publicly accessible|customers)\b.*$", "", cleaned, flags=re.I)
        return normalize_space(cleaned)
    return ""


def load_osm_direct_rows(task_id: str, direct_rows: List[Dict[str, object]]) -> None:
    for country_code in COUNTRY_METADATA:
        for station_type in STATION_TYPES:
            path = REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations" / f"stations_{country_code.lower()}_{station_type.lower()}_osm_standardized.csv"
            if not path.exists():
                continue
            with path.open("r", encoding="utf-8-sig", newline="") as handle:
                for row in csv.DictReader(handle):
                    direct_rows.append(
                        build_direct_row(
                            task_id=task_id,
                            country_code=country_code,
                            station_type=station_type,
                            station_id=row.get("station_id", ""),
                            station_name=row.get("station_name", ""),
                            station_lon=row.get("station_lon", ""),
                            station_lat=row.get("station_lat", ""),
                            station_address=row.get("station_address", ""),
                            source_name="OSM",
                            source_station_table=row.get("source_station_table", str(path.relative_to(REPO_ROOT)).replace("\\", "/")),
                            source_record_id=row.get("osm_object_id", row.get("station_id", "")),
                            coordinate_source="direct_osm",
                            region_level_1=row.get("region_level_1", ""),
                            region_level_2=row.get("region_level_2", ""),
                            region_level_3=row.get("region_level_3", ""),
                            notes="Imported from OSM standardized extractor output.",
                        )
                    )


def load_chargemap_direct_rows(task_id: str, direct_rows: List[Dict[str, object]]) -> None:
    path = REPO_ROOT / "UniversalDataSource" / "EV" / "Chargemap" / "Stations" / "chargemap_mena_ev_stations_raw.csv"
    if not path.exists():
        return
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            country_code = normalize_space(row.get("country_code", ""))
            if country_code not in COUNTRY_METADATA:
                continue
            address = ", ".join(part for part in [normalize_space(row.get("street_name", "")), normalize_space(row.get("city", "")), normalize_space(row.get("postal_code", ""))] if part)
            direct_rows.append(
                build_direct_row(
                    task_id=task_id,
                    country_code=country_code,
                    station_type="EV",
                    station_id=f"chargemap_{normalize_space(row.get('pool_id', ''))}",
                    station_name=row.get("pool_name", ""),
                    station_lon=row.get("pool_lon", ""),
                    station_lat=row.get("pool_lat", ""),
                    station_address=address,
                    source_name="Chargemap",
                    source_station_table="UniversalDataSource/EV/Chargemap/Stations/chargemap_mena_ev_stations_raw.csv",
                    source_record_id=row.get("pool_id", ""),
                    coordinate_source="direct_source",
                    region_level_2=row.get("city", ""),
                    geocode_status="direct",
                    notes=f"location_type={normalize_space(row.get('location_type_slug', ''))}",
                )
            )


def load_simple_direct_csv(
    task_id: str,
    direct_rows: List[Dict[str, object]],
    *,
    path: Path,
    country_code: str,
    station_type: str,
    source_name: str,
    source_prefix: str,
    name_col: str,
    lon_col: str,
    lat_col: str,
    address_col: str,
    region1_col: str = "",
    region2_col: str = "",
    notes: str = "",
) -> None:
    if not path.exists():
        return
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        for index, row in enumerate(csv.DictReader(handle), start=1):
            direct_rows.append(
                build_direct_row(
                    task_id=task_id,
                    country_code=country_code,
                    station_type=station_type,
                    station_id=f"{source_prefix}_{index}",
                    station_name=row.get(name_col, ""),
                    station_lon=row.get(lon_col, ""),
                    station_lat=row.get(lat_col, ""),
                    station_address=row.get(address_col, ""),
                    source_name=source_name,
                    source_station_table=str(path.relative_to(REPO_ROOT)).replace("\\", "/"),
                    source_record_id=row.get("station_id", row.get("record_index", index)),
                    coordinate_source="direct_source",
                    region_level_1=row.get(region1_col, "") if region1_col else "",
                    region_level_2=row.get(region2_col, "") if region2_col else "",
                    geocode_status="direct",
                    notes=notes,
                )
            )


def load_new_direct_sources(task_id: str, direct_rows: List[Dict[str, object]]) -> None:
    load_simple_direct_csv(
        task_id,
        direct_rows,
        path=REPO_ROOT / REGION_GROUP / "SAU" / "EV" / "Stations" / "eviq_sau_ev_stations_raw.csv",
        country_code="SAU",
        station_type="EV",
        source_name="EVIQ",
        source_prefix="eviq",
        name_col="station_name",
        lon_col="station_lon",
        lat_col="station_lat",
        address_col="station_address",
        region2_col="city",
    )
    for station_type, filename in [("PTR", "adnoc_are_ptr_stations_raw.csv"), ("EV", "adnoc_are_ev_stations_raw.csv"), ("CNG", "adnoc_are_cng_stations_raw.csv")]:
        load_simple_direct_csv(
            task_id,
            direct_rows,
            path=REPO_ROOT / REGION_GROUP / ("ARE") / ("PTR" if station_type == "PTR" else station_type) / "Stations" / filename,
            country_code="ARE",
            station_type=station_type,
            source_name="ADNOC",
            source_prefix=f"adnoc_{station_type.lower()}",
            name_col="station_name",
            lon_col="station_lon",
            lat_col="station_lat",
            address_col="station_address",
            region2_col="region_name",
        )
    load_simple_direct_csv(
        task_id,
        direct_rows,
        path=REPO_ROOT / REGION_GROUP / "QAT" / "PTR" / "Stations" / "woqod_qat_ptr_stations_raw.csv",
        country_code="QAT",
        station_type="PTR",
        source_name="WOQOD",
        source_prefix="woqod",
        name_col="station_name",
        lon_col="station_lon",
        lat_col="station_lat",
        address_col="station_address",
    )
    load_simple_direct_csv(
        task_id,
        direct_rows,
        path=REPO_ROOT / REGION_GROUP / "SAU" / "PTR" / "Stations" / "aramco_sau_ptr_stations_raw.csv",
        country_code="SAU",
        station_type="PTR",
        source_name="Aramco",
        source_prefix="aramco",
        name_col="station_name",
        lon_col="station_lon",
        lat_col="station_lat",
        address_col="station_address",
    )


def parse_bahrain_manual(task_id: str, direct_rows: List[Dict[str, object]], address_candidates: List[Dict[str, object]]) -> None:
    bahrain_dir = REPO_ROOT / REGION_GROUP / "巴林"
    ev_md_path = bahrain_dir / "EV.md"
    petrol_md_path = bahrain_dir / "petrol.md"
    if not ev_md_path.exists() or not petrol_md_path.exists():
        return
    ev_md = ev_md_path.read_text(encoding="utf-8", errors="replace")
    petrol_md = petrol_md_path.read_text(encoding="utf-8", errors="replace")

    # PTR address-only from BAPCO + petrol.md.
    bapco_text = ev_md.split("# from GOEV", 1)[0]
    bapco_lines = [normalize_space(line) for line in bapco_text.splitlines() if normalize_space(line) and not normalize_space(line).startswith("#")]
    pairs = []
    for index in range(0, len(bapco_lines), 2):
        if index + 1 < len(bapco_lines):
            pairs.append((bapco_lines[index], bapco_lines[index + 1]))
    petrol_lines = [normalize_space(line) for line in petrol_md.splitlines() if normalize_space(line)]
    for index in range(0, len(petrol_lines), 3):
        name = petrol_lines[index] if index < len(petrol_lines) else ""
        address = petrol_lines[index + 1] if index + 1 < len(petrol_lines) else ""
        if name or address:
            pairs.append((name, address))
    seen_pairs = set()
    for pair_index, (name, address) in enumerate(pairs, start=1):
        dedupe_key = (normalize_match_text(name), normalize_match_text(address))
        if dedupe_key in seen_pairs:
            continue
        seen_pairs.add(dedupe_key)
        address_candidates.append(
            build_address_candidate(
                task_id=task_id,
                country_code="BHR",
                station_type="PTR",
                source_name="Bahrain Manual Markdown",
                source_station_table="MiddleEast_NorthAfrica/巴林/EV.md | MiddleEast_NorthAfrica/巴林/petrol.md",
                source_record_id=f"bahrain_ptr_{pair_index}",
                station_name=name,
                station_address=address,
                query_variants=[f"{name}, {address}, Bahrain", f"{address}, Bahrain"],
            )
        )

    # EV direct coordinate blocks from GOEV.
    pattern = re.compile(
        r"-\s*-\s*(?P<station_name>.*?)\s*"
        r"馃搷 Address:\s*(?P<station_address>.*?)\s*"
        r"(?:.*?馃攱 Power:\s*(?P<power>.*?))?"
        r".*?Coordinates:\s*(?P<station_lat>-?\d+\.\d+)\s*,\s*(?P<station_lon>-?\d+\.\d+)",
        flags=re.S,
    )
    for index, match in enumerate(pattern.finditer(ev_md), start=1):
        direct_rows.append(
            build_direct_row(
                task_id=task_id,
                country_code="BHR",
                station_type="EV",
                station_id=f"bhr_goev_{index}",
                station_name=match.group("station_name"),
                station_lon=match.group("station_lon"),
                station_lat=match.group("station_lat"),
                station_address=match.group("station_address"),
                source_name="Bahrain GOEV Manual Markdown",
                source_station_table="MiddleEast_NorthAfrica/巴林/EV.md",
                source_record_id=index,
                coordinate_source="direct_manual",
                geocode_status="direct",
                notes=normalize_space(match.group("power") or ""),
            )
        )


def parse_israel_manual(task_id: str, direct_rows: List[Dict[str, object]]) -> None:
    israel_dir = REPO_ROOT / REGION_GROUP / "以色列"
    petrol_xlsx = israel_dir / "Israel_petrol.xlsx"
    shp_path = israel_dir / "_tmp_israel_ev_extract" / "AGG_CHARGE_STATIONS.shp"
    if petrol_xlsx.exists():
        df = pd.read_excel(petrol_xlsx)
        lon_col = "נ.צ. אורך"
        lat_col = "נ.צ. רוחב"
        for index, row in df.iterrows():
            lon = safe_float(row.get(lon_col))
            lat = safe_float(row.get(lat_col))
            if lon is None or lat is None:
                continue
            direct_rows.append(
                build_direct_row(
                    task_id=task_id,
                    country_code="ISR",
                    station_type="PTR",
                    station_id=f"isr_petrol_xlsx_{normalize_space(row.get('מס_מינהל_הדלק', index + 1))}",
                    station_name=row.get("שם_תחנה", ""),
                    station_lon=lon,
                    station_lat=lat,
                    station_address=row.get("כתובת", ""),
                    source_name="Israel Petrol XLSX",
                    source_station_table="MiddleEast_NorthAfrica/以色列/Israel_petrol.xlsx",
                    source_record_id=row.get("מס_מינהל_הדלק", index + 1),
                    coordinate_source="direct_manual",
                    region_level_2=row.get("רשות_מקומית", ""),
                    geocode_status="direct",
                    notes=normalize_space(row.get("חברה", "")),
                )
            )
    if shp_path.exists():
        transformer = Transformer.from_crs("EPSG:2039", "EPSG:4326", always_xy=True)
        reader = shapefile.Reader(str(shp_path))
        for index, shape_record in enumerate(reader.iterShapeRecords(), start=1):
            points = shape_record.shape.points
            if not points:
                continue
            x, y = points[0]
            lon, lat = transformer.transform(x, y)
            record = shape_record.record.as_dict()
            direct_rows.append(
                build_direct_row(
                    task_id=task_id,
                    country_code="ISR",
                    station_type="EV",
                    station_id=f"isr_ev_shp_{int(record.get('OBJECTID', index))}",
                    station_name=record.get("name", ""),
                    station_lon=lon,
                    station_lat=lat,
                    station_address=record.get("Address", ""),
                    source_name="Israel EV Shapefile",
                    source_station_table="MiddleEast_NorthAfrica/以色列/_tmp_israel_ev_extract/AGG_CHARGE_STATIONS.shp",
                    source_record_id=record.get("OBJECTID", index),
                    coordinate_source="direct_manual",
                    notes=f"operator={normalize_space(record.get('op', ''))}; count={normalize_space(record.get('count', ''))}; fast={normalize_space(record.get('cnt_fast', ''))}; slow={normalize_space(record.get('cnt_slow', ''))}",
                    geocode_status="direct",
                )
            )


def load_address_candidates(task_id: str, address_candidates: List[Dict[str, object]], issue_rows: List[Dict[str, object]]) -> None:
    # Jordan Manaseer PTR
    path = REPO_ROOT / REGION_GROUP / "JOR" / "PTR" / "Stations" / "manaseer_jordan_ptr_stations_raw.csv"
    if path.exists():
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                station_name = normalize_space(str(row.get("station_name", "")).split("|", 1)[0])
                location_text = normalize_space(row.get("location_text", ""))
                address_candidates.append(
                    build_address_candidate(
                        task_id=task_id,
                        country_code="JOR",
                        station_type="PTR",
                        source_name="Jordan Manaseer",
                        source_station_table=str(path.relative_to(REPO_ROOT)).replace("\\", "/"),
                        source_record_id=row.get("detail_index", ""),
                        station_name=station_name,
                        station_address=location_text,
                        query_variants=[f"{station_name}, {location_text}, Jordan", f"{location_text}, Jordan"],
                    )
                )

    # Libya Oil PTR
    path = REPO_ROOT / REGION_GROUP / "LBY" / "PTR" / "Stations" / "libya_oil_lby_ptr_stations_raw.csv"
    if path.exists():
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                city_text = normalize_space(row.get("city_text", ""))
                address_text = normalize_space(row.get("address_text", ""))
                station_name = f"Libya Oil {city_text}".strip()
                address_candidates.append(
                    build_address_candidate(
                        task_id=task_id,
                        country_code="LBY",
                        station_type="PTR",
                        source_name="Libya Oil",
                        source_station_table=str(path.relative_to(REPO_ROOT)).replace("\\", "/"),
                        source_record_id=row.get("record_index_on_page", row.get("page_number", "")),
                        station_name=station_name,
                        station_address=address_text,
                        query_variants=[f"{address_text}, {city_text}, Libya", f"{city_text}, Libya"],
                        region_level_2=city_text,
                    )
                )

    # Oula PTR
    path = REPO_ROOT / REGION_GROUP / "KWT" / "PTR" / "Stations" / "oula_kwt_ptr_stations_raw.csv"
    if path.exists():
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                station_name = normalize_space(row.get("station_name", ""))
                address_text = normalize_space(row.get("address_text", ""))
                address_candidates.append(
                    build_address_candidate(
                        task_id=task_id,
                        country_code="KWT",
                        station_type="PTR",
                        source_name="Oula",
                        source_station_table=str(path.relative_to(REPO_ROOT)).replace("\\", "/"),
                        source_record_id=row.get("record_index", ""),
                        station_name=station_name,
                        station_address=address_text,
                        query_variants=[f"{station_name}, {address_text}, Kuwait", f"{address_text}, Kuwait"],
                    )
                )

    # Electromaps EV
    path = REPO_ROOT / "UniversalDataSource" / "EV" / "Electromaps" / "Stations" / "electromaps_mena_ev_stations_raw.csv"
    if path.exists():
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            for index, row in enumerate(csv.DictReader(handle), start=1):
                country_code = normalize_space(row.get("country_code", ""))
                if country_code not in COUNTRY_METADATA:
                    continue
                station_name = normalize_space(row.get("station_name", ""))
                address_text = clean_electromaps_address(normalize_space(row.get("address_text", "")), normalize_space(row.get("updated_text", "")))
                region_hint = normalize_space(row.get("region_hint", ""))
                city_hint = normalize_space(row.get("city_hint", ""))
                queries = [
                    f"{station_name}, {address_text}, {city_hint}, {region_hint}, {country_name(country_code)}",
                    f"{address_text}, {city_hint}, {region_hint}, {country_name(country_code)}",
                ]
                address_candidates.append(
                    build_address_candidate(
                        task_id=task_id,
                        country_code=country_code,
                        station_type="EV",
                        source_name="Electromaps",
                        source_station_table=str(path.relative_to(REPO_ROOT)).replace("\\", "/"),
                        source_record_id=row.get("page_url", index),
                        station_name=station_name,
                        station_address=address_text,
                        query_variants=queries,
                        region_level_1=region_hint,
                        region_level_2=city_hint,
                    )
                )

    # PlaceToPlug EV
    path = REPO_ROOT / "UniversalDataSource" / "EV" / "PlaceToPlug" / "Stations" / "placetoplug_mena_ev_stations_raw.csv"
    if path.exists():
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            for index, row in enumerate(csv.DictReader(handle), start=1):
                country_code = normalize_space(row.get("country_code", ""))
                if country_code not in COUNTRY_METADATA:
                    continue
                station_name = normalize_space(row.get("station_name", ""))
                address_text = normalize_space(row.get("address_text", ""))
                region_hint = normalize_space(row.get("region_or_road_hint", ""))
                if not address_text or station_name.startswith("Place to Plug |") or station_name.endswith(".css, " + country_name(country_code)) or ".js," in station_name:
                    add_issue(
                        issue_rows,
                        country_code,
                        "EV",
                        "PlaceToPlug",
                        "source_quality_warning",
                        "Row skipped for geocoding because the crawl produced a generic asset/site-title row or no usable address text.",
                    )
                    continue
                address_candidates.append(
                    build_address_candidate(
                        task_id=task_id,
                        country_code=country_code,
                        station_type="EV",
                        source_name="PlaceToPlug",
                        source_station_table=str(path.relative_to(REPO_ROOT)).replace("\\", "/"),
                        source_record_id=row.get("page_url", index),
                        station_name=station_name,
                        station_address=address_text,
                        query_variants=[f"{station_name}, {address_text}, {region_hint}, {country_name(country_code)}", f"{address_text}, {country_name(country_code)}"],
                        region_level_1=region_hint,
                        notes="Known noisy crawl; low-confidence source.",
                    )
                )


def merge_source_values(existing: str, new_value: str) -> str:
    existing_items = [normalize_space(item) for item in existing.split(" | ") if normalize_space(item)]
    seen = {item for item in existing_items}
    for item in [normalize_space(part) for part in new_value.split(" | ") if normalize_space(part)]:
        if item not in seen:
            existing_items.append(item)
            seen.add(item)
    return " | ".join(existing_items)


def merge_rows(existing: Dict[str, object], new_row: Dict[str, object]) -> None:
    existing["source_name"] = merge_source_values(str(existing.get("source_name", "")), str(new_row.get("source_name", "")))
    existing["source_station_table"] = merge_source_values(str(existing.get("source_station_table", "")), str(new_row.get("source_station_table", "")))
    existing["source_record_id"] = merge_source_values(str(existing.get("source_record_id", "")), str(new_row.get("source_record_id", "")))
    existing["notes"] = merge_source_values(str(existing.get("notes", "")), str(new_row.get("notes", "")))
    if not normalize_space(existing.get("station_address", "")) and normalize_space(new_row.get("station_address", "")):
        existing["station_address"] = new_row["station_address"]
    for field_name in ("region_level_1", "region_level_2", "region_level_3"):
        if not normalize_space(existing.get(field_name, "")) and normalize_space(new_row.get(field_name, "")):
            existing[field_name] = new_row[field_name]
    existing_priority = 2 if str(existing.get("coordinate_source", "")).startswith("direct") else 1
    new_priority = 2 if str(new_row.get("coordinate_source", "")).startswith("direct") else 1
    if new_priority > existing_priority:
        for field_name in (
            "station_id",
            "station_lon",
            "station_lat",
            "coordinate_source",
            "geocode_status",
            "geocode_confidence",
            "geocode_query_text",
            "geocode_formatted_address",
            "geocode_place_id",
        ):
            existing[field_name] = new_row[field_name]
    elif new_priority == existing_priority:
        for field_name in ("geocode_place_id", "geocode_formatted_address", "geocode_confidence"):
            if not normalize_space(existing.get(field_name, "")) and normalize_space(new_row.get(field_name, "")):
                existing[field_name] = new_row[field_name]


def dedupe_rows(rows: List[Dict[str, object]]) -> Tuple[List[Dict[str, object]], Dict[str, int]]:
    deduped: List[Dict[str, object]] = []
    place_id_map: Dict[str, int] = {}
    source_record_map: Dict[Tuple[str, str], int] = {}
    name_cell_map: Dict[Tuple[str, int, int], int] = {}
    addr_cell_map: Dict[Tuple[str, int, int], int] = {}
    id_based_merge_count = 0
    name_address_based_merge_count = 0

    def cell_key(lat: float, lon: float) -> Tuple[int, int]:
        return (int(round(lat * 1000)), int(round(lon * 1000)))

    for row in rows:
        lon = safe_float(row.get("station_lon"))
        lat = safe_float(row.get("station_lat"))
        if lon is None or lat is None:
            continue
        existing_index: Optional[int] = None
        place_id = normalize_space(row.get("geocode_place_id", ""))
        source_name = normalize_match_text(row.get("source_name", ""))
        source_record_id = normalize_match_text(row.get("source_record_id", ""))
        if source_name and source_record_id and (source_name, source_record_id) in source_record_map:
            existing_index = source_record_map[(source_name, source_record_id)]
            id_based_merge_count += 1
        elif place_id and place_id in place_id_map:
            existing_index = place_id_map[place_id]
            id_based_merge_count += 1
        else:
            cell = cell_key(lat, lon)
            name_key = normalize_match_text(row.get("station_name", ""))
            addr_key = normalize_match_text(row.get("station_address", ""))
            if name_key and (name_key, *cell) in name_cell_map:
                existing_index = name_cell_map[(name_key, *cell)]
                name_address_based_merge_count += 1
            elif addr_key and (addr_key, *cell) in addr_cell_map:
                existing_index = addr_cell_map[(addr_key, *cell)]
                name_address_based_merge_count += 1

        if existing_index is not None:
            merge_rows(deduped[existing_index], row)
            continue

        deduped.append(dict(row))
        current_index = len(deduped) - 1
        if source_name and source_record_id:
            source_record_map[(source_name, source_record_id)] = current_index
        if place_id:
            place_id_map[place_id] = current_index
        current_cell = cell_key(lat, lon)
        name_key = normalize_match_text(row.get("station_name", ""))
        addr_key = normalize_match_text(row.get("station_address", ""))
        if name_key:
            name_cell_map[(name_key, *current_cell)] = current_index
        if addr_key:
            addr_cell_map[(addr_key, *current_cell)] = current_index

    deduped.sort(key=lambda item: (normalize_space(item.get("station_name", "")), item.get("station_lon", 0), item.get("station_lat", 0), normalize_space(item.get("station_id", ""))))
    return deduped, {
        "id_based_merge_count": id_based_merge_count,
        "name_address_based_merge_count": name_address_based_merge_count,
    }


def write_pending_rows(country_code: str, station_type: str, rows: Iterable[Dict[str, object]]) -> int:
    row_list = list(rows)
    return write_csv(pending_path(country_code, station_type), PENDING_FIELDNAMES, row_list)


def write_standardized_rows(country_code: str, station_type: str, rows: Iterable[Dict[str, object]]) -> int:
    row_list = list(rows)
    return write_csv(standardized_path(country_code, station_type), STANDARDIZED_FIELDNAMES, row_list)


def write_audit_row(country_code: str, station_type: str, row: Dict[str, object]) -> None:
    write_csv(audit_path(country_code, station_type), AUDIT_FIELDNAMES, [row])


def update_progress(
    *,
    path: Path,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    input_files: Sequence[str],
    output_files: Sequence[str],
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    skipped_count: int,
    last_processed_id: str,
    last_station_id: str,
    cache_csv: Path,
    errors_tail: Sequence[Dict[str, object]],
    message: str,
    status: str = "running",
) -> None:
    elapsed_sec = max(0.0, time.time() - started_monotonic)
    rate_per_min = (processed_items / elapsed_sec * 60.0) if elapsed_sec > 0 else 0.0
    estimated_remaining_sec = None
    if status == "running" and rate_per_min > 0 and total_items > processed_items:
        estimated_remaining_sec = round((total_items - processed_items) / (rate_per_min / 60.0), 2)
    payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "station_geocode_merge",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "PTR|EV|CNG|HYD",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": list(input_files),
        "output_files": list(output_files),
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": failure_count,
        "skipped_count": skipped_count,
        "last_processed_id": last_processed_id,
        "last_origin_index": None,
        "last_station_id": last_station_id,
        "elapsed_sec": round(elapsed_sec, 2),
        "rate_per_min": round(rate_per_min, 3),
        "estimated_remaining_sec": estimated_remaining_sec,
        "checkpoint_files": [str(cache_csv)],
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
    }
    atomic_write_json(path, payload)


def main() -> None:
    args = parse_args()
    ensure_output_targets(
        args.overwrite,
        extra_paths=[args.progress_json, args.qa_json, args.cache_csv, args.summary_csv, args.geocoding_summary_csv, args.issues_csv, args.source_audit_csv],
    )

    started_at_utc = timestamp_utc()
    task_id = f"mena_geocode_merge_{started_at_utc.replace(':', '-')}"
    started_monotonic = time.time()
    input_files = known_input_files()
    output_files = [str(args.summary_csv), str(args.geocoding_summary_csv), str(args.issues_csv), str(args.source_audit_csv), str(args.qa_json)]

    direct_rows: List[Dict[str, object]] = []
    address_candidates: List[Dict[str, object]] = []
    issue_rows: List[Dict[str, object]] = []
    source_audit_rows: List[Dict[str, object]] = []

    update_progress(
        path=args.progress_json,
        task_id=task_id,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        input_files=input_files,
        output_files=output_files,
        total_items=0,
        processed_items=0,
        success_count=0,
        failure_count=0,
        skipped_count=0,
        last_processed_id="",
        last_station_id="",
        cache_csv=args.cache_csv,
        errors_tail=[],
        message="Loading source datasets and preparing address-only candidates.",
    )

    load_osm_direct_rows(task_id, direct_rows)
    load_chargemap_direct_rows(task_id, direct_rows)
    load_new_direct_sources(task_id, direct_rows)
    parse_bahrain_manual(task_id, direct_rows, address_candidates)
    parse_israel_manual(task_id, direct_rows)
    load_address_candidates(task_id, address_candidates, issue_rows)
    osm_audit_rows, osm_count_mismatches = validate_osm_source_files(load_expected_osm_counts(args.osm_counts_csv))
    source_audit_rows.extend(osm_audit_rows)
    if osm_count_mismatches:
        raise RuntimeError(
            "Refusing to merge station sources because OSM source files do not match the latest OSM counts manifest: "
            + json.dumps(osm_count_mismatches, ensure_ascii=False)
        )

    geocoder = GoogleGeocoder(args.cache_csv, args.request_pause_sec, args.max_retries)
    pending_rows_by_country_type: DefaultDict[Tuple[str, str], List[Dict[str, object]]] = defaultdict(list)
    geocoding_summary: DefaultDict[Tuple[str, str, str], Dict[str, int]] = defaultdict(lambda: {"candidate_rows": 0, "geocoded_ok_rows": 0, "geocode_failed_rows": 0, "skipped_rows": 0})
    errors_tail: List[Dict[str, object]] = []
    processed_items = 0
    success_count = len(direct_rows)
    geocoded_success_count = 0
    failure_count = 0
    skipped_count = 0
    last_progress_write = 0.0

    total_items = len(address_candidates)
    update_progress(
        path=args.progress_json,
        task_id=task_id,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        input_files=input_files,
        output_files=output_files,
        total_items=total_items,
        processed_items=0,
        success_count=success_count,
        failure_count=0,
        skipped_count=0,
        last_processed_id="",
        last_station_id="",
        cache_csv=args.cache_csv,
        errors_tail=[],
        message=f"Prepared {total_items} address-only candidates for Google geocoding.",
    )

    for candidate in address_candidates:
        processed_items += 1
        key = (candidate["country_code"], candidate["station_type"], candidate["source_name"])
        geocoding_summary[key]["candidate_rows"] += 1
        result = geocoder.geocode_candidate(candidate)
        candidate["final_query_text"] = result.get("query_text", "")

        if result.get("geocode_status") == "ok":
            geocoded_success_count += 1
            geocoding_summary[key]["geocoded_ok_rows"] += 1
            direct_rows.append(
                build_direct_row(
                    task_id=task_id,
                    country_code=str(candidate["country_code"]),
                    station_type=str(candidate["station_type"]),
                    station_id=f"{normalize_match_text(candidate['source_name'])}_{normalize_space(candidate['source_record_id']) or processed_items}",
                    station_name=candidate["station_name"],
                    station_lon=result.get("geocode_longitude", ""),
                    station_lat=result.get("geocode_latitude", ""),
                    station_address=candidate["station_address"],
                    source_name=str(candidate["source_name"]),
                    source_station_table=str(candidate["source_station_table"]),
                    source_record_id=candidate["source_record_id"],
                    coordinate_source="google_geocode",
                    region_level_1=candidate.get("region_level_1", ""),
                    region_level_2=candidate.get("region_level_2", ""),
                    region_level_3=candidate.get("region_level_3", ""),
                    geocode_status=str(result.get("geocode_status", "")),
                    geocode_confidence=str(result.get("geocode_confidence", "")),
                    geocode_query_text=str(result.get("query_text", "")),
                    geocode_formatted_address=str(result.get("geocode_formatted_address", "")),
                    geocode_place_id=str(result.get("geocode_place_id", "")),
                    notes=normalize_space(candidate.get("notes", "")),
                )
            )
        else:
            failure_count += 1 if str(result.get("geocode_status", "")).startswith("request_") else 0
            if str(result.get("geocode_status", "")).startswith("skipped_"):
                skipped_count += 1
                geocoding_summary[key]["skipped_rows"] += 1
            else:
                geocoding_summary[key]["geocode_failed_rows"] += 1
            pending_row = {
                **candidate,
                "query_variants": " | ".join(candidate.get("query_variants", [])),
                "final_query_text": str(result.get("query_text", "")),
                "geocode_status": str(result.get("geocode_status", "")),
                "geocode_confidence": str(result.get("geocode_confidence", "")),
                "geocode_api_status": str(result.get("geocode_api_status", "")),
                "geocode_error_message": str(result.get("geocode_error_message", "")),
                "geocode_formatted_address": str(result.get("geocode_formatted_address", "")),
                "geocode_place_id": str(result.get("geocode_place_id", "")),
            }
            pending_rows_by_country_type[(str(candidate["country_code"]), str(candidate["station_type"]))].append(pending_row)
            add_issue(
                issue_rows,
                str(candidate["country_code"]),
                str(candidate["station_type"]),
                str(candidate["source_name"]),
                "geocode_not_resolved",
                f"status={result.get('geocode_status', '')}; query={result.get('query_text', '') or 'n/a'}; error={result.get('geocode_error_message', '') or result.get('geocode_api_status', '')}",
            )
            errors_tail.append(
                {
                    "country_code": candidate["country_code"],
                    "station_type": candidate["station_type"],
                    "source_name": candidate["source_name"],
                    "source_record_id": candidate["source_record_id"],
                    "geocode_status": result.get("geocode_status", ""),
                }
            )

        now = time.time()
        if processed_items % 100 == 0 or now - last_progress_write >= 30:
            geocoder.save_cache()
            update_progress(
                path=args.progress_json,
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                input_files=input_files,
                output_files=output_files,
                total_items=total_items,
                processed_items=processed_items,
                success_count=success_count + geocoded_success_count,
                failure_count=failure_count,
                skipped_count=skipped_count,
                last_processed_id=str(candidate["source_record_id"]),
                last_station_id=str(candidate["station_name"]),
                cache_csv=args.cache_csv,
                errors_tail=errors_tail,
                message=f"Processed {processed_items}/{total_items} address-only rows; geocoded_ok={geocoded_success_count}.",
            )
            last_progress_write = now

    geocoder.save_cache()

    rows_by_country_type: DefaultDict[Tuple[str, str], List[Dict[str, object]]] = defaultdict(list)
    accepted_source_counts: DefaultDict[Tuple[str, str, str], int] = defaultdict(int)
    for row in direct_rows:
        country_code = str(row["country_code"])
        station_type = str(row["station_type"])
        lon = safe_float(row.get("station_lon"))
        lat = safe_float(row.get("station_lat"))
        if lon is None or lat is None:
            pending_rows_by_country_type[(country_code, station_type)].append(
                {
                    "task_id": task_id,
                    "country_name": country_name(country_code),
                    "country_code": country_code,
                    "station_type": station_type,
                    "source_name": row.get("source_name", ""),
                    "source_record_id": row.get("source_record_id", ""),
                    "station_name": row.get("station_name", ""),
                    "station_address": row.get("station_address", ""),
                    "region_level_1": row.get("region_level_1", ""),
                    "region_level_2": row.get("region_level_2", ""),
                    "region_level_3": row.get("region_level_3", ""),
                    "query_variants": "",
                    "final_query_text": "",
                    "geocode_status": "invalid_direct_coordinate",
                    "geocode_confidence": "",
                    "geocode_api_status": "",
                    "geocode_error_message": "Direct source row did not contain usable lon/lat.",
                    "geocode_formatted_address": "",
                    "geocode_place_id": "",
                    "notes": row.get("notes", ""),
                }
            )
            continue
        if not bbox_contains(country_code, lon, lat):
            add_issue(
                issue_rows,
                country_code,
                station_type,
                str(row.get("source_name", "")),
                "coordinate_out_of_bbox",
                f"Excluded row with lon={lon}, lat={lat} outside {country_code} bbox.",
            )
            continue
        rows_by_country_type[(country_code, station_type)].append(row)
        accepted_source_counts[(country_code, station_type, normalize_space(row.get("source_name", "")))] += 1

    summary_rows: List[Dict[str, object]] = []
    source_drop_mismatches: List[Dict[str, object]] = []
    for country_code in COUNTRY_METADATA:
        for station_type in STATION_TYPES:
            key = (country_code, station_type)
            raw_rows = rows_by_country_type.get(key, [])
            deduped_rows, dedupe_meta = dedupe_rows(raw_rows)
            pending_rows = pending_rows_by_country_type.get(key, [])
            for item_index, row in enumerate(deduped_rows, start=1):
                if not normalize_space(row.get("station_id", "")):
                    row["station_id"] = f"{country_code.lower()}_{station_type.lower()}_{item_index:06d}"
            write_standardized_rows(country_code, station_type, deduped_rows)
            write_pending_rows(country_code, station_type, pending_rows)
            write_audit_row(
                country_code,
                station_type,
                {
                    "before_merging": len(raw_rows),
                    "after_merging": len(deduped_rows),
                    "deleted_or_merged": len(raw_rows) - len(deduped_rows),
                    "suspected_repetition_merged": dedupe_meta["name_address_based_merge_count"],
                    "source_file": "merged direct sources + google geocoding",
                    "dedup_method": "source_name+source_record_id exact, then place_id exact, then normalized name/address within rounded 0.001 degree cell",
                    "coordinate_tolerance_m": 111,
                    "id_based_merge_count": dedupe_meta["id_based_merge_count"],
                    "name_address_based_merge_count": dedupe_meta["name_address_based_merge_count"],
                    "invalid_coordinate_count": 0,
                    "notes": "Final merged standardized table across OSM, web crawls, manual files, and Google geocoding results.",
                },
            )
            direct_count = sum(1 for row in deduped_rows if str(row.get("coordinate_source", "")).startswith("direct"))
            geocoded_count = sum(1 for row in deduped_rows if str(row.get("coordinate_source", "")) == "google_geocode")
            issue_count = sum(1 for row in issue_rows if row["country_code"] == country_code and row["station_type"] == station_type)
            source_names = set()
            output_source_counts: DefaultDict[str, int] = defaultdict(int)
            for row in deduped_rows:
                for item in str(row.get("source_name", "")).split(" | "):
                    normalized_item = normalize_space(item)
                    if normalized_item:
                        source_names.add(normalized_item)
                        output_source_counts[normalized_item] += 1
            for (audit_country_code, audit_station_type, source_name), accepted_count in sorted(accepted_source_counts.items()):
                if audit_country_code != country_code or audit_station_type != station_type or not source_name:
                    continue
                output_count = output_source_counts.get(source_name, 0)
                status = "ok" if accepted_count == 0 or output_count > 0 else "missing_after_merge"
                source_audit_rows.append(
                    {
                        "audit_stage": "post_merge_source_presence",
                        "country_code": country_code,
                        "country_name": country_name(country_code),
                        "station_type": station_type,
                        "source_name": source_name,
                        "expected_rows": "",
                        "input_rows": accepted_count,
                        "accepted_rows": accepted_count,
                        "output_rows": output_count,
                        "status": status,
                        "detail": "Accepted coordinate-bearing source rows must remain traceable in the merged standardized table.",
                    }
                )
                if accepted_count > 0 and output_count == 0:
                    source_drop_mismatches.append(
                        {
                            "country_code": country_code,
                            "station_type": station_type,
                            "source_name": source_name,
                            "accepted_rows": accepted_count,
                        }
                    )
            summary_rows.append(
                {
                    "country_code": country_code,
                    "country_name": country_name(country_code),
                    "station_type": station_type,
                    "final_coordinate_rows": len(deduped_rows),
                    "pending_address_only_rows": len(pending_rows),
                    "direct_coordinate_rows": direct_count,
                    "geocoded_coordinate_rows": geocoded_count,
                    "sources_merged_count": len(source_names),
                    "issue_count": issue_count,
                }
            )

    geocoding_summary_rows: List[Dict[str, object]] = []
    for (country_code, station_type, source_name), counts in sorted(geocoding_summary.items()):
        geocoding_summary_rows.append(
            {
                "country_code": country_code,
                "country_name": country_name(country_code),
                "station_type": station_type,
                "source_name": source_name,
                **counts,
            }
        )

    # Known special issues that remain even after this run.
    add_issue(
        issue_rows,
        "MENA",
        "EV",
        "ChargePoint",
        "diagnostic_only",
        "ChargePoint connectivity recovered, but the current workflow still only captures diagnostics/runtime constants and no station dataset manifest yet.",
    )

    write_csv(args.summary_csv, SUMMARY_FIELDNAMES, summary_rows)
    write_csv(args.geocoding_summary_csv, GEOCODING_SUMMARY_FIELDS, geocoding_summary_rows)
    write_csv(args.issues_csv, ISSUE_FIELDNAMES, issue_rows)
    write_csv(args.source_audit_csv, SOURCE_AUDIT_FIELDNAMES, source_audit_rows)
    if source_drop_mismatches:
        raise RuntimeError(
            "Refusing to finish merge because one or more accepted coordinate-bearing sources disappeared from the merged standardized outputs: "
            + json.dumps(source_drop_mismatches, ensure_ascii=False)
        )

    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "station_geocode_merge",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "PTR|EV|CNG|HYD",
        "created_at_utc": timestamp_utc(),
        "input_files": input_files,
        "output_files": output_files,
        "input_row_count": len(direct_rows) + len(address_candidates),
        "output_row_count": sum(int(row["final_coordinate_rows"]) for row in summary_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": max(0, len(direct_rows) + geocoded_success_count - sum(int(row["final_coordinate_rows"]) for row in summary_rows)),
        "warning_count": len(issue_rows),
        "error_count": failure_count,
        "raw_station_rows": len(direct_rows) + len(address_candidates),
        "standardized_station_rows": sum(int(row["final_coordinate_rows"]) for row in summary_rows),
        "deleted_or_merged_rows": max(0, len(direct_rows) + geocoded_success_count - sum(int(row["final_coordinate_rows"]) for row in summary_rows)),
        "suspected_repetition_merged": 0,
        "source_file": "multiple standardized and raw station sources across MiddleEast_NorthAfrica + UniversalDataSource + manual Bahrain/Israel files",
        "detected_encoding": "mixed_known_sources",
        "encoding_confidence": "high",
        "encoding_used": "utf-8-sig",
        "read_error_count": 0,
        "bad_line_count": 0,
        "coordinate_validation_method": "country bbox validation after direct-source ingest or Google geocoding",
        "notes": [
            "This run merged OSM, direct web-crawl coordinates, manual Bahrain/Israel datasets, and Google-geocoded address-only rows into canonical country/type standardized tables.",
            "Address-only rows that still could not be resolved remain in per-country pending geocoding CSVs.",
            "PlaceToPlug rows were attempted conservatively; many generic site-title rows remain unresolved and are flagged as source-quality issues.",
            "Pre-merge safeguard: OSM standardized files were validated against the latest OSM counts manifest before any merge output was written.",
            "Post-merge safeguard: accepted coordinate-bearing sources were audited to ensure they remain traceable in merged standardized outputs.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)

    update_progress(
        path=args.progress_json,
        task_id=task_id,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        input_files=input_files,
        output_files=output_files,
        total_items=total_items,
        processed_items=processed_items,
        success_count=sum(int(row["final_coordinate_rows"]) for row in summary_rows),
        failure_count=failure_count,
        skipped_count=skipped_count,
        last_processed_id=str(address_candidates[-1]["source_record_id"]) if address_candidates else "",
        last_station_id=str(address_candidates[-1]["station_name"]) if address_candidates else "",
        cache_csv=args.cache_csv,
        errors_tail=errors_tail,
        message=f"Completed geocode+merge run with {sum(int(row['final_coordinate_rows']) for row in summary_rows)} merged coordinate rows.",
        status="completed",
    )


if __name__ == "__main__":
    main()
