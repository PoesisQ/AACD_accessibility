from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import httpx
from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.google_api_keys import load_google_key_pool
from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS, make_station_record
from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    normalize_text,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Latin_America"
CONFIG_DIR = REGION_ROOT / "StationAcquisition" / "config"
OUTPUT_ROOT = REGION_ROOT / "StationAcquisition" / "geocoding"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-source-geocode-simpoints.md"
GEOCODE_URL = "https://maps.googleapis.com/maps/api/geocode/json"
MARGINAL_USD_PER_1000 = 5.0
FREE_USAGE_CAP = 10_000

CANDIDATE_FIELDS = [
    "candidate_id",
    "identity_key",
    "country_code",
    "country_iso2",
    "country_name",
    "station_name",
    "station_address",
    "query_text",
    "station_types",
    "source_names",
    "fanout_row_count",
]
FANOUT_FIELDS = [
    "candidate_id",
    "country_code",
    "station_type",
    "source_name",
    "source_record_id",
    "station_id",
    "station_name",
    "station_address",
    "pending_path",
    "source_attributes_json",
]
CACHE_FIELDS = [
    "candidate_id",
    "country_code",
    "query_text",
    "status",
    "api_status",
    "error_message",
    "formatted_address",
    "place_id",
    "location_type",
    "result_types",
    "resolution_acceptable",
    "partial_match",
    "station_lon",
    "station_lat",
    "inside_adm0",
    "key_alias",
    "response_path",
    "response_sha256",
    "processed_at_utc",
]

PRECISE_GEOCODE_TYPES = {
    "street_address",
    "premise",
    "subpremise",
    "establishment",
    "point_of_interest",
    "gas_station",
    "electric_vehicle_charging_station",
}
GEOCODE_TYPE_MISMATCHES = {
    "church",
    "place_of_worship",
    "school",
    "secondary_school",
    "natural_feature",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Manifest, probe, and resumably geocode one region's address-only station rows."
    )
    parser.add_argument("--region-group", default="Latin_America")
    parser.add_argument("--config-dir", type=Path)
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    parser.add_argument("--mode", choices=("manifest", "probe", "full"), default="manifest")
    parser.add_argument("--probe-size", type=int, default=10)
    parser.add_argument("--max-new-requests", type=int, default=100_000)
    parser.add_argument("--request-pause-sec", type=float, default=0.05)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--allow-empty-pending-overwrite", action="store_true")
    parser.add_argument(
        "--exclude-source",
        action="append",
        default=[],
        help="Source name to leave unresolved and never submit to geocoding (repeatable).",
    )
    parser.add_argument("--output-root", type=Path)
    return parser.parse_args()


def read_csv(path: Path) -> List[Dict[str, str]]:
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def normalized_identity(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "", normalize_text(value).lower())


def geocode_resolution(result: Mapping[str, Any]) -> Tuple[str, bool]:
    result_types = {
        normalize_text(value).lower()
        for value in (result.get("types") or [])
        if normalize_text(value)
    }
    acceptable = bool(result_types & PRECISE_GEOCODE_TYPES) and not bool(
        result_types & GEOCODE_TYPE_MISMATCHES
    )
    return ";".join(sorted(result_types)), acceptable


def attribute_value(row: Mapping[str, str], names: Sequence[str]) -> str:
    raw = row.get("source_attributes_json", "")
    try:
        attributes = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        return ""
    lowered = {str(key).lower(): value for key, value in dict(attributes).items()}
    for name in names:
        value = normalize_text(lowered.get(name.lower(), ""))
        if value:
            return value
    return ""


def physical_identity(row: Mapping[str, str]) -> str:
    country_code = normalize_text(row.get("country_code", "")).upper()
    if country_code == "BRA":
        cnpj = re.sub(r"\D", "", attribute_value(row, ("cnpj",)))
        if cnpj:
            return "{}|cnpj:{}".format(country_code, cnpj)
        simp = re.sub(r"\D", "", attribute_value(row, ("codigosimp", "codigoisimp")))
        if simp:
            return "{}|simp:{}".format(country_code, simp)
    address = normalized_identity(row.get("station_address", ""))
    name = normalized_identity(row.get("station_name", ""))
    return "{}|address:{}|name:{}".format(country_code, address, name)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def pending_paths() -> List[Path]:
    return sorted(
        path
        for path in REGION_ROOT.glob("*/*/Stations/*_address_only_pending_geocode.csv")
        if path.is_file()
    )


def coordinate_source_keys(
    stations_dir: Path, country_code: str, station_type: str
) -> Tuple[set, set]:
    keys = set()
    identities = set()
    merged_name = "stations_{}_{}_standardized.csv".format(
        country_code.lower(), station_type.lower()
    )
    pattern = "stations_{}_{}_*_standardized.csv".format(
        country_code.lower(), station_type.lower()
    )
    for path in stations_dir.glob(pattern):
        if path.name == merged_name:
            continue
        for row in read_csv(path):
            source_name = normalize_text(row.get("source_name", ""))
            record_id = normalize_text(row.get("source_record_id", ""))
            if source_name and record_id:
                keys.add((source_name, record_id))
            identities.add(physical_identity(row))
    return keys, identities


def prepare_manifest(
    config: Any, excluded_sources: Sequence[str] = ()
) -> Tuple[List[Dict[str, Any]], List[Dict[str, str]], Dict[str, Any]]:
    groups: Dict[str, Dict[str, Any]] = {}
    skipped_existing_coordinate = 0
    input_rows = 0
    excluded_source_rows = 0
    excluded_source_set = {
        normalize_text(source).lower() for source in excluded_sources if normalize_text(source)
    }
    input_files: List[str] = []
    coordinate_keys_by_task: Dict[Tuple[str, str], Tuple[set, set]] = {}
    for path in pending_paths():
        rows = read_csv(path)
        if not rows:
            continue
        input_files.append(path.relative_to(REPO_ROOT).as_posix())
        country_code = rows[0]["country_code"].upper()
        station_type = rows[0]["station_type"].upper()
        task = (country_code, station_type)
        if task not in coordinate_keys_by_task:
            coordinate_keys_by_task[task] = coordinate_source_keys(
                path.parent, country_code, station_type
            )
        existing_keys, existing_identities = coordinate_keys_by_task[task]
        for row in rows:
            input_rows += 1
            if normalize_text(row.get("source_name", "")).lower() in excluded_source_set:
                excluded_source_rows += 1
                continue
            source_key = (
                normalize_text(row.get("source_name", "")),
                normalize_text(row.get("source_record_id", "")),
            )
            identity_key = physical_identity(row)
            if (
                (source_key[0] and source_key[1] and source_key in existing_keys)
                or identity_key in existing_identities
            ):
                skipped_existing_coordinate += 1
                continue
            if not normalized_identity(row.get("station_address", "")):
                continue
            country = config.countries[country_code]
            candidate_id = hashlib.sha256(identity_key.encode("utf-8")).hexdigest()[:24]
            group = groups.setdefault(
                identity_key,
                {
                    "candidate_id": candidate_id,
                    "identity_key": identity_key,
                    "country_code": country_code,
                    "country_iso2": country.iso2,
                    "country_name": country.name,
                    "station_name": normalize_text(row.get("station_name", "")),
                    "station_address": normalize_text(row.get("station_address", "")),
                    "query_text": "{}, {}".format(
                        normalize_text(row.get("station_address", "")), country.name
                    ),
                    "station_types": set(),
                    "source_names": set(),
                    "fanout": [],
                },
            )
            group["station_types"].add(station_type)
            group["source_names"].add(source_key[0])
            group["fanout"].append(
                {
                    "candidate_id": candidate_id,
                    "country_code": country_code,
                    "station_type": station_type,
                    "source_name": source_key[0],
                    "source_record_id": source_key[1],
                    "station_id": normalize_text(row.get("station_id", "")),
                    "station_name": normalize_text(row.get("station_name", "")),
                    "station_address": normalize_text(row.get("station_address", "")),
                    "pending_path": path.relative_to(REPO_ROOT).as_posix(),
                    "source_attributes_json": row.get("source_attributes_json", ""),
                }
            )
    candidates: List[Dict[str, Any]] = []
    fanout: List[Dict[str, str]] = []
    for group in groups.values():
        candidates.append(
            {
                key: value
                for key, value in group.items()
                if key not in {"station_types", "source_names", "fanout"}
            }
            | {
                "station_types": ";".join(sorted(group["station_types"])),
                "source_names": ";".join(sorted(group["source_names"])),
                "fanout_row_count": len(group["fanout"]),
            }
        )
        fanout.extend(group["fanout"])
    candidates.sort(key=lambda row: (row["country_code"], row["candidate_id"]))
    fanout.sort(
        key=lambda row: (
            row["candidate_id"],
            row["station_type"],
            row["source_name"],
            row["source_record_id"],
        )
    )
    qa = {
        "input_files": input_files,
        "input_pending_rows": input_rows,
        "skipped_rows_with_existing_source_coordinates": skipped_existing_coordinate,
        "excluded_source_rows": excluded_source_rows,
        "excluded_sources": sorted(excluded_source_set),
        "eligible_fanout_rows": len(fanout),
        "unique_geocode_candidates": len(candidates),
    }
    return candidates, fanout, qa


def load_cache(path: Path) -> Dict[str, Dict[str, str]]:
    return {row["candidate_id"]: row for row in read_csv(path)}


def historical_candidate_rows(
    output_root: Path, current_candidates: Sequence[Mapping[str, Any]]
) -> List[Mapping[str, Any]]:
    merged: Dict[str, Mapping[str, Any]] = {
        str(row["candidate_id"]): row for row in current_candidates
    }
    for path in sorted(output_root.glob("geocode_candidates.backup_*.csv")):
        for row in read_csv(path):
            candidate_id = normalize_text(row.get("candidate_id", ""))
            if candidate_id and candidate_id not in merged:
                merged[candidate_id] = row
    return list(merged.values())


def historical_fanout_rows(
    output_root: Path,
    current_fanout: Sequence[Mapping[str, Any]],
    excluded_sources: Sequence[str] = (),
) -> List[Dict[str, str]]:
    merged: Dict[Tuple[str, str, str, str, str, str], Dict[str, str]] = {}
    excluded_source_set = {
        normalize_text(source).lower()
        for source in excluded_sources
        if normalize_text(source)
    }
    paths = sorted(output_root.glob("geocode_fanout.backup_*.csv"))
    for path in paths:
        for row in read_csv(path):
            if normalize_text(row.get("source_name", "")).lower() in excluded_source_set:
                continue
            key = (
                normalize_text(row.get("candidate_id", "")),
                normalize_text(row.get("country_code", "")),
                normalize_text(row.get("station_type", "")),
                normalize_text(row.get("source_name", "")),
                normalize_text(row.get("source_record_id", "")),
                normalize_text(row.get("station_id", "")),
            )
            if key[0]:
                merged[key] = dict(row)
    for row in current_fanout:
        if normalize_text(row.get("source_name", "")).lower() in excluded_source_set:
            continue
        key = (
            normalize_text(row.get("candidate_id", "")),
            normalize_text(row.get("country_code", "")),
            normalize_text(row.get("station_type", "")),
            normalize_text(row.get("source_name", "")),
            normalize_text(row.get("source_record_id", "")),
            normalize_text(row.get("station_id", "")),
        )
        if key[0]:
            merged[key] = dict(row)
    return list(merged.values())


def recover_cache_from_responses(
    output_root: Path,
    candidates: Sequence[Mapping[str, Any]],
    config: Any,
    cache: Dict[str, Dict[str, str]],
) -> int:
    candidate_map = {str(row["candidate_id"]): row for row in candidates}
    boundaries = {
        iso3: prep(load_boundary(country.boundary_path))
        for iso3, country in config.countries.items()
    }
    recovered = 0
    for response_path in sorted((output_root / "responses").glob("*/*.json")):
        candidate_id = response_path.stem
        if candidate_id in cache or candidate_id not in candidate_map:
            continue
        candidate = candidate_map[candidate_id]
        try:
            body = json.loads(response_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        api_status = normalize_text(body.get("status", ""))
        error_message = normalize_text(body.get("error_message", ""))
        result = (body.get("results") or [None])[0]
        formatted_address = ""
        place_id = ""
        location_type = ""
        result_types = ""
        resolution_acceptable = ""
        partial_match = ""
        station_lon: Any = ""
        station_lat: Any = ""
        inside_text = ""
        if api_status == "OK" and isinstance(result, Mapping):
            geometry = dict(result.get("geometry") or {})
            location = dict(geometry.get("location") or {})
            try:
                station_lon = float(location["lng"])
                station_lat = float(location["lat"])
                inside = boundaries[str(candidate["country_code"])].covers(
                    Point(station_lon, station_lat)
                )
                inside_text = str(bool(inside)).lower()
            except (KeyError, TypeError, ValueError):
                inside = False
            status = "ok" if inside else "rejected_outside_adm0"
            formatted_address = normalize_text(result.get("formatted_address", ""))
            place_id = normalize_text(result.get("place_id", ""))
            location_type = normalize_text(geometry.get("location_type", ""))
            result_types, resolution_ok = geocode_resolution(result)
            resolution_acceptable = str(resolution_ok).lower()
            partial_match = str(bool(result.get("partial_match", False))).lower()
            if inside and not resolution_ok:
                status = "rejected_low_resolution"
        else:
            status = "zero_results" if api_status == "ZERO_RESULTS" else "api_not_ok"
        cache[candidate_id] = {
            "candidate_id": candidate_id,
            "country_code": candidate["country_code"],
            "query_text": candidate["query_text"],
            "status": status,
            "api_status": api_status,
            "error_message": error_message,
            "formatted_address": formatted_address,
            "place_id": place_id,
            "location_type": location_type,
            "result_types": result_types,
            "resolution_acceptable": resolution_acceptable,
            "partial_match": partial_match,
            "station_lon": station_lon,
            "station_lat": station_lat,
            "inside_adm0": inside_text,
            "key_alias": "recovered_from_response",
            "response_path": response_path.relative_to(REPO_ROOT).as_posix(),
            "response_sha256": sha256_file(response_path),
            "processed_at_utc": utc_now(),
        }
        recovered += 1
    return recovered


def revalidate_cache_from_responses(
    output_root: Path,
    candidates: Sequence[Mapping[str, Any]],
    config: Any,
    cache: Dict[str, Dict[str, str]],
) -> Dict[str, int]:
    candidate_map = {str(row["candidate_id"]): row for row in candidates}
    boundaries = {
        iso3: prep(load_boundary(country.boundary_path))
        for iso3, country in config.countries.items()
    }
    changed = 0
    low_resolution = 0
    for candidate_id, row in cache.items():
        candidate = candidate_map.get(candidate_id)
        response_text = normalize_text(row.get("response_path", ""))
        if not candidate or not response_text:
            continue
        response_path = REPO_ROOT / response_text
        if not response_path.is_file():
            continue
        try:
            body = json.loads(response_path.read_text(encoding="utf-8"))
            result = (body.get("results") or [None])[0]
        except (OSError, json.JSONDecodeError):
            continue
        if normalize_text(body.get("status", "")) != "OK" or not isinstance(result, Mapping):
            continue
        result_types, resolution_ok = geocode_resolution(result)
        try:
            lon = float(row.get("station_lon", ""))
            lat = float(row.get("station_lat", ""))
            inside = boundaries[str(candidate["country_code"])].covers(Point(lon, lat))
        except (KeyError, TypeError, ValueError):
            inside = False
        new_status = (
            "rejected_outside_adm0"
            if not inside
            else "ok"
            if resolution_ok
            else "rejected_low_resolution"
        )
        if (
            row.get("status") != new_status
            or row.get("result_types") != result_types
            or row.get("resolution_acceptable") != str(resolution_ok).lower()
        ):
            changed += 1
        if new_status == "rejected_low_resolution":
            low_resolution += 1
        row["status"] = new_status
        row["inside_adm0"] = str(bool(inside)).lower()
        row["result_types"] = result_types
        row["resolution_acceptable"] = str(resolution_ok).lower()
    return {"changed_cache_rows": changed, "rejected_low_resolution_rows": low_resolution}


def apply_explicit_geocode_exclusions(
    exclusion_path: Path, cache: Dict[str, Dict[str, str]]
) -> Dict[str, int]:
    excluded = 0
    unmatched = 0
    if not exclusion_path.is_file():
        return {"applied_exclusions": 0, "unmatched_exclusions": 0}
    for row in read_csv(exclusion_path):
        candidate_id = normalize_text(row.get("candidate_id", ""))
        if candidate_id not in cache:
            unmatched += 1
            continue
        cache[candidate_id]["status"] = "rejected_source_record"
        cache[candidate_id]["error_message"] = normalize_text(
            row.get("exclusion_reason", "")
        )
        excluded += 1
    return {"applied_exclusions": excluded, "unmatched_exclusions": unmatched}


def write_cache_guarded(
    path: Path,
    cache: Mapping[str, Mapping[str, Any]],
    minimum_row_count: int,
) -> None:
    if len(cache) < minimum_row_count:
        raise ValueError(
            "Refusing cache row-count regression: {} < {}".format(
                len(cache), minimum_row_count
            )
        )
    write_csv(
        path,
        CACHE_FIELDS,
        sorted(cache.values(), key=lambda row: str(row["candidate_id"])),
    )


def ensure_global_cache_matches_responses(
    output_root: Path,
    config: Any,
    current_candidates: Sequence[Mapping[str, Any]],
    cache_path: Path,
) -> Dict[str, int]:
    response_count = len(list((output_root / "responses").glob("*/*.json")))
    persisted = load_cache(cache_path)
    if len(persisted) == response_count:
        return {
            "response_count": response_count,
            "cache_count": len(persisted),
            "recovered_count": 0,
        }
    rebuilt: Dict[str, Dict[str, str]] = {}
    recovery_candidates = historical_candidate_rows(output_root, current_candidates)
    recovered = recover_cache_from_responses(
        output_root, recovery_candidates, config, rebuilt
    )
    if len(rebuilt) != response_count:
        raise ValueError(
            "Global cache recovery mismatch: rebuilt={} responses={}".format(
                len(rebuilt), response_count
            )
        )
    write_cache_guarded(cache_path, rebuilt, len(rebuilt))
    reread = load_cache(cache_path)
    if len(reread) != response_count:
        raise ValueError(
            "Global cache persistence mismatch after recovery: cache={} responses={}".format(
                len(reread), response_count
            )
        )
    return {
        "response_count": response_count,
        "cache_count": len(reread),
        "recovered_count": recovered,
    }


class GoogleGeocoder:
    def __init__(
        self,
        config: Any,
        output_root: Path,
        cache: Dict[str, Dict[str, str]],
        pause_sec: float,
    ) -> None:
        pool = load_google_key_pool(
            "geocoding", REPO_ROOT / "API.md", allow_general_fallback=True
        )
        self.keys: List[str] = list(pool["active_keys"])
        self.reserve_keys: List[str] = list(pool["reserve_keys"])
        self.alias_map: Dict[str, str] = dict(pool["alias_map"])
        self.pool_source = str(pool["source"])
        self.section_used = str(pool["section_used"])
        self.config = config
        self.output_root = output_root
        self.cache = cache
        self.pause_sec = pause_sec
        self.key_index = 0
        self.disabled = set()
        self.lock = threading.Lock()
        self.alias_request_counts: Dict[str, int] = defaultdict(int)
        self.alias_failure_counts: Dict[str, int] = defaultdict(int)
        self.client = httpx.Client(
            timeout=httpx.Timeout(60.0),
            follow_redirects=True,
            # This Windows workstation reaches Google through its configured
            # system networking path; bypassing environment/system proxy
            # discovery causes deterministic direct-connect timeouts.
            trust_env=True,
            headers={"User-Agent": "AAACDEIM-latin-america-geocoder/1.0"},
        )
        self.boundaries = {
            iso3: prep(load_boundary(country.boundary_path))
            for iso3, country in config.countries.items()
        }

    def close(self) -> None:
        self.client.close()

    def available_keys(self) -> List[str]:
        return [key for key in self.keys if key not in self.disabled]

    def next_key(self) -> str:
        with self.lock:
            keys = self.available_keys()
            if not keys and self.reserve_keys:
                self.keys.extend(self.reserve_keys)
                self.reserve_keys = []
                keys = self.available_keys()
            if not keys:
                raise RuntimeError("No usable Google geocoding keys remain.")
            key = keys[self.key_index % len(keys)]
            self.key_index += 1
            return key

    def geocode(self, candidate: Mapping[str, Any]) -> Dict[str, str]:
        if candidate["candidate_id"] in self.cache:
            return self.cache[candidate["candidate_id"]]
        attempts = max(3, len(self.keys) + len(self.reserve_keys))
        last_error = ""
        for _ in range(attempts):
            key = self.next_key()
            alias = self.alias_map[key]
            with self.lock:
                self.alias_request_counts[alias] += 1
            try:
                response = self.client.get(
                    GEOCODE_URL,
                    params={
                        "address": candidate["query_text"],
                        "components": "country:{}".format(candidate["country_iso2"]),
                        "region": str(candidate["country_iso2"]).lower(),
                        "language": "en",
                        "key": key,
                    },
                )
                response.raise_for_status()
                body = response.json()
            except Exception as exc:
                last_error = "{}: {}".format(type(exc).__name__, normalize_text(exc))
                with self.lock:
                    self.alias_failure_counts[alias] += 1
                continue
            api_status = normalize_text(body.get("status", ""))
            error_message = normalize_text(body.get("error_message", ""))
            if api_status in {"REQUEST_DENIED", "OVER_DAILY_LIMIT"}:
                with self.lock:
                    self.disabled.add(key)
                    self.alias_failure_counts[alias] += 1
                last_error = error_message or api_status
                continue
            if api_status == "OVER_QUERY_LIMIT":
                with self.lock:
                    self.disabled.add(key)
                    self.alias_failure_counts[alias] += 1
                last_error = error_message or api_status
                continue
            result = (body.get("results") or [None])[0]
            response_dir = self.output_root / "responses" / str(candidate["candidate_id"])[:2]
            response_path = response_dir / "{}.json".format(candidate["candidate_id"])
            atomic_write_json(response_path, body)
            if api_status != "OK" or not isinstance(result, Mapping):
                cache_row = {
                    "candidate_id": candidate["candidate_id"],
                    "country_code": candidate["country_code"],
                    "query_text": candidate["query_text"],
                    "status": "zero_results" if api_status == "ZERO_RESULTS" else "api_not_ok",
                    "api_status": api_status,
                    "error_message": error_message,
                    "formatted_address": "",
                    "place_id": "",
                    "location_type": "",
                    "result_types": "",
                    "resolution_acceptable": "",
                    "partial_match": "",
                    "station_lon": "",
                    "station_lat": "",
                    "inside_adm0": "",
                    "key_alias": alias,
                    "response_path": response_path.relative_to(REPO_ROOT).as_posix(),
                    "response_sha256": sha256_file(response_path),
                    "processed_at_utc": utc_now(),
                }
                return cache_row
            geometry = dict(result.get("geometry") or {})
            location = dict(geometry.get("location") or {})
            result_types, resolution_ok = geocode_resolution(result)
            try:
                lon = float(location["lng"])
                lat = float(location["lat"])
            except (KeyError, TypeError, ValueError):
                lon = lat = float("nan")
            cache_row = {
                "candidate_id": candidate["candidate_id"],
                "country_code": candidate["country_code"],
                "query_text": candidate["query_text"],
                "status": "coordinate_received",
                "api_status": api_status,
                "error_message": "",
                "formatted_address": normalize_text(result.get("formatted_address", "")),
                "place_id": normalize_text(result.get("place_id", "")),
                "location_type": normalize_text(geometry.get("location_type", "")),
                "result_types": result_types,
                "resolution_acceptable": str(resolution_ok).lower(),
                "partial_match": str(bool(result.get("partial_match", False))).lower(),
                "station_lon": lon,
                "station_lat": lat,
                "inside_adm0": "",
                "key_alias": alias,
                "response_path": response_path.relative_to(REPO_ROOT).as_posix(),
                "response_sha256": sha256_file(response_path),
                "processed_at_utc": utc_now(),
            }
            return cache_row
        raise RuntimeError(
            "All configured Google geocoding keys failed for candidate {}: {}".format(
                candidate["candidate_id"], last_error
            )
        )


def write_progress(path: Path, payload: Dict[str, Any], started: float) -> None:
    payload["updated_at_utc"] = utc_now()
    payload["elapsed_sec"] = round(time.monotonic() - started, 3)
    processed = int(payload["processed_items"])
    elapsed = max(float(payload["elapsed_sec"]), 0.001)
    payload["rate_per_min"] = round(processed / elapsed * 60.0, 3)
    remaining = int(payload["total_items"]) - processed
    payload["estimated_remaining_sec"] = (
        round(remaining / (processed / elapsed), 1) if processed else None
    )
    atomic_write_json(path, payload)


def materialize(
    config: Any,
    candidates: Sequence[Dict[str, Any]],
    fanout: Sequence[Dict[str, str]],
    cache: Mapping[str, Dict[str, str]],
    overwrite: bool,
    allow_empty_pending_overwrite: bool,
    excluded_sources: Sequence[str] = (),
    pending_files: Sequence[Path] = (),
) -> Dict[str, Any]:
    candidate_map = {row["candidate_id"]: row for row in candidates}
    fanout_by_candidate: Dict[str, List[Dict[str, str]]] = defaultdict(list)
    for row in fanout:
        fanout_by_candidate[row["candidate_id"]].append(row)
    output_by_task: Dict[Tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
    unresolved_by_pending: Dict[str, List[Dict[str, str]]] = defaultdict(list)
    resolved_pending_keys = set()
    rejected_rows: List[Dict[str, Any]] = []
    excluded_source_set = {
        normalize_text(source).lower()
        for source in excluded_sources
        if normalize_text(source)
    }
    for candidate_id, candidate in candidate_map.items():
        result = cache.get(candidate_id)
        fanout_rows = fanout_by_candidate[candidate_id]
        if not result or result.get("status") != "ok":
            if result:
                rejected_rows.append({**candidate, **result})
            continue
        grouped_tasks: Dict[Tuple[str, str], List[Dict[str, str]]] = defaultdict(list)
        for row in fanout_rows:
            grouped_tasks[(row["country_code"], row["station_type"])].append(row)
            resolved_pending_keys.add(
                (
                    row["pending_path"],
                    row["source_name"],
                    row["source_record_id"],
                    row["station_id"],
                )
            )
        for (country_code, station_type), task_rows in grouped_tasks.items():
            original_sources = sorted({row["source_name"] for row in task_rows if row["source_name"]})
            source_names = original_sources + ["google_geocode"]
            record = make_station_record(
                run_id="{}_google_geocode_{}".format(
                    REGION_ROOT.name.lower(), utc_now()[:10]
                ),
                country_name=candidate["country_name"],
                iso3=country_code,
                facility_type=station_type,
                source_id=";".join(source_names),
                source_table="",
                source_url=GEOCODE_URL,
                source_record_id=candidate_id,
                name=candidate["station_name"],
                lon=result["station_lon"],
                lat=result["station_lat"],
                address=candidate["station_address"],
                source_updated_at=result["processed_at_utc"],
                attributes={
                    "coordinate_source": "google_geocode",
                    "original_source_names": original_sources,
                    "original_source_record_ids": sorted(
                        {row["source_record_id"] for row in task_rows if row["source_record_id"]}
                    ),
                    "query_text": result["query_text"],
                    "formatted_address": result["formatted_address"],
                    "place_id": result["place_id"],
                    "location_type": result["location_type"],
                    "result_types": result["result_types"],
                    "resolution_acceptable": result["resolution_acceptable"],
                    "partial_match": result["partial_match"],
                    "key_alias": result["key_alias"],
                    "response_path": result["response_path"],
                    "response_sha256": result["response_sha256"],
                },
            )
            record["station_id"] = "google_{}".format(candidate_id)
            output_by_task[(country_code, station_type)].append(record)

    backups: List[str] = []
    outputs: List[str] = []
    all_tasks = sorted(
        {
            (row["country_code"], row["station_type"])
            for row in fanout
            if row.get("country_code") and row.get("station_type")
        }
    )
    for country_code, station_type in all_tasks:
        rows = output_by_task.get((country_code, station_type), [])
        path = (
            REGION_ROOT
            / country_code
            / station_type
            / "Stations"
            / "stations_{}_{}_google_geocode_standardized.csv".format(
                country_code.lower(), station_type.lower()
            )
        )
        if path.exists():
            backup = backup_generated_file(path, overwrite)
            if backup:
                backups.append(backup.relative_to(REPO_ROOT).as_posix())
        if not rows and not allow_empty_pending_overwrite:
            raise ValueError("Refusing to write an empty geocoded source table: {}".format(path))
        relative = path.relative_to(REPO_ROOT).as_posix()
        for row in rows:
            row["source_station_table"] = relative
        write_csv(path, STANDARD_STATION_FIELDS, rows)
        outputs.append(relative)

    pending_path_texts = {
        row["pending_path"] for row in fanout if row.get("pending_path")
    }
    pending_path_texts.update(
        path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
        for path in pending_files
    )
    for pending_path_text in sorted(pending_path_texts):
        pending_path = REPO_ROOT / pending_path_text
        original_rows = read_csv(pending_path)
        sample = original_rows[0] if original_rows else {}
        country_code = normalize_text(sample.get("country_code", "")).upper()
        station_type = normalize_text(sample.get("station_type", "")).upper()
        existing_source_keys, existing_identities = (
            coordinate_source_keys(pending_path.parent, country_code, station_type)
            if country_code and station_type
            else (set(), set())
        )
        remaining = [
            row
            for row in original_rows
            if not (
                (
                    pending_path_text,
                    normalize_text(row.get("source_name", "")),
                    normalize_text(row.get("source_record_id", "")),
                    normalize_text(row.get("station_id", "")),
                )
                in resolved_pending_keys
                or (
                    normalize_text(row.get("source_name", "")),
                    normalize_text(row.get("source_record_id", "")),
                )
                in existing_source_keys
                or physical_identity(row) in existing_identities
                or normalize_text(row.get("source_name", "")).lower()
                in excluded_source_set
            )
        ]
        if not remaining and original_rows and not allow_empty_pending_overwrite:
            raise ValueError(
                "Pending table would become empty; use --allow-empty-pending-overwrite: {}".format(
                    pending_path
                )
            )
        backup = backup_generated_file(pending_path, overwrite)
        if backup:
            backups.append(backup.relative_to(REPO_ROOT).as_posix())
        write_csv(pending_path, STANDARD_STATION_FIELDS, remaining)
        outputs.append(pending_path_text)
        unresolved_by_pending[pending_path_text] = remaining

    rejected_path = OUTPUT_ROOT / "geocode_failures.csv"
    write_csv(
        rejected_path,
        list(CANDIDATE_FIELDS)
        + [field for field in CACHE_FIELDS if field not in CANDIDATE_FIELDS],
        rejected_rows,
    )
    outputs.append(rejected_path.relative_to(REPO_ROOT).as_posix())
    return {
        "geocoded_source_rows": sum(len(rows) for rows in output_by_task.values()),
        "resolved_unique_candidates": sum(
            1 for candidate_id in candidate_map if cache.get(candidate_id, {}).get("status") == "ok"
        ),
        "unresolved_unique_candidates": sum(
            1 for candidate_id in candidate_map if cache.get(candidate_id, {}).get("status") != "ok"
        ),
        "remaining_pending_rows": sum(len(rows) for rows in unresolved_by_pending.values()),
        "output_files": outputs,
        "backup_files": backups,
    }


def main() -> int:
    global REGION_ROOT, CONFIG_DIR, OUTPUT_ROOT, EXEC_PLAN_PATH
    args = parse_args()
    REGION_ROOT = REPO_ROOT / args.region_group
    CONFIG_DIR = (
        args.config_dir.resolve()
        if args.config_dir
        else REGION_ROOT / "StationAcquisition" / "config"
    )
    OUTPUT_ROOT = (
        args.output_root.resolve()
        if args.output_root
        else REGION_ROOT / "StationAcquisition" / "geocoding"
    )
    EXEC_PLAN_PATH = args.exec_plan_path
    args.output_root = OUTPUT_ROOT
    args.output_root = args.output_root.resolve()
    args.output_root.mkdir(parents=True, exist_ok=True)
    config = load_config(CONFIG_DIR)
    candidates, fanout, manifest_qa = prepare_manifest(config, args.exclude_source)
    candidate_path = args.output_root / "geocode_candidates.csv"
    fanout_path = args.output_root / "geocode_fanout.csv"
    cache_path = args.output_root / "google_geocode_cache.csv"
    progress_path = args.output_root / "geocoding.progress.json"
    qa_path = args.output_root / "geocoding.qa.json"
    for path in (candidate_path, fanout_path):
        if path.exists():
            backup_generated_file(path, args.overwrite)
    write_csv(candidate_path, CANDIDATE_FIELDS, candidates)
    write_csv(fanout_path, FANOUT_FIELDS, fanout)
    cache = load_cache(cache_path)
    cache_rows_on_disk_before = len(cache)
    recovery_candidates = historical_candidate_rows(args.output_root, candidates)
    recovery_fanout = historical_fanout_rows(
        args.output_root, fanout, args.exclude_source
    )
    recovered_cache_rows = recover_cache_from_responses(
        args.output_root, recovery_candidates, config, cache
    )
    resolution_revalidation = revalidate_cache_from_responses(
        args.output_root, recovery_candidates, config, cache
    )
    explicit_exclusions = apply_explicit_geocode_exclusions(
        args.output_root / "geocode_exclusions.csv", cache
    )
    minimum_cache_rows = len(cache)
    uncached = [row for row in candidates if row["candidate_id"] not in cache]
    projected_requests = len(uncached)
    gross_cost_upper_usd = round(projected_requests / 1000.0 * MARGINAL_USD_PER_1000, 2)
    free_cap_remaining_if_unused = max(0, FREE_USAGE_CAP - projected_requests)
    plan_qa: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "{}_station_geocoding_{}".format(
            args.region_group.lower(), utc_now().replace(":", "-")
        ),
        "stage": "station_geocoding",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        **manifest_qa,
        "cached_candidate_count_before_run": len(cache),
        "cache_rows_on_disk_before_recovery": cache_rows_on_disk_before,
        "cache_rows_recovered_from_response_evidence": recovered_cache_rows,
        "cache_resolution_revalidation": resolution_revalidation,
        "explicit_geocode_exclusions": explicit_exclusions,
        "cumulative_materialization_candidate_count": len(recovery_candidates),
        "cumulative_materialization_fanout_count": len(recovery_fanout),
        "projected_new_requests": projected_requests,
        "theoretical_gross_cost_upper_usd_before_free_cap": gross_cost_upper_usd,
        "google_monthly_free_usage_cap_events": FREE_USAGE_CAP,
        "free_cap_remaining_if_billing_account_other_usage_is_zero": free_cap_remaining_if_unused,
        "pricing_note": "2026-07-24 official list: Geocoding free cap 10,000 monthly events; then USD 5 per 1,000 in first paid tier. Actual account-wide usage is unknown.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    if args.mode == "manifest":
        plan_qa.update(
            {
                "status": "completed",
                "mode": "manifest",
                "output_files": [
                    candidate_path.relative_to(REPO_ROOT).as_posix(),
                    fanout_path.relative_to(REPO_ROOT).as_posix(),
                ],
            }
        )
        atomic_write_json(qa_path, plan_qa)
        print(json.dumps(plan_qa, ensure_ascii=False, indent=2))
        return 0

    limit = args.probe_size if args.mode == "probe" else args.max_new_requests
    targets = uncached[:limit]
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": plan_qa["task_id"],
        "stage": "station_geocoding",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": manifest_qa["input_files"],
        "output_files": [],
        "total_items": len(targets),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": len(candidates) - len(targets),
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [cache_path.relative_to(REPO_ROOT).as_posix()],
        "errors_tail": [],
        "message": "{} geocoding started.".format(args.mode),
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    write_progress(progress_path, progress, started)
    if not 1 <= args.concurrency <= 8:
        raise ValueError("--concurrency must be between 1 and 8")
    prior_disabled_aliases = set()
    if qa_path.is_file():
        try:
            prior_payload = json.loads(qa_path.read_text(encoding="utf-8"))
            prior_disabled_aliases = set(prior_payload.get("disabled_key_aliases", []) or [])
        except (OSError, json.JSONDecodeError):
            prior_disabled_aliases = set()
    geocoder = GoogleGeocoder(config, args.output_root, cache, args.request_pause_sec)
    for key, alias in geocoder.alias_map.items():
        if alias in prior_disabled_aliases:
            geocoder.disabled.add(key)
    try:
        last_checkpoint = time.monotonic()

        def record_completion(candidate: Mapping[str, Any], result: Optional[Mapping[str, str]], error: Optional[Exception]) -> None:
            nonlocal last_checkpoint
            try:
                if error is not None:
                    raise error
                if result is not None and result.get("status") == "coordinate_received":
                    try:
                        lon = float(result["station_lon"])
                        lat = float(result["station_lat"])
                        inside = bool(
                            -180 <= lon <= 180
                            and -90 <= lat <= 90
                            and geocoder.boundaries[str(candidate["country_code"])].covers(
                                Point(lon, lat)
                            )
                        )
                    except (KeyError, TypeError, ValueError):
                        inside = False
                    resolution_ok = (
                        normalize_text(result.get("resolution_acceptable", "")).lower()
                        == "true"
                    )
                    result["inside_adm0"] = str(inside).lower()
                    result["status"] = (
                        "rejected_outside_adm0"
                        if not inside
                        else "ok"
                        if resolution_ok
                        else "rejected_low_resolution"
                    )
                if result is not None:
                    cache[str(candidate["candidate_id"])] = dict(result)
                if result is not None and result["status"] == "ok":
                    progress["success_count"] += 1
                else:
                    progress["failure_count"] += 1
            except Exception as exc:
                progress["failure_count"] += 1
                progress["errors_tail"] = (
                    progress["errors_tail"]
                    + [
                        {
                            "candidate_id": candidate["candidate_id"],
                            "error": "{}: {}".format(type(exc).__name__, normalize_text(exc))[:1000],
                        }
                    ]
                )[-10:]
            progress["processed_items"] += 1
            progress["last_processed_id"] = candidate["candidate_id"]
            due_count = progress["processed_items"] % 25 == 0
            due_time = time.monotonic() - last_checkpoint >= 25.0
            if due_count or due_time or progress["processed_items"] == len(targets):
                write_cache_guarded(
                    cache_path,
                    cache,
                    minimum_cache_rows,
                )
                write_progress(progress_path, progress, started)
                last_checkpoint = time.monotonic()

        if args.concurrency == 1:
            for candidate in targets:
                try:
                    result = geocoder.geocode(candidate)
                    record_completion(candidate, result, None)
                except Exception as exc:
                    record_completion(candidate, None, exc)
                time.sleep(args.request_pause_sec)
        else:
            with ThreadPoolExecutor(max_workers=args.concurrency) as executor:
                futures = {
                    executor.submit(geocoder.geocode, candidate): candidate
                    for candidate in targets
                }
                for future in as_completed(futures):
                    candidate = futures[future]
                    try:
                        result = future.result()
                        record_completion(candidate, result, None)
                    except Exception as exc:
                        record_completion(candidate, None, exc)
    finally:
        write_cache_guarded(cache_path, cache, minimum_cache_rows)
        geocoder.close()
    materialized: Dict[str, Any] = {}
    if args.mode == "full":
        materialized = materialize(
            config,
            recovery_candidates,
            recovery_fanout,
            cache,
            args.overwrite,
            args.allow_empty_pending_overwrite,
            args.exclude_source,
            [REPO_ROOT / path for path in manifest_qa["input_files"]],
        )
    progress["status"] = "completed" if not progress["errors_tail"] else "failed"
    progress["message"] = "{} geocoding finished.".format(args.mode)
    progress["output_files"] = [
        candidate_path.relative_to(REPO_ROOT).as_posix(),
        fanout_path.relative_to(REPO_ROOT).as_posix(),
        cache_path.relative_to(REPO_ROOT).as_posix(),
    ] + list(materialized.get("output_files", []))
    write_progress(progress_path, progress, started)
    status_counts: Dict[str, int] = defaultdict(int)
    for row in cache.values():
        status_counts[row.get("status", "")] += 1
    plan_qa.update(
        {
            "status": progress["status"],
            "mode": args.mode,
            "requested_this_run": len(targets),
            "cache_count_after_run": len(cache),
            "cache_status_counts": dict(sorted(status_counts.items())),
            "key_pool_source": geocoder.pool_source,
            "key_pool_section_used": geocoder.section_used,
            "active_key_count": len(geocoder.keys),
            "reserve_key_count_after_run": len(geocoder.reserve_keys),
            "disabled_key_aliases": sorted(geocoder.alias_map[key] for key in geocoder.disabled),
            "key_alias_request_counts": dict(sorted(geocoder.alias_request_counts.items())),
            "key_alias_failure_counts": dict(sorted(geocoder.alias_failure_counts.items())),
            "materialization": materialized,
            "input_files": manifest_qa["input_files"],
            "output_files": progress["output_files"],
            "progress_json": progress_path.relative_to(REPO_ROOT).as_posix(),
        }
    )
    atomic_write_json(qa_path, plan_qa)
    plan_qa["final_cache_persistence_check"] = ensure_global_cache_matches_responses(
        args.output_root, config, candidates, cache_path
    )
    atomic_write_json(qa_path, plan_qa)
    print(
        json.dumps(
            {
                "mode": args.mode,
                "status": plan_qa["status"],
                "unique_candidates": len(candidates),
                "requested_this_run": len(targets),
                "cache_status_counts": plan_qa["cache_status_counts"],
                "disabled_key_aliases": plan_qa["disabled_key_aliases"],
                "materialization": materialized,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if progress["status"] == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
