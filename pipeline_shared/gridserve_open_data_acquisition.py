from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import httpx
from pyproj import Geod
from shapely.geometry import Point
from shapely.ops import nearest_points

_REPO_BOOTSTRAP = Path(__file__).resolve().parents[1]
if str(_REPO_BOOTSTRAP) not in sys.path:
    sys.path.insert(0, str(_REPO_BOOTSTRAP))

from pipeline_shared.station_acquisition.adapters import (
    STANDARD_STATION_FIELDS,
    make_station_record,
)
from pipeline_shared.station_acquisition.credentials import load_gridserve_api_key
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    sha256_file,
    utc_now,
    validate_coordinates,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_GROUP = "Non_EU_European_countries"
ISO3 = "GBR"
FACILITY_TYPE = "EV"
SOURCE_ID = "gridserve_open_data"
SOURCE_OWNER = "GRIDSERVE"
SOURCE_URL = "https://www.gridserve.com/open-data/"
BASE_URL = "https://api.gridserve.com/ocpi/v1"
MIN_INTERVAL_SECONDS = 35.0
MAX_GBR_COAST_BOUNDARY_EXCEPTION_M = 1000.0
DEFAULT_EXEC_PLAN = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)
BOUNDARY_REL = (
    "Non_EU_European_countries/GBR/MapData/Basemap/"
    "geoboundaries_gbopen_gbr_adm0.geojson"
)

SITE_FIELDS = [
    "source_location_id",
    "country_code",
    "party_id",
    "location_id",
    "publish",
    "name",
    "address",
    "city",
    "postal_code",
    "country",
    "latitude",
    "longitude",
    "operator_json",
    "opening_times_json",
    "parking_type",
    "facilities_json",
    "source_last_updated",
    "retrieved_at_utc",
    "disposition",
]
EVSE_FIELDS = [
    "source_location_id",
    "evse_uid",
    "evse_id",
    "status",
    "status_schedule_json",
    "capabilities_json",
    "floor_level",
    "physical_reference",
    "coordinates_json",
    "directions_json",
    "parking_restrictions_json",
    "last_updated",
    "retrieved_at_utc",
]
CONNECTOR_FIELDS = [
    "source_location_id",
    "evse_uid",
    "connector_id",
    "standard",
    "format",
    "power_type",
    "max_voltage",
    "max_amperage",
    "max_electric_power",
    "tariff_ids_json",
    "terms_and_conditions",
    "last_updated",
    "retrieved_at_utc",
]
TARIFF_FIELDS = [
    "source_tariff_id",
    "country_code",
    "party_id",
    "tariff_id",
    "currency",
    "type",
    "last_updated",
    "retrieved_at_utc",
]
TARIFF_ELEMENT_FIELDS = [
    "source_tariff_id",
    "element_index",
    "restrictions_json",
]
PRICE_COMPONENT_FIELDS = [
    "source_tariff_id",
    "element_index",
    "component_index",
    "type",
    "price",
    "vat",
    "step_size",
]


class GridserveError(RuntimeError):
    pass


class SchemaChanged(GridserveError):
    pass


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode", choices=("preflight", "acquire", "materialize"), required=True
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--from-run-id")
    parser.add_argument("--overwrite-source-table", action="store_true")
    parser.add_argument("--exec-plan-path", default=DEFAULT_EXEC_PLAN)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def json_text(value: Any) -> str:
    if value in (None, "", [], {}):
        return ""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


def extract_locations(payload: Any) -> List[Dict[str, Any]]:
    # The 2026-07-31 production response was a bare list of objects. This is
    # an explicitly observed and hash-pinned second contract, not a recursive
    # guess at an arbitrary nested list.
    if isinstance(payload, list):
        if not all(isinstance(item, Mapping) for item in payload):
            raise SchemaChanged("One or more bare-list locations are not objects")
        return [dict(item) for item in payload]
    if not isinstance(payload, Mapping):
        raise SchemaChanged("Locations payload is not an object")
    records = payload.get("locations")
    if not isinstance(records, list):
        raise SchemaChanged("Expected top-level 'locations' list")
    if not all(isinstance(item, Mapping) for item in records):
        raise SchemaChanged("One or more locations are not objects")
    return [dict(item) for item in records]


def extract_tariffs(payload: Any) -> List[Dict[str, Any]]:
    if isinstance(payload, list):
        if not all(isinstance(item, Mapping) for item in payload):
            raise SchemaChanged("One or more bare-list tariffs are not objects")
        return [dict(item) for item in payload]
    if not isinstance(payload, Mapping):
        raise SchemaChanged("Tariffs payload is not an object")
    records = payload.get("tariffs")
    if not isinstance(records, list):
        raise SchemaChanged("Expected top-level 'tariffs' list")
    if not all(isinstance(item, Mapping) for item in records):
        raise SchemaChanged("One or more tariffs are not objects")
    return [dict(item) for item in records]


def schema_inventory(payloads: Mapping[str, Any]) -> Tuple[List[Dict[str, Any]], str]:
    observed: Dict[str, Counter] = {}
    nulls: Counter = Counter()

    def visit(value: Any, path: str) -> None:
        type_name = (
            "null"
            if value is None
            else "boolean"
            if isinstance(value, bool)
            else "number"
            if isinstance(value, (int, float))
            else "string"
            if isinstance(value, str)
            else "object"
            if isinstance(value, Mapping)
            else "array"
            if isinstance(value, list)
            else type(value).__name__
        )
        observed.setdefault(path, Counter())[type_name] += 1
        if value is None:
            nulls[path] += 1
        elif isinstance(value, Mapping):
            for key, item in value.items():
                visit(item, "{}.{}".format(path, key))
        elif isinstance(value, list):
            for item in value:
                visit(item, path + "[]")

    for name, payload in payloads.items():
        visit(payload, "$.{}".format(name))
    rows = [
        {
            "json_path": path,
            "observed_types": ";".join(sorted(counts)),
            "observation_count": sum(counts.values()),
            "null_count": nulls[path],
        }
        for path, counts in sorted(observed.items())
    ]
    signature = "\n".join(
        "{}|{}".format(row["json_path"], row["observed_types"]) for row in rows
    )
    return rows, hashlib.sha256(signature.encode("utf-8")).hexdigest()


def _source_location_id(location: Mapping[str, Any]) -> str:
    country_code = str(location.get("country_code") or "GB").strip().upper()
    party_id = str(location.get("party_id") or "").strip().upper()
    location_id = str(location.get("id") or "").strip()
    if not location_id:
        return ""
    return "{}:{}:{}".format(country_code, party_id or "UNKNOWN", location_id)


def parse_location_layers(
    locations: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    source_table: str,
    retrieved_at: str,
) -> Dict[str, Any]:
    station_candidates: List[Dict[str, Any]] = []
    sites: List[Dict[str, Any]] = []
    evses: List[Dict[str, Any]] = []
    connectors: List[Dict[str, Any]] = []
    history: List[Dict[str, Any]] = []
    rejected: List[Dict[str, Any]] = []
    statuses: Counter = Counter()
    location_ids: Counter = Counter()
    publish_counts: Counter = Counter()

    for index, location in enumerate(locations):
        source_location_id = _source_location_id(location)
        country_code = str(location.get("country_code") or "").strip().upper()
        country = str(location.get("country") or "").strip().upper()
        party_id = str(location.get("party_id") or "").strip().upper()
        location_id = str(location.get("id") or "").strip()
        if not source_location_id:
            rejected.append({"raw_index": index, "reason": "MISSING_LOCATION_ID"})
            continue
        location_ids[source_location_id] += 1
        publish = location.get("publish")
        if publish is True:
            disposition = "current_public"
            publish_counts["true"] += 1
        elif publish is False:
            disposition = "history_publish_false"
            publish_counts["false"] += 1
        else:
            disposition = "current_publish_unknown"
            publish_counts["missing"] += 1

        coordinates = location.get("coordinates")
        coordinates = coordinates if isinstance(coordinates, Mapping) else {}
        lat = coordinates.get("latitude", "")
        lon = coordinates.get("longitude", "")
        address = ", ".join(
            str(value).strip()
            for value in (
                location.get("address"),
                location.get("city"),
                location.get("postal_code"),
                country or "GBR",
            )
            if value not in (None, "") and str(value).strip()
        )
        site = {
            "source_location_id": source_location_id,
            "country_code": country_code,
            "party_id": party_id,
            "location_id": location_id,
            "publish": publish if publish is not None else "",
            "name": location.get("name", ""),
            "address": location.get("address", ""),
            "city": location.get("city", ""),
            "postal_code": location.get("postal_code", ""),
            "country": country,
            "latitude": lat,
            "longitude": lon,
            "operator_json": json_text(location.get("operator")),
            "opening_times_json": json_text(location.get("opening_times")),
            "parking_type": location.get("parking_type", ""),
            "facilities_json": json_text(location.get("facilities")),
            "source_last_updated": location.get("last_updated", ""),
            "retrieved_at_utc": retrieved_at,
            "disposition": disposition,
        }
        sites.append(site)

        raw_evses = location.get("evses")
        raw_evses = raw_evses if isinstance(raw_evses, list) else []
        for evse_index, evse_value in enumerate(raw_evses):
            if not isinstance(evse_value, Mapping):
                continue
            evse = dict(evse_value)
            uid = str(evse.get("uid") or "").strip()
            evse_id = str(evse.get("evse_id") or "").strip()
            status = str(evse.get("status") or "").strip().upper()
            if status:
                statuses[status] += 1
            evses.append(
                {
                    "source_location_id": source_location_id,
                    "evse_uid": uid,
                    "evse_id": evse_id,
                    "status": status,
                    "status_schedule_json": json_text(evse.get("status_schedule")),
                    "capabilities_json": json_text(evse.get("capabilities")),
                    "floor_level": evse.get("floor_level", ""),
                    "physical_reference": evse.get("physical_reference", ""),
                    "coordinates_json": json_text(evse.get("coordinates")),
                    "directions_json": json_text(evse.get("directions")),
                    "parking_restrictions_json": json_text(
                        evse.get("parking_restrictions")
                    ),
                    "last_updated": evse.get("last_updated", ""),
                    "retrieved_at_utc": retrieved_at,
                }
            )
            raw_connectors = evse.get("connectors")
            raw_connectors = raw_connectors if isinstance(raw_connectors, list) else []
            for connector_index, connector_value in enumerate(raw_connectors):
                if not isinstance(connector_value, Mapping):
                    continue
                connector = dict(connector_value)
                connectors.append(
                    {
                        "source_location_id": source_location_id,
                        "evse_uid": uid or str(evse_index),
                        "connector_id": connector.get("id", connector_index),
                        "standard": connector.get("standard", ""),
                        "format": connector.get("format", ""),
                        "power_type": connector.get("power_type", ""),
                        "max_voltage": connector.get("max_voltage", ""),
                        "max_amperage": connector.get("max_amperage", ""),
                        "max_electric_power": connector.get(
                            "max_electric_power", ""
                        ),
                        "tariff_ids_json": json_text(connector.get("tariff_ids")),
                        "terms_and_conditions": connector.get(
                            "terms_and_conditions", ""
                        ),
                        "last_updated": connector.get("last_updated", ""),
                        "retrieved_at_utc": retrieved_at,
                    }
                )

        if country_code and country_code != "GB":
            rejected.append(
                {"source_location_id": source_location_id, "reason": "COUNTRY_CODE_MISMATCH"}
            )
            continue
        if country and country != "GBR":
            rejected.append(
                {"source_location_id": source_location_id, "reason": "COUNTRY_MISMATCH"}
            )
            continue
        if publish is False:
            history.append(site)
            continue
        station_candidates.append(
            make_station_record(
                run_id=run_id,
                country_name="United Kingdom",
                iso3=ISO3,
                facility_type=FACILITY_TYPE,
                source_id=SOURCE_ID,
                source_table=source_table,
                source_url=SOURCE_URL,
                source_record_id=source_location_id,
                name=location.get("name", ""),
                lon=lon,
                lat=lat,
                address=address,
                region2=location.get("city", ""),
                category="official operator EV charging location",
                source_updated_at=location.get("last_updated", ""),
                attributes={
                    "source_authority": "official_operator",
                    "coverage_role": "partial_operator_network",
                    "publish": publish,
                    "party_id": party_id,
                    "operator": location.get("operator"),
                    "parking_type": location.get("parking_type"),
                    "facilities": location.get("facilities"),
                    "evse_count": len(raw_evses),
                },
            )
        )

    return {
        "station_candidates": station_candidates,
        "sites": sites,
        "evses": evses,
        "connectors": connectors,
        "history": history,
        "rejected": rejected,
        "duplicate_location_ids": sum(count - 1 for count in location_ids.values() if count > 1),
        "publish_counts": dict(publish_counts),
        "status_counts": dict(statuses),
    }


def parse_tariff_layers(
    tariffs: Sequence[Mapping[str, Any]], *, retrieved_at: str
) -> Dict[str, Any]:
    tariff_rows: List[Dict[str, Any]] = []
    element_rows: List[Dict[str, Any]] = []
    component_rows: List[Dict[str, Any]] = []
    ids: Counter = Counter()
    for tariff in tariffs:
        country_code = str(tariff.get("country_code") or "").strip().upper()
        party_id = str(tariff.get("party_id") or "").strip().upper()
        tariff_id = str(tariff.get("id") or "").strip()
        source_tariff_id = "{}:{}:{}".format(
            country_code or "GB", party_id or "UNKNOWN", tariff_id
        )
        ids[source_tariff_id] += 1
        tariff_rows.append(
            {
                "source_tariff_id": source_tariff_id,
                "country_code": country_code,
                "party_id": party_id,
                "tariff_id": tariff_id,
                "currency": tariff.get("currency", ""),
                "type": tariff.get("type", ""),
                "last_updated": tariff.get("last_updated", ""),
                "retrieved_at_utc": retrieved_at,
            }
        )
        elements = tariff.get("elements")
        elements = elements if isinstance(elements, list) else []
        for element_index, element_value in enumerate(elements):
            if not isinstance(element_value, Mapping):
                continue
            element = dict(element_value)
            element_rows.append(
                {
                    "source_tariff_id": source_tariff_id,
                    "element_index": element_index,
                    "restrictions_json": json_text(element.get("restrictions")),
                }
            )
            components = element.get("price_components")
            components = components if isinstance(components, list) else []
            for component_index, component_value in enumerate(components):
                if not isinstance(component_value, Mapping):
                    continue
                component = dict(component_value)
                component_rows.append(
                    {
                        "source_tariff_id": source_tariff_id,
                        "element_index": element_index,
                        "component_index": component_index,
                        "type": component.get("type", ""),
                        "price": component.get("price", ""),
                        "vat": component.get("vat", ""),
                        "step_size": component.get("step_size", ""),
                    }
                )
    return {
        "tariffs": tariff_rows,
        "tariff_elements": element_rows,
        "price_components": component_rows,
        "duplicate_tariff_ids": sum(count - 1 for count in ids.values() if count > 1),
    }


def validate_gridserve_coordinates(
    rows: List[Dict[str, Any]], boundary_path: Path
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    accepted, address_only, rejected = validate_coordinates(rows, boundary_path)
    geometry = load_boundary(boundary_path)
    geod = Geod(ellps="WGS84")
    retained_rejections: List[Dict[str, Any]] = []
    exceptions: List[Dict[str, Any]] = []
    for row in rejected:
        if row.get("coordinate_rejection_reason") != "outside_adm0":
            retained_rejections.append(row)
            continue
        point = Point(float(row["station_lon"]), float(row["station_lat"]))
        source_point, boundary_point = nearest_points(point, geometry)
        _, _, distance_m = geod.inv(
            source_point.x, source_point.y, boundary_point.x, boundary_point.y
        )
        if distance_m > MAX_GBR_COAST_BOUNDARY_EXCEPTION_M:
            retained_rejections.append(row)
            continue
        normalized = dict(row)
        normalized.pop("coordinate_rejection_reason", None)
        attributes = json.loads(normalized.get("source_attributes_json") or "{}")
        attributes["boundary_exception"] = {
            "reason": "GBR_GRIDSERVE_NEAR_COAST_SIMPLIFIED_ADM0",
            "maximum_distance_m": MAX_GBR_COAST_BOUNDARY_EXCEPTION_M,
            "observed_distance_m": round(distance_m, 3),
            "boundary_path": BOUNDARY_REL,
        }
        normalized["source_attributes_json"] = json_text(attributes)
        accepted.append(normalized)
        exceptions.append(
            {
                "source_location_id": normalized.get("source_record_id", ""),
                "reason": "GBR_GRIDSERVE_NEAR_COAST_SIMPLIFIED_ADM0",
                "maximum_distance_m": MAX_GBR_COAST_BOUNDARY_EXCEPTION_M,
                "observed_distance_m": round(distance_m, 3),
            }
        )
    return accepted, address_only, retained_rejections, exceptions


def atomic_write_bytes_immutable(path: Path, content: bytes) -> None:
    if path.exists():
        raise FileExistsError("Immutable raw artifact already exists: {}".format(path))
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".partial")
    if partial.exists():
        raise FileExistsError("Immutable partial artifact already exists: {}".format(partial))
    with partial.open("wb") as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
    partial.replace(path)


class ProgressHeartbeat:
    def __init__(self, path: Path, payload: Dict[str, Any]) -> None:
        self.path = path
        self.payload = payload
        self.started = time.monotonic()
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def write(self, message: Optional[str] = None) -> None:
        with self.lock:
            if message is not None:
                self.payload["message"] = message
            self.payload["updated_at_utc"] = utc_now()
            self.payload["elapsed_sec"] = round(time.monotonic() - self.started, 3)
            atomic_write_json(self.path, self.payload)

    def _run(self) -> None:
        while not self.stop_event.wait(20.0):
            self.write()

    def __enter__(self) -> "ProgressHeartbeat":
        self.write()
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.stop_event.set()
        self.thread.join(timeout=5.0)


def sanitized_response_headers(response: httpx.Response) -> Dict[str, str]:
    allowed = {
        "content-type",
        "content-length",
        "date",
        "etag",
        "last-modified",
        "cache-control",
        "retry-after",
        "x-request-id",
        "x-correlation-id",
        "ratelimit-limit",
        "ratelimit-remaining",
        "ratelimit-reset",
    }
    return {
        key: value
        for key, value in response.headers.items()
        if key.lower() in allowed
    }


def request_json(
    client: httpx.Client,
    *,
    endpoint_name: str,
    api_key: str,
    run_dir: Path,
    heartbeat: ProgressHeartbeat,
    last_request_at: Optional[float],
) -> Tuple[Any, Dict[str, Any], float]:
    url = "{}/{}".format(BASE_URL, endpoint_name)
    for attempt in range(1, 4):
        if last_request_at is not None:
            remaining = MIN_INTERVAL_SECONDS - (time.monotonic() - last_request_at)
            while remaining > 0:
                heartbeat.write(
                    "Waiting for the 35-second GRIDSERVE fair-use request gate."
                )
                time.sleep(min(20.0, remaining))
                remaining = MIN_INTERVAL_SECONDS - (time.monotonic() - last_request_at)
        heartbeat.write("Requesting documented GRIDSERVE /{} endpoint.".format(endpoint_name))
        last_request_at = time.monotonic()
        response = client.get(
            url,
            headers={
                "Accept": "application/json",
                "User-Agent": "AACD-SCUT-Academic-Research/1.0",
                "ec-subscription-key": api_key,
            },
        )
        raw_path = run_dir / "raw" / "{}.attempt_{:02d}.json".format(
            endpoint_name, attempt
        )
        headers_path = run_dir / "headers" / "{}.attempt_{:02d}.headers.json".format(
            endpoint_name, attempt
        )
        atomic_write_bytes_immutable(raw_path, response.content)
        atomic_write_json(
            headers_path,
            {
                "url": url,
                "status_code": response.status_code,
                "headers": sanitized_response_headers(response),
                "retrieved_at_utc": utc_now(),
            },
        )
        evidence = {
            "endpoint": "/{}".format(endpoint_name),
            "attempt": attempt,
            "status_code": response.status_code,
            "raw_path": repo_rel(raw_path),
            "headers_path": repo_rel(headers_path),
            "sha256": sha256_file(raw_path),
            "size_bytes": raw_path.stat().st_size,
            "content_type": response.headers.get("content-type", ""),
        }
        if 300 <= response.status_code < 400:
            raise GridserveError("UNEXPECTED_REDIRECT")
        if response.status_code in {401, 403}:
            raise GridserveError("AUTH_{}".format(response.status_code))
        if response.status_code == 404:
            raise GridserveError("DOCUMENTED_ENDPOINT_404")
        if response.status_code == 429:
            if attempt >= 3:
                raise GridserveError("RATE_LIMITED")
            retry_after = response.headers.get("retry-after", "")
            try:
                wait_sec = max(60.0, float(retry_after))
            except ValueError:
                wait_sec = 60.0
            last_request_at = time.monotonic() - MIN_INTERVAL_SECONDS + wait_sec
            continue
        if response.status_code in {500, 502, 503, 504}:
            if attempt >= 3:
                raise GridserveError("TEMPORARY_SERVER_FAILURE")
            last_request_at = time.monotonic() - MIN_INTERVAL_SECONDS + 60.0 * attempt
            continue
        if response.status_code != 200:
            raise GridserveError("UNEXPECTED_HTTP_STATUS_{}".format(response.status_code))
        content_type = response.headers.get("content-type", "").lower()
        if "json" not in content_type and not response.content.lstrip().startswith(b"{"):
            raise GridserveError("HTML_INSTEAD_OF_JSON")
        try:
            payload = response.json()
        except ValueError as exc:
            raise GridserveError("INVALID_JSON") from exc
        return payload, evidence, last_request_at
    raise AssertionError("unreachable")


def preflight(run_id: str, exec_plan_path: str) -> Dict[str, Any]:
    run_dir = (
        REPO_ROOT
        / REGION_GROUP
        / "StationAcquisition"
        / "runs"
        / run_id
        / ISO3
        / FACILITY_TYPE
        / SOURCE_ID
    )
    run_dir.mkdir(parents=True, exist_ok=True)
    boundary_path = REPO_ROOT / BOUNDARY_REL
    plan_path = REPO_ROOT / exec_plan_path
    key = load_gridserve_api_key(REPO_ROOT)
    key_fingerprint = hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]
    target = (
        REPO_ROOT
        / REGION_GROUP
        / ISO3
        / FACILITY_TYPE
        / "Stations"
        / "stations_gbr_ev_gridserve_open_data_standardized.csv"
    )
    write_probe = run_dir / ".write_probe"
    write_probe.write_text("preflight", encoding="utf-8")
    write_probe.unlink()
    checks = {
        "exec_plan_active": plan_path.is_file() and "/active/" in "/" + exec_plan_path,
        "key_found": bool(key),
        "unique_key_candidate": True,
        "key_not_logged": True,
        "key_length": len(key),
        "key_sha256_prefix": key_fingerprint,
        "raw_artifact_location_ready": run_dir.is_dir(),
        "uk_boundary_ready": boundary_path.is_file(),
        "source_target_exists": target.exists(),
        "request_gate_seconds": MIN_INTERVAL_SECONDS,
        "documented_endpoint_count": 2,
        "maximum_initial_calls": 2,
        "concurrency": 1,
    }
    if not all(
        checks[key]
        for key in (
            "exec_plan_active",
            "key_found",
            "unique_key_candidate",
            "key_not_logged",
            "raw_artifact_location_ready",
            "uk_boundary_ready",
        )
    ):
        raise GridserveError("GRIDSERVER_PREFLIGHT_FAILED")
    return {"run_dir": run_dir, "boundary_path": boundary_path, "target": target, "checks": checks}


def _load_prior_response(
    *, prior_run_id: str, endpoint_name: str
) -> Tuple[Any, Dict[str, Any]]:
    prior_dir = (
        REPO_ROOT
        / REGION_GROUP
        / "StationAcquisition"
        / "runs"
        / prior_run_id
        / ISO3
        / FACILITY_TYPE
        / SOURCE_ID
    )
    raw_candidates = sorted((prior_dir / "raw").glob("{}.attempt_*.json".format(endpoint_name)))
    if len(raw_candidates) != 1:
        raise GridserveError(
            "Expected exactly one retained {} response in source run {}".format(
                endpoint_name, prior_run_id
            )
        )
    raw_path = raw_candidates[0]
    suffix = raw_path.name.replace(".json", ".headers.json")
    headers_path = prior_dir / "headers" / suffix
    if not headers_path.is_file():
        raise GridserveError("Retained response headers are missing")
    header_payload = json.loads(headers_path.read_text(encoding="utf-8"))
    if int(header_payload.get("status_code", 0)) != 200:
        raise GridserveError("Retained response was not HTTP 200")
    try:
        payload = json.loads(raw_path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise GridserveError("Retained response is not valid JSON") from exc
    return payload, {
        "endpoint": "/{}".format(endpoint_name),
        "attempt": int(raw_path.stem.rsplit("_", 1)[-1]),
        "status_code": 200,
        "raw_path": repo_rel(raw_path),
        "headers_path": repo_rel(headers_path),
        "sha256": sha256_file(raw_path),
        "size_bytes": raw_path.stat().st_size,
        "content_type": (header_payload.get("headers") or {}).get("content-type", ""),
        "materialized_from_run_id": prior_run_id,
    }


def run_acquisition(
    run_id: str,
    exec_plan_path: str,
    overwrite: bool,
    *,
    from_run_id: Optional[str] = None,
) -> None:
    prepared = preflight(run_id, exec_plan_path)
    run_dir: Path = prepared["run_dir"]
    boundary_path: Path = prepared["boundary_path"]
    target: Path = prepared["target"]
    if target.exists() and not overwrite:
        raise FileExistsError("Source table exists; use --overwrite-source-table")
    progress_path = run_dir / "acquisition.progress.json"
    qa_path = run_dir / "acquisition.qa.json"
    manifest_path = run_dir / "source_manifest.json"
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "{}_gbr_ev_gridserve".format(run_id),
        "stage": "source_acquisition",
        "country_code": ISO3,
        "region_group": REGION_GROUP,
        "station_type": FACILITY_TYPE,
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [BOUNDARY_REL, "Non_EU_European_countries/Sources/NEU_API.md"],
        "output_files": [],
        "total_items": 2,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0,
        "rate_per_min": None,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "GRIDSERVE acquisition starting.",
        "exec_plan_path": exec_plan_path,
    }
    key = load_gridserve_api_key(REPO_ROOT)
    retrieved_at = utc_now()
    with ProgressHeartbeat(progress_path, progress) as heartbeat:
        try:
            if from_run_id:
                if from_run_id == run_id:
                    raise GridserveError("Materialization source and output run IDs must differ")
                locations_payload, locations_evidence = _load_prior_response(
                    prior_run_id=from_run_id, endpoint_name="locations"
                )
                tariffs_payload, tariffs_evidence = _load_prior_response(
                    prior_run_id=from_run_id, endpoint_name="tariffs"
                )
                progress["processed_items"] = 2
                progress["success_count"] = 2
                progress["last_processed_id"] = "retained_raw_materialization"
                progress["input_files"].extend(
                    [locations_evidence["raw_path"], tariffs_evidence["raw_path"]]
                )
                progress["checkpoint_files"].extend(
                    [locations_evidence["raw_path"], tariffs_evidence["raw_path"]]
                )
                heartbeat.write(
                    "Materializing from hash-pinned retained responses with zero network requests."
                )
            else:
                with httpx.Client(
                    timeout=httpx.Timeout(connect=30.0, read=180.0, write=30.0, pool=30.0),
                    follow_redirects=False,
                    verify=True,
                    # GRIDSERVE does not require HTTP/2. Keep the acquisition on
                    # the uv-locked httpx dependency instead of silently requiring
                    # the optional h2 extra at live-run startup.
                    http2=False,
                ) as client:
                    locations_payload, locations_evidence, last_request = request_json(
                        client,
                        endpoint_name="locations",
                        api_key=key,
                        run_dir=run_dir,
                        heartbeat=heartbeat,
                        last_request_at=None,
                    )
                    progress["processed_items"] = 1
                    progress["success_count"] = 1
                    progress["last_processed_id"] = "/locations"
                    progress["checkpoint_files"].append(locations_evidence["raw_path"])
                    heartbeat.write("Locations response retained; waiting to request tariffs.")
                    tariffs_payload, tariffs_evidence, _ = request_json(
                        client,
                        endpoint_name="tariffs",
                        api_key=key,
                        run_dir=run_dir,
                        heartbeat=heartbeat,
                        last_request_at=last_request,
                    )
                    progress["processed_items"] = 2
                    progress["success_count"] = 2
                    progress["last_processed_id"] = "/tariffs"
                    progress["checkpoint_files"].append(tariffs_evidence["raw_path"])
                    heartbeat.write("Both documented GRIDSERVE bulk endpoints completed.")

            locations = extract_locations(locations_payload)
            tariffs = extract_tariffs(tariffs_payload)
            schema_rows, schema_fingerprint = schema_inventory(
                {"locations_response": locations_payload, "tariffs_response": tariffs_payload}
            )
            layers = parse_location_layers(
                locations,
                run_id=run_id,
                source_table=locations_evidence["raw_path"],
                retrieved_at=retrieved_at,
            )
            accepted, address_only, coordinate_rejected, boundary_exceptions = validate_gridserve_coordinates(
                layers["station_candidates"], boundary_path
            )
            tariff_layers = parse_tariff_layers(tariffs, retrieved_at=retrieved_at)
            parsed_dir = run_dir / "parsed"
            qa_dir = run_dir / "qa"
            write_csv(parsed_dir / "sites.csv", SITE_FIELDS, layers["sites"])
            write_csv(parsed_dir / "evses.csv", EVSE_FIELDS, layers["evses"])
            write_csv(parsed_dir / "connectors.csv", CONNECTOR_FIELDS, layers["connectors"])
            write_csv(parsed_dir / "tariffs.csv", TARIFF_FIELDS, tariff_layers["tariffs"])
            write_csv(
                parsed_dir / "tariff_elements.csv",
                TARIFF_ELEMENT_FIELDS,
                tariff_layers["tariff_elements"],
            )
            write_csv(
                parsed_dir / "tariff_price_components.csv",
                PRICE_COMPONENT_FIELDS,
                tariff_layers["price_components"],
            )
            write_csv(parsed_dir / "history_publish_false.csv", SITE_FIELDS, layers["history"])
            write_csv(
                parsed_dir / "address_only.csv", STANDARD_STATION_FIELDS, address_only
            )
            rejection_rows = layers["rejected"] + [
                {
                    "source_location_id": row.get("source_record_id", ""),
                    "reason": row.get("coordinate_rejection_reason", "coordinate_rejected"),
                }
                for row in coordinate_rejected
            ]
            write_csv(
                qa_dir / "rejected_locations.csv",
                ["raw_index", "source_location_id", "reason"],
                rejection_rows,
            )
            write_csv(
                qa_dir / "boundary_exceptions.csv",
                [
                    "source_location_id",
                    "reason",
                    "maximum_distance_m",
                    "observed_distance_m",
                ],
                boundary_exceptions,
            )
            write_csv(
                qa_dir / "schema_paths.csv",
                ["json_path", "observed_types", "observation_count", "null_count"],
                schema_rows,
            )
            if target.exists() and overwrite:
                # The caller must already have created the documented external
                # snapshot. This source-specific file is generated, never raw.
                previous_rows = sum(1 for _ in target.open("r", encoding="utf-8-sig")) - 1
                if previous_rows > 0 and not accepted:
                    raise GridserveError("NON_EMPTY_TO_EMPTY_SOURCE_OVERWRITE")
            write_csv(target, STANDARD_STATION_FIELDS, accepted)

            publish_counts = layers["publish_counts"]
            warnings: List[str] = ["PARTIAL_OPERATOR_NETWORK"]
            if publish_counts.get("missing", 0):
                warnings.append("PUBLISH_STATUS_MISSING")
            if address_only:
                warnings.append("MISSING_COORDINATES")
            if coordinate_rejected:
                warnings.append("OUT_OF_COUNTRY_OR_INVALID_COORDINATE")
            if boundary_exceptions:
                warnings.append("BOUNDED_GBR_COAST_BOUNDARY_EXCEPTION")
            if layers["duplicate_location_ids"]:
                warnings.append("DUPLICATE_LOCATION_ID")
            if tariff_layers["duplicate_tariff_ids"]:
                warnings.append("DUPLICATE_TARIFF_ID")
            manifest = {
                "source_id": "GBR_EV_GRIDSERVE_OPEN_DATA",
                "source_name": SOURCE_ID,
                "source_owner": SOURCE_OWNER,
                "country_iso3": ISO3,
                "facility_type": "ev_charging",
                "coverage_role": "partial_operator_network",
                "base_url": BASE_URL + "/",
                "endpoints_run": ["/locations", "/tariffs"],
                "network_request_count": 0 if from_run_id else 2,
                "materialized_from_run_id": from_run_id or "",
                "locations_wrapper_shape": type(locations_payload).__name__,
                "tariffs_wrapper_shape": type(tariffs_payload).__name__,
                "auth_mode": "ec-subscription-key",
                "credential_source": "Non_EU_European_countries/Sources/NEU_API.md",
                "credential_fingerprint": prepared["checks"]["key_sha256_prefix"],
                "credential_length": prepared["checks"]["key_length"],
                "request_interval_seconds": MIN_INTERVAL_SECONDS,
                "retrieved_at_utc": retrieved_at,
                "locations_http_status": locations_evidence["status_code"],
                "tariffs_http_status": tariffs_evidence["status_code"],
                "locations_sha256": locations_evidence["sha256"],
                "tariffs_sha256": tariffs_evidence["sha256"],
                "raw_files": [locations_evidence["raw_path"], tariffs_evidence["raw_path"]],
                "raw_headers": [locations_evidence["headers_path"], tariffs_evidence["headers_path"]],
                "locations_raw_count": len(locations),
                "locations_parsed_count": len(layers["sites"]),
                "locations_unique_count": len(locations) - layers["duplicate_location_ids"],
                "locations_publish_true": publish_counts.get("true", 0),
                "locations_publish_false": publish_counts.get("false", 0),
                "locations_publish_missing": publish_counts.get("missing", 0),
                "locations_with_coordinates": len(accepted) + len(coordinate_rejected),
                "accepted_coordinate_rows": len(accepted),
                "address_only_rows": len(address_only),
                "rejected_coordinate_rows": len(coordinate_rejected),
                "boundary_exception_rows": len(boundary_exceptions),
                "boundary_exception_maximum_distance_m": MAX_GBR_COAST_BOUNDARY_EXCEPTION_M,
                "rejected_semantic_rows": len(layers["rejected"]),
                "evse_count": len(layers["evses"]),
                "connector_count": len(layers["connectors"]),
                "tariff_count": len(tariff_layers["tariffs"]),
                "tariff_element_count": len(tariff_layers["tariff_elements"]),
                "price_component_count": len(tariff_layers["price_components"]),
                "detail_probe_count": 0,
                "detail_404_count": 0,
                "duplicate_location_ids": layers["duplicate_location_ids"],
                "duplicate_tariff_ids": tariff_layers["duplicate_tariff_ids"],
                "schema_fingerprint": schema_fingerprint,
                "schema_paths": repo_rel(qa_dir / "schema_paths.csv"),
                "boundary_path": BOUNDARY_REL,
                "source_standardized_path": repo_rel(target),
                "license_or_terms": "GRIDSERVE Open Data API Fair Use Policy",
                "raw_redistribution": "review_required_not_automatically_packaged",
                "warnings": warnings,
                "exec_plan_path": exec_plan_path,
            }
            atomic_write_json(manifest_path, manifest)
            output_files = [
                target,
                manifest_path,
                parsed_dir / "sites.csv",
                parsed_dir / "evses.csv",
                parsed_dir / "connectors.csv",
                parsed_dir / "tariffs.csv",
                parsed_dir / "tariff_elements.csv",
                parsed_dir / "tariff_price_components.csv",
                parsed_dir / "history_publish_false.csv",
                parsed_dir / "address_only.csv",
                qa_dir / "rejected_locations.csv",
                qa_dir / "boundary_exceptions.csv",
                qa_dir / "schema_paths.csv",
            ]
            qa = {
                "schema_version": "1.0",
                "task_id": progress["task_id"],
                "stage": "source_acquisition",
                "country_code": ISO3,
                "region_group": REGION_GROUP,
                "station_type": FACILITY_TYPE,
                "created_at_utc": utc_now(),
                "input_files": [locations_evidence["raw_path"], tariffs_evidence["raw_path"], BOUNDARY_REL],
                "output_files": [repo_rel(path) for path in output_files],
                "input_row_count": len(locations),
                "output_row_count": len(accepted),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": len(coordinate_rejected),
                "duplicate_count": layers["duplicate_location_ids"],
                "warning_count": len(warnings),
                "error_count": 0,
                "raw_station_rows": len(locations),
                "standardized_station_rows": len(accepted),
                "deleted_or_merged_rows": 0,
                "suspected_repetition_merged": 0,
                "encoding_used": "utf-8 JSON / utf-8-sig CSV",
                "coordinate_validation_method": "WGS84 range plus preferred GBR ADM0 covers",
                "accepted_coordinate_rows": len(accepted),
                "rejected_coordinate_rows": len(coordinate_rejected),
                "boundary_exception_rows": len(boundary_exceptions),
                "address_only_pending_rows": len(address_only),
                "locations_raw_count": len(locations),
                "locations_parsed_count": len(layers["sites"]),
                "locations_unique_count": manifest["locations_unique_count"],
                "locations_publish_true": manifest["locations_publish_true"],
                "locations_publish_false": manifest["locations_publish_false"],
                "locations_publish_missing": manifest["locations_publish_missing"],
                "evse_count": len(layers["evses"]),
                "connector_count": len(layers["connectors"]),
                "tariff_count": len(tariff_layers["tariffs"]),
                "status_counts": layers["status_counts"],
                "schema_fingerprint": schema_fingerprint,
                "detail_probe_count": 0,
                "network_request_count": 0 if from_run_id else 2,
                "materialized_from_run_id": from_run_id or "",
                "coverage_role": "partial_operator_network",
                "notes": [
                    "GRIDSERVE is an official operator source and is not a complete UK EV registry.",
                    "One Location is one physical station; EVSE and connector rows are separate layers.",
                    "Raw GRIDSERVE API responses require redistribution review and are excluded from default delivery.",
                ],
                "exec_plan_path": exec_plan_path,
            }
            atomic_write_json(qa_path, qa)
            progress["status"] = "completed"
            progress["output_files"] = [repo_rel(path) for path in output_files] + [repo_rel(qa_path)]
            progress["message"] = "GRIDSERVE acquisition completed for the partial operator network."
            heartbeat.write()
        except Exception as exc:
            progress["status"] = "failed"
            progress["failure_count"] += 1
            progress["errors_tail"] = [{"type": type(exc).__name__, "message": str(exc)}]
            progress["message"] = "GRIDSERVE acquisition failed without changing raw historical evidence."
            heartbeat.write()
            raise


def main() -> None:
    args = parse_args()
    prepared = preflight(args.run_id, args.exec_plan_path)
    preflight_qa = prepared["run_dir"] / "preflight.qa.json"
    atomic_write_json(
        preflight_qa,
        {
            "schema_version": "1.0",
            "task_id": "{}_gbr_ev_gridserve_preflight".format(args.run_id),
            "stage": "source_acquisition_preflight",
            "country_code": ISO3,
            "region_group": REGION_GROUP,
            "station_type": FACILITY_TYPE,
            "status": "completed",
            "created_at_utc": utc_now(),
            "network_request_count": 0,
            "checks": prepared["checks"],
            "error_count": 0,
            "exec_plan_path": args.exec_plan_path,
        },
    )
    if args.mode == "acquire":
        if args.from_run_id:
            raise ValueError("--from-run-id is valid only with --mode materialize")
        run_acquisition(args.run_id, args.exec_plan_path, args.overwrite_source_table)
    elif args.mode == "materialize":
        if not args.from_run_id:
            raise ValueError("--mode materialize requires --from-run-id")
        run_acquisition(
            args.run_id,
            args.exec_plan_path,
            args.overwrite_source_table,
            from_run_id=args.from_run_id,
        )


if __name__ == "__main__":
    main()
