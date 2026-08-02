from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import httpx

from pipeline_shared.station_acquisition.credentials import load_nobil_api_key
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    sanitize_url,
    sha256_file,
    utc_now,
    validate_coordinates,
    write_csv,
)


SEARCH_URL = "https://nobil.no/api/server/search.php"
DATADUMP_URL = "https://nobil.no/api/server/datadump.php"
ATTRIBUTE_URL = "https://nobil.no/admin/attributes.php"
SOURCE_URL = "https://info.nobil.no/api"
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
COUNTRY_CONFIG = {
    "SWE": {
        "region_group": "EU",
        "country_name": "Sweden",
        "boundary": "EU/SWE/MapData/Basemap/geoboundaries_gbopen_swe_adm0.geojson",
    },
    "NOR": {
        "region_group": "Non_EU_European_countries",
        "country_name": "Norway",
        "boundary": (
            "Non_EU_European_countries/NOR/MapData/Basemap/"
            "geoboundaries_gbopen_nor_adm0.geojson"
        ),
    },
}
STATION_FIELDS = [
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
POSITION_RE = re.compile(
    r"^\(\s*([-+]?\d+(?:\.\d+)?)\s*,\s*([-+]?\d+(?:\.\d+)?)\s*\)$"
)
PERSONAL_FIELD_RE = re.compile(
    r"(?i)(?:created_by|updated_by|contact_info|user_comment)"
)


def parse_position(value: Any) -> Optional[Tuple[float, float]]:
    """Return longitude, latitude for the two documented NOBIL shapes."""
    if isinstance(value, Mapping):
        lon = value.get("lon", value.get("lng", value.get("longitude")))
        lat = value.get("lat", value.get("latitude"))
        try:
            return float(lon), float(lat)
        except (TypeError, ValueError):
            return None
    if isinstance(value, str):
        match = POSITION_RE.match(value.strip())
        if match:
            return float(match.group(2)), float(match.group(1))
    return None


def _first(mapping: Mapping[str, Any], *names: str) -> Any:
    folded = {str(key).casefold(): value for key, value in mapping.items()}
    for name in names:
        value = folded.get(name.casefold())
        if value not in (None, ""):
            return value
    return ""


def _as_bool(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if value in (1, "1"):
        return True
    if value in (0, "0"):
        return False
    text = str(value).strip().casefold()
    if text in {"true", "yes", "active"}:
        return True
    if text in {"false", "no", "inactive", "removed"}:
        return False
    return None


def _station_wrapper(payload: Any) -> Tuple[Mapping[str, Any], List[Mapping[str, Any]]]:
    wrappers: List[Mapping[str, Any]]
    if isinstance(payload, list):
        wrappers = [item for item in payload if isinstance(item, Mapping)]
    elif isinstance(payload, Mapping):
        wrappers = [payload]
    else:
        raise ValueError("NOBIL top-level JSON must be a list or object")
    for wrapper in wrappers:
        stations = _first(wrapper, "chargerstations", "chargerStations")
        if isinstance(stations, list):
            return wrapper, [item for item in stations if isinstance(item, Mapping)]
    if len(wrappers) == 1 and any(
        key.casefold() in {"csmd", "attr"} for key in wrappers[0]
    ):
        return {}, wrappers
    raise ValueError("NOBIL JSON has no chargerstations list")


def _safe_metadata(csmd: Mapping[str, Any]) -> Dict[str, Any]:
    allowed = {
        "id",
        "International_id",
        "Land_code",
        "Active",
        "Station_status",
        "Number_charging_points",
        "Available_charging_points",
        "Created",
        "Updated",
        "Owner",
        "Description_of_location",
    }
    return {
        key: value
        for key, value in csmd.items()
        if key in allowed and not PERSONAL_FIELD_RE.search(str(key))
    }


def _address(csmd: Mapping[str, Any]) -> str:
    street = str(_first(csmd, "Street", "Address", "AddressLine1")).strip()
    house = str(_first(csmd, "House_number", "HouseNumber")).strip()
    postcode = str(_first(csmd, "Zipcode", "Postcode", "Postal_code")).strip()
    city = str(_first(csmd, "City", "Town")).strip()
    parts = []
    street_house = " ".join(part for part in (street, house) if part)
    if street_house:
        parts.append(street_house)
    parts.extend(part for part in (postcode, city) if part)
    return ", ".join(dict.fromkeys(parts))


def _flatten_attributes(
    station_id: str, attr_value: Any
) -> Iterable[Dict[str, Any]]:
    def visit(value: Any, path: str, group_id: str) -> Iterable[Dict[str, Any]]:
        if isinstance(value, list):
            for index, item in enumerate(value):
                yield from visit(item, "{}[{}]".format(path, index), str(index))
        elif isinstance(value, Mapping):
            lowered = {str(key).casefold(): val for key, val in value.items()}
            if "attrtypeid" in lowered or "attrname" in lowered:
                raw_value = {
                    key: val
                    for key, val in value.items()
                    if not PERSONAL_FIELD_RE.search(str(key))
                }
                yield {
                    "source_record_id": station_id,
                    "scope": "connector_or_point" if path else "station",
                    "point_group_id": group_id,
                    "attrtypeid": lowered.get("attrtypeid", ""),
                    "attrname": lowered.get("attrname", ""),
                    "attrvalid": lowered.get("attrvalid", ""),
                    "translated_value": lowered.get("trans", ""),
                    "raw_value": json.dumps(
                        raw_value, ensure_ascii=False, separators=(",", ":")
                    ),
                }
            else:
                for key, item in value.items():
                    if PERSONAL_FIELD_RE.search(str(key)):
                        continue
                    next_path = "{}.{}".format(path, key) if path else str(key)
                    yield from visit(item, next_path, group_id)

    yield from visit(attr_value, "", "")


def parse_datadump(
    payload: Any,
    *,
    iso3: str,
    task_id: str,
    source_station_table: str,
) -> Tuple[
    List[Dict[str, Any]],
    List[Dict[str, Any]],
    List[Dict[str, Any]],
    Dict[str, Any],
]:
    wrapper, stations = _station_wrapper(payload)
    rows: List[Dict[str, Any]] = []
    history: List[Dict[str, Any]] = []
    attributes: List[Dict[str, Any]] = []
    station_key_union: set[str] = set()
    csmd_key_union: set[str] = set()
    attr_shapes: set[str] = set()
    config = COUNTRY_CONFIG[iso3]

    for station in stations:
        station_key_union.update(map(str, station.keys()))
        csmd_value = _first(station, "csmd")
        csmd = csmd_value if isinstance(csmd_value, Mapping) else station
        csmd_key_union.update(map(str, csmd.keys()))
        attr_value = _first(station, "attr")
        attr_shapes.add(type(attr_value).__name__)

        international_id = str(
            _first(csmd, "International_id", "internationalId")
        ).strip()
        internal_id = str(_first(csmd, "id", "ID")).strip()
        record_id = international_id or "{}_{}".format(iso3, internal_id)
        if not record_id or record_id.endswith("_"):
            continue

        land_code = str(_first(csmd, "Land_code", "countrycode")).strip().upper()
        if land_code and land_code[:3] != iso3:
            history.append(
                {
                    "source_record_id": record_id,
                    "history_reason": "COUNTRY_SCOPE_MISMATCH",
                    "active_raw": _first(csmd, "Active"),
                    "land_code": land_code,
                }
            )
            continue

        position = parse_position(_first(csmd, "Position", "position"))
        lon, lat = position if position else ("", "")
        active = _as_bool(_first(csmd, "Active"))
        station_status = str(_first(csmd, "Station_status", "Status")).strip()
        name = str(
            _first(csmd, "name", "Name", "Title", "Description_of_location")
        ).strip()
        row = {
            "task_id": task_id,
            "country_name": config["country_name"],
            "country_code": iso3,
            "station_type": "EV",
            "station_id": record_id,
            "station_name": name,
            "station_lon": lon,
            "station_lat": lat,
            "station_address": _address(csmd),
            "region_level_1": str(
                _first(csmd, "County", "County_name", "Region")
            ).strip(),
            "region_level_2": str(
                _first(csmd, "Municipality", "Municipality_name", "City")
            ).strip(),
            "region_level_3": "",
            "source_station_table": source_station_table,
            "source_name": "nobil_v3",
            "source_record_id": record_id,
            "source_url": SOURCE_URL,
            "source_category": "EV",
            "source_updated_at": str(_first(csmd, "Updated")).strip(),
            "source_attributes_json": json.dumps(
                _safe_metadata(csmd),
                ensure_ascii=False,
                separators=(",", ":"),
            ),
        }
        if active is False:
            history.append(
                {
                    "source_record_id": record_id,
                    "history_reason": "INACTIVE_RAW",
                    "active_raw": _first(csmd, "Active"),
                    "station_status_raw": station_status,
                    "updated_at": _first(csmd, "Updated"),
                }
            )
            continue
        rows.append(row)
        attributes.extend(_flatten_attributes(record_id, attr_value))

    schema_probe = {
        "top_level_type": type(payload).__name__,
        "wrapper_keys": sorted(map(str, wrapper.keys())),
        "station_keys": sorted(station_key_union),
        "csmd_keys": sorted(csmd_key_union),
        "attr_shapes": sorted(attr_shapes),
        "provider": _first(wrapper, "Provider"),
        "rights": _first(wrapper, "Rights"),
        "apiver": _first(wrapper, "apiver"),
        "raw_station_count": len(stations),
    }
    return rows, history, attributes, schema_probe


def _progress_payload(run_id: str, status: str, **updates: Any) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": run_id,
        "stage": "station_source_acquisition",
        "country_code": "SWE,NOR",
        "region_group": "EU,Non_EU_European_countries",
        "station_type": "EV",
        "status": status,
        "started_at_utc": updates.pop("started_at_utc", utc_now()),
        "updated_at_utc": utc_now(),
        "input_files": ["EU/Sources/EU_API.md"],
        "output_files": [],
        "total_items": 2,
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
        "message": "",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    payload.update(updates)
    return payload


def _safe_headers(response: httpx.Response) -> Dict[str, str]:
    return {
        key: value
        for key, value in response.headers.items()
        if key.casefold()
        not in {"set-cookie", "authorization", "proxy-authorization"}
    }


def _request(
    client: httpx.Client,
    url: str,
    params: Mapping[str, str],
    *,
    method: str = "GET",
    attempts: int = 3,
) -> httpx.Response:
    for attempt in range(1, attempts + 1):
        if method.upper() == "POST":
            response = client.post(url, data=params)
        else:
            response = client.get(url, params=params)
        if response.status_code in {401, 403}:
            raise PermissionError(
                "NOBIL authentication rejected: {}; body_sha256={}".format(
                    response.status_code,
                    hashlib.sha256(response.content).hexdigest(),
                )
            )
        if response.status_code == 429:
            if attempt == attempts:
                response.raise_for_status()
            retry_after = response.headers.get("Retry-After", "2")
            try:
                delay = min(30.0, max(1.0, float(retry_after)))
            except ValueError:
                delay = min(30.0, 2.0**attempt)
            time.sleep(delay)
            continue
        if response.status_code in {408, 500, 502, 503, 504} and attempt < attempts:
            time.sleep(min(20.0, 2.0**attempt))
            continue
        response.raise_for_status()
        return response
    raise RuntimeError("NOBIL request attempts exhausted")


def _write_bytes(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    temporary.write_bytes(content)
    temporary.replace(path)


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    run_root = repo_root / "pipeline_shared" / "logs" / args.run_id
    run_root.mkdir(parents=True, exist_ok=True)
    progress_path = run_root / "acquisition.progress.json"
    qa_path = run_root / "acquisition.qa.json"
    started = utc_now()
    started_monotonic = time.monotonic()
    progress = _progress_payload(args.run_id, "running", started_at_utc=started)
    atomic_write_json(progress_path, progress)

    key = load_nobil_api_key(repo_root)
    if not key:
        progress.update(
            status="failed",
            failure_count=1,
            errors_tail=[{"error_type": "CredentialError", "message": "NOBIL key missing"}],
            message="NOBIL credential not found",
            updated_at_utc=utc_now(),
        )
        atomic_write_json(progress_path, progress)
        return 2

    countries = [item.strip().upper() for item in args.countries.split(",") if item.strip()]
    unsupported = sorted(set(countries) - set(COUNTRY_CONFIG))
    if unsupported:
        raise ValueError("Unsupported NOBIL country scope: {}".format(unsupported))

    if args.dry_run:
        qa = {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_source_acquisition",
            "country_code": ",".join(countries),
            "region_group": "EU,Non_EU_European_countries",
            "station_type": "EV",
            "created_at_utc": utc_now(),
            "input_files": ["EU/Sources/EU_API.md"],
            "output_files": [str(progress_path.relative_to(repo_root)).replace("\\", "/")],
            "input_row_count": 0,
            "output_row_count": 0,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "notes": [
                "Zero network requests issued.",
                "Credential present; raw value and fingerprint are not persisted.",
                "Planned countries: {}".format(",".join(countries)),
            ],
            "exec_plan_path": EXEC_PLAN_PATH,
            "planned_request_count": len(countries) * 2 + 1,
            "dry_run": True,
        }
        atomic_write_json(qa_path, qa)
        progress.update(
            status="completed",
            processed_items=len(countries),
            success_count=len(countries),
            output_files=[
                str(progress_path.relative_to(repo_root)).replace("\\", "/"),
                str(qa_path.relative_to(repo_root)).replace("\\", "/"),
            ],
            elapsed_sec=round(time.monotonic() - started_monotonic, 3),
            message="NOBIL dry run completed with zero requests",
            updated_at_utc=utc_now(),
        )
        atomic_write_json(progress_path, progress)
        return 0

    if args.probe_only:
        iso3 = countries[0]
        params = {
            "apikey": key,
            "apiversion": "3",
            "action": "search",
            "type": "stats_GetSumChargerstations",
            "countrycode": iso3,
            "format": "json",
        }
        with httpx.Client(
            follow_redirects=False,
            timeout=httpx.Timeout(60.0),
            headers={
                "Accept": "application/json, */*",
                "User-Agent": "AAACDEIM-NOBIL/1.0",
            },
        ) as client:
            if args.stats_method == "post":
                response = client.post(SEARCH_URL, data=params)
            else:
                response = client.get(SEARCH_URL, params=params)
        response_metadata = {
            "method": args.stats_method.upper(),
            "endpoint": SEARCH_URL,
            "params": {
                key_name: "<redacted>" if key_name == "apikey" else value
                for key_name, value in params.items()
            },
            "status_code": response.status_code,
            "content_type": response.headers.get("Content-Type", ""),
            "response_bytes": len(response.content),
            "body_sha256": hashlib.sha256(response.content).hexdigest(),
        }
        success = (
            response.status_code == 200
            and response.content.lstrip().startswith((b"{", b"["))
        )
        qa = {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_source_acquisition",
            "country_code": iso3,
            "region_group": COUNTRY_CONFIG[iso3]["region_group"],
            "station_type": "EV",
            "created_at_utc": utc_now(),
            "input_files": ["EU/Sources/EU_API.md"],
            "output_files": [
                str(progress_path.relative_to(repo_root)).replace("\\", "/")
            ],
            "input_row_count": 0,
            "output_row_count": 0,
            "required_columns_present": success,
            "missing_required_columns": [] if success else ["valid_json_response"],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0 if success else 1,
            "probe": response_metadata,
            "notes": [
                "Exactly one authentication probe request issued.",
                "Credential value and fingerprint were not persisted.",
            ],
            "exec_plan_path": EXEC_PLAN_PATH,
        }
        atomic_write_json(qa_path, qa)
        progress.update(
            status="completed" if success else "failed",
            processed_items=1,
            success_count=1 if success else 0,
            failure_count=0 if success else 1,
            output_files=[
                str(progress_path.relative_to(repo_root)).replace("\\", "/"),
                str(qa_path.relative_to(repo_root)).replace("\\", "/"),
            ],
            elapsed_sec=round(time.monotonic() - started_monotonic, 3),
            message="NOBIL authentication probe {}".format(
                "succeeded" if success else "failed"
            ),
            errors_tail=(
                []
                if success
                else [
                    {
                        "error_type": "AUTH_REJECTED",
                        "message": "HTTP {}".format(response.status_code),
                    }
                ]
            ),
            updated_at_utc=utc_now(),
        )
        atomic_write_json(progress_path, progress)
        return 0 if success else 1

    output_files: List[str] = []
    total_raw = 0
    total_accepted = 0
    total_invalid = 0
    total_history = 0
    duplicate_count = 0
    errors: List[Dict[str, str]] = []
    country_results: List[Dict[str, Any]] = []

    try:
        with httpx.Client(
            follow_redirects=False,
            timeout=httpx.Timeout(300.0),
            headers={
                "Accept": "application/json, */*",
                "User-Agent": "AAACDEIM-NOBIL/1.0",
            },
        ) as client:
            attribute_response = _request(client, ATTRIBUTE_URL, {})
            attribute_path = run_root / "attributes_reference.html"
            _write_bytes(attribute_path, attribute_response.content)
            output_files.append(str(attribute_path.relative_to(repo_root)).replace("\\", "/"))

            for index, iso3 in enumerate(countries, start=1):
                config = COUNTRY_CONFIG[iso3]
                region = config["region_group"]
                source_dir = (
                    repo_root
                    / region
                    / "StationAcquisition"
                    / "runs"
                    / args.run_id
                    / iso3
                    / "EV"
                    / "nobil_v3"
                )
                raw_dir = source_dir / "raw"
                parsed_dir = source_dir / "parsed"
                qa_dir = source_dir / "qa"
                raw_dir.mkdir(parents=True, exist_ok=True)
                parsed_dir.mkdir(parents=True, exist_ok=True)
                qa_dir.mkdir(parents=True, exist_ok=True)

                stats_params = {
                    "apikey": key,
                    "apiversion": "3",
                    "action": "search",
                    "type": "stats_GetSumChargerstations",
                    "countrycode": iso3,
                    "format": "json",
                }
                stats_response = _request(
                    client,
                    SEARCH_URL,
                    stats_params,
                    method=args.stats_method,
                )
                stats_path = raw_dir / "stats_GetSumChargerstations.json"
                _write_bytes(stats_path, stats_response.content)
                atomic_write_json(
                    stats_path.with_suffix(".headers.json"),
                    {
                        "request_url": sanitize_url(str(stats_response.request.url)),
                        "final_url": sanitize_url(str(stats_response.url)),
                        "status_code": stats_response.status_code,
                        "headers": _safe_headers(stats_response),
                    },
                )
                try:
                    stats_payload = stats_response.json()
                except ValueError as exc:
                    raise ValueError("NOBIL stats response is not JSON for {}".format(iso3)) from exc

                dump_params = {
                    "apikey": key,
                    "countrycode": iso3,
                    "format": "json",
                    "file": "false",
                }
                dump_response = _request(client, DATADUMP_URL, dump_params)
                if not dump_response.content.lstrip().startswith((b"[", b"{")):
                    raise ValueError("NOBIL datadump is not JSON for {}".format(iso3))
                timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                raw_path = raw_dir / "full_{}_{}.json".format(iso3.lower(), timestamp)
                _write_bytes(raw_path, dump_response.content)
                atomic_write_json(
                    raw_path.with_suffix(".headers.json"),
                    {
                        "request_url": sanitize_url(str(dump_response.request.url)),
                        "final_url": sanitize_url(str(dump_response.url)),
                        "status_code": dump_response.status_code,
                        "headers": _safe_headers(dump_response),
                    },
                )
                payload = dump_response.json()
                records_path = parsed_dir / "records_standardized.csv"
                relative_records = str(records_path.relative_to(repo_root)).replace("\\", "/")
                rows, history, attributes, schema_probe = parse_datadump(
                    payload,
                    iso3=iso3,
                    task_id=args.run_id + "_" + iso3.lower() + "_ev_nobil_v3",
                    source_station_table=relative_records,
                )
                boundary_path = repo_root / config["boundary"]
                accepted, address_only, rejected = validate_coordinates(rows, boundary_path)
                if address_only:
                    rejected.extend(
                        dict(row, coordinate_rejection_reason="missing_coordinates")
                        for row in address_only
                    )

                seen: set[str] = set()
                unique_rows: List[Dict[str, Any]] = []
                for row in accepted:
                    record_id = str(row["source_record_id"])
                    if record_id in seen:
                        duplicate_count += 1
                        continue
                    seen.add(record_id)
                    unique_rows.append(row)

                write_csv(records_path, STATION_FIELDS, unique_rows)
                canonical_path = (
                    repo_root
                    / region
                    / iso3
                    / "EV"
                    / "Stations"
                    / "stations_{}_ev_nobil_v3_standardized.csv".format(iso3.lower())
                )
                if canonical_path.exists() and not args.overwrite:
                    raise FileExistsError("Refusing overwrite: {}".format(canonical_path))
                write_csv(canonical_path, STATION_FIELDS, unique_rows)
                history_path = parsed_dir / "records_history.csv"
                write_csv(
                    history_path,
                    [
                        "source_record_id",
                        "history_reason",
                        "active_raw",
                        "station_status_raw",
                        "updated_at",
                        "land_code",
                    ],
                    history,
                )
                attributes_path = parsed_dir / "attributes_long.csv"
                write_csv(
                    attributes_path,
                    [
                        "source_record_id",
                        "scope",
                        "point_group_id",
                        "attrtypeid",
                        "attrname",
                        "attrvalid",
                        "translated_value",
                        "raw_value",
                    ],
                    attributes,
                )
                rejected_path = qa_dir / "rejected_coordinates.csv"
                write_csv(
                    rejected_path,
                    STATION_FIELDS + ["coordinate_rejection_reason"],
                    rejected,
                )
                schema_path = qa_dir / "nobil_schema_probe.json"
                atomic_write_json(schema_path, schema_probe)
                rights_text = str(schema_probe.get("rights", ""))
                licence_conflict = bool(rights_text and "4.0" not in rights_text)
                reconciliation_path = qa_dir / "nobil_stats_reconciliation.csv"
                write_csv(
                    reconciliation_path,
                    [
                        "country",
                        "metric",
                        "stats_value",
                        "parsed_value",
                        "difference",
                        "difference_percent",
                        "explanation",
                    ],
                    [
                        {
                            "country": iso3,
                            "metric": "active_station_count",
                            "stats_value": json.dumps(
                                stats_payload, ensure_ascii=False, separators=(",", ":")
                            ),
                            "parsed_value": len(unique_rows),
                            "difference": "",
                            "difference_percent": "",
                            "explanation": (
                                "Raw stats payload retained because response shape is "
                                "provider-defined; datadump may include wider records."
                            ),
                        }
                    ],
                )
                manifest = {
                    "source_id": "{}_NOBIL_V3_DATADUMP".format(iso3),
                    "country": iso3,
                    "station_type": "EV",
                    "endpoint": DATADUMP_URL,
                    "params": {
                        "apikey": "<redacted>",
                        "countrycode": iso3,
                        "format": "json",
                        "file": "false",
                    },
                    "credential_file": "EU/Sources/EU_API.md",
                    "retrieved_at_utc": utc_now(),
                    "http_status": dump_response.status_code,
                    "content_type": dump_response.headers.get("Content-Type", ""),
                    "bytes": len(dump_response.content),
                    "sha256": sha256_file(raw_path),
                    "raw_path": str(raw_path.relative_to(repo_root)).replace("\\", "/"),
                    "source_standardized_path": relative_records,
                    "canonical_source_table": str(canonical_path.relative_to(repo_root)).replace("\\", "/"),
                    "provider": schema_probe.get("provider", ""),
                    "response_rights": rights_text,
                    "portal_current_license": "CC BY 4.0",
                    "portal_license_checked_at": "2026-07-29",
                    "license_metadata_conflict": licence_conflict,
                    "apiver": schema_probe.get("apiver", ""),
                    "raw_station_count": schema_probe.get("raw_station_count", 0),
                    "accepted_coordinate_rows": len(unique_rows),
                    "rejected_coordinate_rows": len(rejected),
                    "history_rows": len(history),
                    "attribute_rows": len(attributes),
                    "unique_international_id_count": len(seen),
                    "positive_source_inventory_eligible": bool(unique_rows),
                    "exec_plan_path": EXEC_PLAN_PATH,
                }
                manifest_path = source_dir / "source_manifest.json"
                atomic_write_json(manifest_path, manifest)
                current_output_files = [
                    stats_path,
                    raw_path,
                    records_path,
                    canonical_path,
                    history_path,
                    attributes_path,
                    rejected_path,
                    schema_path,
                    reconciliation_path,
                    manifest_path,
                ]
                output_files.extend(
                    str(path.relative_to(repo_root)).replace("\\", "/")
                    for path in current_output_files
                )
                total_raw += int(schema_probe.get("raw_station_count", 0))
                total_accepted += len(unique_rows)
                total_invalid += len(rejected)
                total_history += len(history)
                country_results.append(manifest)
                progress.update(
                    processed_items=index,
                    success_count=index,
                    last_processed_id=iso3,
                    checkpoint_files=[
                        str(manifest_path.relative_to(repo_root)).replace("\\", "/")
                    ],
                    message="Completed {} NOBIL acquisition".format(iso3),
                    updated_at_utc=utc_now(),
                )
                atomic_write_json(progress_path, progress)
    except Exception as exc:
        errors.append({"error_type": type(exc).__name__, "message": str(exc)})
        progress.update(
            status="failed",
            failure_count=1,
            errors_tail=errors[-10:],
            message="NOBIL acquisition failed",
            elapsed_sec=round(time.monotonic() - started_monotonic, 3),
            updated_at_utc=utc_now(),
        )
        atomic_write_json(progress_path, progress)
        atomic_write_json(
            qa_path,
            {
                "schema_version": "1.0",
                "task_id": args.run_id,
                "stage": "station_source_acquisition",
                "created_at_utc": utc_now(),
                "error_count": 1,
                "errors": errors,
                "exec_plan_path": EXEC_PLAN_PATH,
            },
        )
        return 1

    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": ",".join(countries),
        "region_group": "EU,Non_EU_European_countries",
        "station_type": "EV",
        "created_at_utc": utc_now(),
        "input_files": ["EU/Sources/EU_API.md"],
        "output_files": output_files,
        "input_row_count": total_raw,
        "output_row_count": total_accepted,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": total_invalid,
        "duplicate_count": duplicate_count,
        "warning_count": sum(
            int(result["license_metadata_conflict"]) for result in country_results
        ),
        "error_count": 0,
        "history_row_count": total_history,
        "country_results": country_results,
        "notes": [
            "Static NOBIL v3 datadump only; real-time service was not requested.",
            "Denmark, Finland, and Iceland were not queried.",
            "Personal contact and creator/updater fields are excluded from public normalized tables.",
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(qa_path, qa)
    output_files.append(str(qa_path.relative_to(repo_root)).replace("\\", "/"))
    progress.update(
        status="completed",
        processed_items=len(countries),
        success_count=len(countries),
        failure_count=0,
        output_files=output_files,
        elapsed_sec=round(time.monotonic() - started_monotonic, 3),
        estimated_remaining_sec=0,
        message="NOBIL acquisition completed",
        updated_at_utc=utc_now(),
    )
    atomic_write_json(progress_path, progress)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Acquire NOBIL v3 static EV locations")
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--countries", default="SWE,NOR")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--probe-only", action="store_true")
    parser.add_argument("--stats-method", choices=("get", "post"), default="get")
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
