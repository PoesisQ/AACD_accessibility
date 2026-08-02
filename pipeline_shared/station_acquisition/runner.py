from __future__ import annotations

import csv
import hashlib
import json
import multiprocessing as mp
import os
import queue
import re
import shutil
import time
import traceback
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import urljoin, urlparse, urlsplit

import duckdb
import httpx
import pdfplumber
from bs4 import BeautifulSoup
from shapely.geometry import box as shapely_box

from .adapters import (
    STANDARD_STATION_FIELDS,
    ANPAdapter,
    ArcGISAdapter,
    CKANAdapter,
    DirectFileAdapter,
    FSQOpenSourceAdapter,
    H2StationsAdapter,
    OvertureAdapter,
    SocrataAdapter,
    StaticHtmlAdapter,
    YelloParser,
)
from .config import AcquisitionConfig, CountryConfig, SourceConfig
from .credentials import (
    load_fsq_api_key,
    load_lta_datamall_account_key,
    load_ocm_api_key,
    load_socrata_app_token,
)
from .http_client import AcquisitionHttpClient, SavedResponse
from .io_utils import (
    atomic_write_json,
    atomic_write_text,
    git_commit_or_unknown,
    load_boundary,
    normalize_text,
    sanitize_url,
    schema_hash,
    sha256_file,
    utc_now,
    validate_coordinates,
    write_csv,
    write_jsonl,
)
from .models import Issue, SourceResult
from .normalizers import (
    normalize_anp_rows,
    normalize_chile_ecocarga_rows,
    normalize_generic_rows,
    normalize_ocm_rows,
    normalize_overture_rows,
    normalize_nz_eeca_rows,
    split_epm_rows,
)


def _within_bbox(
    lon_value: Any,
    lat_value: Any,
    min_lon: float,
    min_lat: float,
    max_lon: float,
    max_lat: float,
) -> bool:
    try:
        lon = float(lon_value)
        lat = float(lat_value)
    except (TypeError, ValueError):
        return False
    return min_lon <= lon <= max_lon and min_lat <= lat <= max_lat


def _overture_query_bboxes(boundary: Any) -> List[List[float]]:
    overall = [float(value) for value in boundary.bounds]
    if overall[2] - overall[0] <= 180:
        return [overall]
    components = list(boundary.geoms) if hasattr(boundary, "geoms") else [boundary]
    longitude_groups: Dict[str, List[Tuple[float, float, float, float]]] = {
        "west": [],
        "east": [],
    }
    for component in components:
        bounds = tuple(float(value) for value in component.bounds)
        midpoint = (bounds[0] + bounds[2]) / 2.0
        longitude_groups["west" if midpoint < 0 else "east"].append(bounds)
    bboxes: List[List[float]] = []
    for group in ("west", "east"):
        items = longitude_groups[group]
        if not items:
            continue
        bboxes.append(
            [
                min(item[0] for item in items),
                min(item[1] for item in items),
                max(item[2] for item in items),
                max(item[3] for item in items),
            ]
        )
    if not bboxes or any(bbox[2] - bbox[0] > 180 for bbox in bboxes):
        raise ValueError(
            "SCHEMA_CHANGED: unable to construct antimeridian-safe Overture query bboxes"
        )
    return bboxes


def _overture_extract_process(
    asset_urls: Sequence[str],
    bboxes: Sequence[Sequence[float]],
    output_csv: Path,
    schema_path: Path,
    query_path: Path,
    memory_limit: str,
    threads: int,
    temp_directory: Path,
    result_queue: Any,
) -> None:
    try:
        row_count = OvertureAdapter.extract_candidates(
            asset_urls,
            bboxes,
            output_csv,
            schema_path,
            query_path,
            memory_limit=memory_limit,
            threads=threads,
            temp_directory=temp_directory,
        )
        result_queue.put({"ok": True, "row_count": row_count})
    except BaseException as exc:
        result_queue.put(
            {
                "ok": False,
                "error_type": type(exc).__name__,
                "error_message": normalize_text(str(exc))[:1000],
            }
        )


def _issue(
    *,
    severity: str,
    iso3: str,
    facility_type: str,
    source_id: str,
    code: str,
    message: str,
    evidence: Optional[Mapping[str, Any]] = None,
    action: str = "",
) -> Issue:
    return Issue(
        severity=severity,
        country_iso3=iso3,
        facility_type=facility_type,
        source_id=source_id,
        code=code,
        message=message,
        evidence=dict(evidence or {}),
        suggested_action=action,
        timestamp=utc_now(),
    )


class ProgressTracker:
    def __init__(
        self,
        path: Path,
        total_items: int,
        run_id: str,
        input_files: Sequence[str],
        exec_plan_path: str,
        region_group: str,
    ) -> None:
        self.path = path
        self.started = utc_now()
        self.payload: Dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": run_id,
            "stage": "station_source_acquisition",
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MULTI",
            "status": "running",
            "started_at_utc": self.started,
            "updated_at_utc": self.started,
            "input_files": list(input_files),
            "output_files": [],
            "total_items": total_items,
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
            "message": "Station source acquisition started.",
            "exec_plan_path": exec_plan_path,
        }
        self._started_monotonic = __import__("time").monotonic()
        self.write()

    def write(self) -> None:
        elapsed = max(0.0, __import__("time").monotonic() - self._started_monotonic)
        self.payload["updated_at_utc"] = utc_now()
        self.payload["elapsed_sec"] = round(elapsed, 3)
        processed = int(self.payload["processed_items"])
        rate = processed / elapsed * 60.0 if elapsed > 0 else 0.0
        self.payload["rate_per_min"] = round(rate, 3)
        remaining = int(self.payload["total_items"]) - processed
        self.payload["estimated_remaining_sec"] = round(remaining / (rate / 60.0), 1) if rate > 0 else None
        actual_path = atomic_write_json(self.path, self.payload)
        if actual_path != self.path:
            self.path = actual_path

    def advance(self, task_id: str, status: str, message: str, error: str = "") -> None:
        self.payload["processed_items"] += 1
        if status in {"completed", "partial"}:
            self.payload["success_count"] += 1
        elif status in {"blocked", "skipped"}:
            self.payload["skipped_count"] += 1
        else:
            self.payload["failure_count"] += 1
        self.payload["last_processed_id"] = task_id
        self.payload["message"] = message
        if error:
            errors = list(self.payload["errors_tail"])
            errors.append({"task_id": task_id, "error": error[:1000]})
            self.payload["errors_tail"] = errors[-10:]
        self.write()

    def finish(self, output_files: Sequence[str], failed: bool = False) -> None:
        self.payload["status"] = "failed" if failed else "completed"
        self.payload["output_files"] = list(output_files)
        self.payload["message"] = "Station source acquisition finished."
        self.write()


class AcquisitionRunner:
    def __init__(
        self,
        config: AcquisitionConfig,
        run_id: str,
        *,
        dry_run: bool = False,
        overwrite: bool = False,
        source_filter: Optional[Sequence[str]] = None,
        country_filter: Optional[Sequence[str]] = None,
        include_disabled: bool = False,
    ) -> None:
        self.config = config
        self.run_id = run_id
        self.dry_run = dry_run
        self.overwrite = overwrite
        self.source_filter = set(source_filter or [])
        self.country_filter = {value.upper() for value in (country_filter or [])}
        self.include_disabled = include_disabled
        if include_disabled and not self.source_filter:
            raise ValueError(
                "include_disabled requires one or more exact source filters"
            )
        self.run_dir = config.run_root / run_id
        self.results: List[SourceResult] = []
        self._blocked_sources: Dict[str, str] = {}
        self._source_groups = self._groups()
        self.progress = ProgressTracker(
            self.run_dir / "acquisition.progress.json",
            len(self._source_groups),
            run_id,
            [
                str((config.config_dir / "task_manifest.csv").relative_to(config.repo_root)).replace("\\", "/"),
                str((config.config_dir / "sources.yaml").relative_to(config.repo_root)).replace("\\", "/"),
            ],
            config.exec_plan_path,
            config.region_group,
        )

    def _groups(self) -> List[Tuple[CountryConfig, SourceConfig, List[str]]]:
        groups: Dict[Tuple[str, str], Tuple[CountryConfig, SourceConfig, set]] = {}
        task_pairs = {(row["country_iso3"].upper(), row["facility_type"].upper()) for row in self.config.tasks}
        for source in self.config.sources:
            explicitly_enabled_for_run = (
                self.include_disabled
                and source.source_id in self.source_filter
            )
            if not source.enabled and not explicitly_enabled_for_run:
                continue
            if self.source_filter and source.source_id not in self.source_filter:
                continue
            countries = self.config.countries.keys() if "*" in source.countries else source.countries
            for iso3 in countries:
                if self.country_filter and iso3 not in self.country_filter:
                    continue
                facilities = {value for value in source.facility_types if (iso3, value) in task_pairs}
                if facilities:
                    groups[(iso3, source.source_id)] = (
                        self.config.countries[iso3],
                        source,
                        facilities,
                    )
        return [
            (country, source, sorted(facilities))
            for country, source, facilities in groups.values()
        ]

    def run(self) -> List[SourceResult]:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        if self.dry_run:
            for country, source, facilities in self._source_groups:
                for facility_type in facilities:
                    result = self._blocked_or_dry_result(country, source, facility_type, dry=True)
                    self.results.append(result)
                self.progress.advance(
                    "{}_{}".format(country.iso3, source.source_id),
                    "skipped",
                    "Dry-run validated {}".format(source.source_id),
                )
            self._write_reports()
            self.progress.finish(self._report_paths())
            return self.results

        overture_groups = [group for group in self._source_groups if group[1].adapter == "overture"]
        regular_groups = [group for group in self._source_groups if group[1].adapter != "overture"]
        if overture_groups:
            self._run_overture_region(overture_groups)
        for country, source, facilities in regular_groups:
            task_id = "{}_{}".format(country.iso3, source.source_id)
            if source.source_id in self._blocked_sources:
                message = self._blocked_sources[source.source_id]
                results = [
                    self._blocked_or_dry_result(
                        country,
                        source,
                        facility_type,
                        code="PROVIDER_QUOTA_EXHAUSTED",
                        message=message,
                    )
                    for facility_type in facilities
                ]
                self.results.extend(results)
                self.progress.advance(
                    task_id,
                    "blocked",
                    "{} skipped after provider quota circuit opened".format(task_id),
                )
                continue
            try:
                results = self._run_source_group(country, source, facilities)
                self.results.extend(results)
                group_status = "completed" if any(result.status in {"completed", "partial"} for result in results) else "blocked"
                self.progress.advance(task_id, group_status, "{} finished".format(task_id))
            except Exception as exc:
                if "PROVIDER_QUOTA_EXHAUSTED" in normalize_text(str(exc)):
                    self._blocked_sources[source.source_id] = (
                        "Provider quota circuit is open after a persistent HTTP 429; "
                        "remaining country requests were not attempted. Resume with a "
                        "new run ID only after the authorized quota resets or increases."
                    )
                for facility_type in facilities:
                    result = self._failed_result(country, source, facility_type, exc)
                    self._finalize_result(result)
                    self.results.append(result)
                self.progress.advance(task_id, "failed", "{} failed".format(task_id), str(exc))
        self._write_pending_tables()
        self._write_reports()
        failed = not any(result.status in {"completed", "partial"} for result in self.results)
        self.progress.finish(self._report_paths(), failed=failed)
        return self.results

    def _blocked_or_dry_result(
        self,
        country: CountryConfig,
        source: SourceConfig,
        facility_type: str,
        *,
        dry: bool = False,
        code: str = "AUTH_REQUIRED",
        message: str = "",
    ) -> SourceResult:
        source_dir = self.run_dir / country.iso3 / facility_type / source.source_id
        status = "skipped" if dry else "blocked"
        issue_message = message or ("Dry-run only; no network request made." if dry else "Required source configuration is absent.")
        issue = _issue(
            severity="INFO" if dry else "WARNING",
            iso3=country.iso3,
            facility_type=facility_type,
            source_id=source.source_id,
            code=code,
            message=issue_message,
            action="Provide the required configuration and resume this source." if not dry else "",
        )
        result = SourceResult(
            source_id=source.source_id,
            country_iso3=country.iso3,
            facility_type=facility_type,
            status=status,
            source_dir=source_dir,
            issues=[issue],
        )
        self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
        return result

    def _failed_result(
        self,
        country: CountryConfig,
        source: SourceConfig,
        facility_type: str,
        exc: Exception,
    ) -> SourceResult:
        message = normalize_text(str(exc))
        code = "HTTP_ERROR"
        for candidate in (
            "DOWNLOAD_HTML_NOT_DATA",
            "COUNT_MISMATCH",
            "SCHEMA_CHANGED",
            "ZERO_RESULTS",
            "BLOCKED_LICENSE_OR_AUTH",
            "AUTH_REQUIRED",
            "PROVIDER_QUOTA_EXHAUSTED",
        ):
            if candidate in message:
                code = candidate
                break
        issue = _issue(
            severity="ERROR",
            iso3=country.iso3,
            facility_type=facility_type,
            source_id=source.source_id,
            code=code,
            message=message,
            evidence={"exception_type": type(exc).__name__},
            action="Inspect the source manifest and raw response, then resume only this source.",
        )
        return SourceResult(
            source_id=source.source_id,
            country_iso3=country.iso3,
            facility_type=facility_type,
            status="failed",
            source_dir=self.run_dir / country.iso3 / facility_type / source.source_id,
            issues=[issue],
            error=message,
        )

    def _run_source_group(
        self,
        country: CountryConfig,
        source: SourceConfig,
        facilities: Sequence[str],
    ) -> List[SourceResult]:
        if source.options.get("license_blocked"):
            return [
                self._blocked_or_dry_result(
                    country,
                    source,
                    facility_type,
                    code="BLOCKED_LICENSE_OR_AUTH",
                    message=normalize_text(source.options.get("license_note", "Source license requires authorization.")),
                )
                for facility_type in facilities
            ]
        if source.adapter == "h2stations":
            missing = H2StationsAdapter.missing_config()
            if missing:
                return [
                    self._blocked_or_dry_result(
                        country,
                        source,
                        facility_type,
                        code="AUTH_REQUIRED",
                        message="H2Stations configuration is incomplete: {}".format(", ".join(missing)),
                    )
                    for facility_type in facilities
                ]
            return self._run_h2(country, source, facilities)
        if source.adapter == "fsq_os":
            if not FSQOpenSourceAdapter.credential_configured():
                return [
                    self._blocked_or_dry_result(
                        country,
                        source,
                        facility_type,
                        code="AUTH_REQUIRED",
                        message="FSQ Open Source Places portal-generated connection configuration is absent.",
                    )
                    for facility_type in facilities
                ]
            return self._run_fsq(country, source, facilities)
        if source.adapter == "fsq_api":
            if not load_fsq_api_key(self.config.repo_root):
                return [
                    self._blocked_or_dry_result(
                        country,
                        source,
                        facility_type,
                        code="AUTH_REQUIRED",
                        message="Foursquare Places service key is absent from the environment/private API.md.",
                    )
                    for facility_type in facilities
                ]
            return self._run_fsq_api(country, source, facilities)
        if source.adapter == "yello":
            required = [
                "YELLO_PARTNER_USER_AGENT",
                "YELLO_CONTACT_EMAIL",
                "YELLO_MAX_RPS",
                "YELLO_MAX_CONCURRENCY",
                "YELLO_ALLOWED_HOURS",
                "YELLO_IP_WHITELIST_STATUS",
            ]
            missing = [name for name in required if not normalize_text(os.environ.get(name, ""))]
            if missing:
                return [
                    self._blocked_or_dry_result(
                        country,
                        source,
                        facility_type,
                        code="AUTH_REQUIRED",
                        message="FindYello partner run parameters are incomplete: {}".format(", ".join(missing)),
                    )
                    for facility_type in facilities
                ]
            return self._run_yello(country, source, facilities)
        if source.adapter == "cne":
            if not normalize_text(os.environ.get("CNE_TOKEN", "")):
                return [
                    self._blocked_or_dry_result(
                        country,
                        source,
                        facility_type,
                        code="AUTH_REQUIRED",
                        message="CNE_TOKEN is not configured.",
                    )
                    for facility_type in facilities
                ]
            return self._run_cne(country, source, facilities)
        if source.adapter == "openchargemap":
            if not load_ocm_api_key(self.config.repo_root):
                return [
                    self._blocked_or_dry_result(
                        country,
                        source,
                        facility_type,
                        code="AUTH_REQUIRED",
                        message="OCM_API_KEY is not configured in the environment or private LA_API.md/API.md.",
                    )
                    for facility_type in facilities
                ]
            return self._run_openchargemap(country, source, facilities)
        if source.adapter == "local_excel":
            return self._run_local_excel(country, source, facilities)
        if source.adapter == "lta_ev_batch":
            if not load_lta_datamall_account_key(self.config.repo_root):
                return [
                    self._blocked_or_dry_result(
                        country,
                        source,
                        facility_type,
                        code="AUTH_REQUIRED",
                        message="Singapore LTA DataMall AccountKey is absent.",
                    )
                    for facility_type in facilities
                ]
            return self._run_lta_ev_batch(country, source, facilities)
        if source.adapter == "paraguay_mic":
            return self._run_paraguay_mic(country, source, facilities)
        if source.adapter == "uruguay_ute":
            return self._run_uruguay_ute(country, source, facilities)
        if source.adapter == "anp_api":
            return self._run_anp(country, source, facilities)
        if source.adapter == "ckan":
            return self._run_ckan(country, source, facilities)
        if source.adapter == "socrata":
            return self._run_socrata(country, source, facilities)
        if source.adapter == "direct_file":
            return self._run_direct(country, source, facilities)
        if source.adapter == "arcgis":
            return self._run_arcgis(country, source, facilities)
        if source.adapter == "static_html":
            return self._run_static_html(country, source, facilities)
        raise ValueError("Unsupported adapter: {}".format(source.adapter))

    def _run_h2(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        base_url = os.environ["H2_API_BASE_URL"].rstrip("/") + "/"
        endpoint = os.environ["H2_STATIONS_ENDPOINT"].lstrip("/")
        url = urljoin(base_url, endpoint)
        auth_header = os.environ.get("H2_AUTH_HEADER", "Authorization")
        auth_scheme = os.environ.get("H2_AUTH_SCHEME", "Bearer").strip()
        auth_value = "{} {}".format(auth_scheme, os.environ["H2_API_KEY"]).strip()
        country_param = os.environ["H2_COUNTRY_PARAM"]
        page_param = os.environ["H2_PAGE_PARAM"]
        page_size_param = os.environ["H2_PAGE_SIZE_PARAM"]
        page_size = int(os.environ["H2_PAGE_SIZE"])
        status_param = os.environ.get("H2_STATUS_PARAM", "").strip()
        source_dir = self.run_dir / country.iso3 / "HYD" / source.source_id
        rows: List[Dict[str, Any]] = []
        page = 1
        with AcquisitionHttpClient(timeout_sec=90.0) as client:
            while page <= 10000:
                params: Dict[str, Any] = {
                    country_param: country.iso3,
                    page_param: page,
                    page_size_param: page_size,
                }
                if status_param:
                    params[status_param] = "open"
                payload = client.get_json(url, params=params, headers={auth_header: auth_value})
                atomic_write_json(source_dir / "raw" / "page_{:04d}.json".format(page), payload)
                if isinstance(payload, list):
                    batch = payload
                    total = None
                elif isinstance(payload, Mapping):
                    batch = (
                        payload.get("data")
                        or payload.get("results")
                        or payload.get("items")
                        or payload.get("stations")
                        or []
                    )
                    total = payload.get("total") or payload.get("count") or payload.get("totalCount")
                else:
                    raise ValueError("SCHEMA_CHANGED: H2 response is not a list or object")
                if not isinstance(batch, list):
                    raise ValueError("SCHEMA_CHANGED: H2 station collection is not a list")
                rows.extend(dict(row) for row in batch if isinstance(row, Mapping))
                if not batch or len(batch) < page_size or (total is not None and len(rows) >= int(total)):
                    break
                page += 1
        normalized = normalize_generic_rows(
            rows,
            run_id=self.run_id,
            country_name=country.name,
            iso3=country.iso3,
            facility_type="HYD",
            source_id=source.source_id,
            source_table="",
            source_url=url,
        )
        return [self._write_standardized(country, source, "HYD", normalized, len(rows), raw_files=list((source_dir / "raw").glob("*.json")))]

    def _run_fsq(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        connection_sql = os.environ.get("FSQ_OS_DUCKDB_SQL", "").strip()
        if not connection_sql:
            raise ValueError("AUTH_REQUIRED: FSQ_OS_DUCKDB_SQL is empty")
        table_name = os.environ.get("FSQ_OS_TABLE", "places").strip()
        if not __import__("re").fullmatch(r"[A-Za-z_][A-Za-z0-9_.]*", table_name):
            raise ValueError("Invalid FSQ_OS_TABLE identifier")
        con = duckdb.connect()
        try:
            con.execute(connection_sql)
            describe = con.execute("DESCRIBE {}".format(table_name)).fetchall()
            fields = [str(row[0]) for row in describe]
            FSQOpenSourceAdapter.validate_schema(fields)
            results = []
            category_ids = {
                "PTR": "4bf58dd8d48988d113951735",
                "EV": "5032872391d4c4b30a586d64",
            }
            for facility_type in facilities:
                query = """
SELECT fsq_place_id, name, latitude, longitude, address, locality, region, country,
       postcode, fsq_category_ids, fsq_category_labels, date_created, date_refreshed,
       date_closed, unresolved_flags
FROM {table}
WHERE country = ?
  AND date_closed IS NULL
  AND list_contains(fsq_category_ids, ?)
""".format(table=table_name)
                try:
                    frame = con.execute(query, [country.iso2, category_ids[facility_type]]).fetchdf()
                except duckdb.Error:
                    query = query.replace("list_contains", "array_contains")
                    frame = con.execute(query, [country.iso2, category_ids[facility_type]]).fetchdf()
                rows = frame.where(frame.notnull(), "").to_dict(orient="records")
                source_dir = self.run_dir / country.iso3 / facility_type / source.source_id
                atomic_write_json(
                    source_dir / "raw" / "schema.json",
                    [{"column": row[0], "type": row[1]} for row in describe],
                )
                write_jsonl(source_dir / "raw" / "rows.jsonl", rows)
                normalized = normalize_generic_rows(
                    rows,
                    run_id=self.run_id,
                    country_name=country.name,
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    source_table="",
                    source_url=source.entry_url,
                    source_updated_at=normalize_text(
                        source.options.get("source_updated_at", "")
                    ),
                )
                result = self._write_standardized(
                    country,
                    source,
                    facility_type,
                    normalized,
                    len(rows),
                    raw_files=[source_dir / "raw" / "schema.json", source_dir / "raw" / "rows.jsonl"],
                )
                result.manifest["fsq_connection_source"] = "FSQ_OS_DUCKDB_SQL"
                self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
                results.append(result)
            return results
        finally:
            con.close()

    def _run_fsq_api(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        endpoint = str(
            source.options.get(
                "endpoint", "https://places-api.foursquare.com/places/search"
            )
        )
        category_ids = {
            "PTR": "4bf58dd8d48988d113951735",
            "EV": "5032872391d4c4b30a586d64",
        }
        boundary = load_boundary(country.boundary_path)
        min_lon, min_lat, max_lon, max_lat = boundary.bounds
        tile_size = float(source.options.get("tile_size_deg", 0))
        tiles: List[Tuple[float, float, float, float]] = []
        if tile_size > 0:
            lon = min_lon
            while lon < max_lon:
                lat = min_lat
                while lat < max_lat:
                    tile = (
                        lon,
                        lat,
                        min(max_lon, lon + tile_size),
                        min(max_lat, lat + tile_size),
                    )
                    if boundary.intersects(shapely_box(*tile)):
                        tiles.append(tile)
                    lat += tile_size
                lon += tile_size
        else:
            tiles = [(min_lon, min_lat, max_lon, max_lat)]
        max_tiles = int(source.options.get("max_tiles", 500))
        if len(tiles) > max_tiles:
            raise ValueError(
                "COUNT_MISMATCH: FSQ tiling produced {} cells, above max_tiles {}".format(
                    len(tiles), max_tiles
                )
            )
        headers = {
            "Authorization": "Bearer {}".format(
                load_fsq_api_key(self.config.repo_root)
            ),
            "X-Places-Api-Version": "2025-06-17",
            "Accept": "application/json",
        }
        results: List[SourceResult] = []
        with AcquisitionHttpClient(timeout_sec=120.0, min_pause_sec=1.0) as client:
            for facility_type in facilities:
                source_dir = self.run_dir / country.iso3 / facility_type / source.source_id
                raw_dir = source_dir / "raw"
                raw_by_id: Dict[str, Dict[str, Any]] = {}
                raw_files: List[Path] = []
                for tile_index, tile in enumerate(tiles, start=1):
                    try:
                        payload = client.get_json(
                            endpoint,
                            params={
                                "ne": "{},{}".format(tile[3], tile[2]),
                                "sw": "{},{}".format(tile[1], tile[0]),
                                "fsq_category_ids": category_ids[facility_type],
                                "limit": int(source.options.get("limit", 50)),
                            },
                            headers=headers,
                        )
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code == 429:
                            raise RuntimeError(
                                "PROVIDER_QUOTA_EXHAUSTED: Foursquare Places API "
                                "returned persistent HTTP 429 after retries; no "
                                "further country requests are authorized in this run."
                            ) from exc
                        raise
                    raw_path = (
                        raw_dir / "tiles" / "search_{:04d}.json".format(tile_index)
                    )
                    atomic_write_json(raw_path, payload)
                    raw_files.append(raw_path)
                    batch = (
                        payload.get("results")
                        or payload.get("places")
                        or payload.get("data")
                        or []
                    )
                    if not isinstance(batch, list):
                        raise ValueError(
                            "SCHEMA_CHANGED: FSQ Places API has no result list"
                        )
                    for raw_row in batch:
                        if not isinstance(raw_row, Mapping):
                            continue
                        record_id = normalize_text(
                            raw_row.get("fsq_place_id") or raw_row.get("id")
                        )
                        if record_id:
                            raw_by_id[record_id] = dict(raw_row)
                    if tile_index % 100 == 0:
                        self.progress.payload["message"] = (
                            "FSQ tiled search {} {} {}/{}; {} unique".format(
                                country.iso3,
                                facility_type,
                                tile_index,
                                len(tiles),
                                len(raw_by_id),
                            )
                        )
                        self.progress.write()
                raw_rows = list(raw_by_id.values())
                rows: List[Dict[str, Any]] = []
                excluded_nonroad: List[Dict[str, Any]] = []
                excluded_wrong_country = 0
                for raw_row in raw_rows:
                    row = dict(raw_row)
                    location = dict(row.get("location") or {})
                    if (
                        normalize_text(location.get("country")).upper()
                        != country.iso2
                    ):
                        excluded_wrong_country += 1
                        continue
                    geocodes = dict(row.get("geocodes") or {})
                    main = dict(geocodes.get("main") or {})
                    categories = list(row.get("categories") or [])
                    mapped = {
                            "id": row.get("fsq_place_id") or row.get("id"),
                            "name": row.get("name"),
                            "longitude": row.get("longitude") or main.get("longitude"),
                            "latitude": row.get("latitude") or main.get("latitude"),
                            "address": location.get("formatted_address")
                            or location.get("address"),
                            "locality": location.get("locality"),
                            "region": location.get("region"),
                            "postcode": location.get("postcode"),
                            "category": "; ".join(
                                normalize_text(item.get("name"))
                                for item in categories
                                if isinstance(item, Mapping)
                            ),
                            "_raw": row,
                        }
                    nonroad_text = "{} {}".format(
                        normalize_text(mapped["name"]),
                        normalize_text(mapped["category"]),
                    ).lower()
                    if facility_type == "PTR" and re.search(
                        r"\b(marina|marine|dock|boat|aviation|airport fuel|fuel terminal)\b",
                        nonroad_text,
                    ):
                        mapped["exclusion_reason"] = "NONROAD_FACILITY"
                        excluded_nonroad.append(mapped)
                    else:
                        rows.append(mapped)
                write_csv(
                    source_dir / "qa" / "excluded_nonroad_facilities.csv",
                    [
                        "id",
                        "name",
                        "longitude",
                        "latitude",
                        "address",
                        "locality",
                        "region",
                        "postcode",
                        "category",
                        "exclusion_reason",
                    ],
                    excluded_nonroad,
                )
                normalized = normalize_generic_rows(
                    rows,
                    run_id=self.run_id,
                    country_name=country.name,
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    source_table="",
                    source_url=endpoint,
                )
                result = self._write_standardized(
                    country,
                    source,
                    facility_type,
                    normalized,
                    len(raw_rows),
                    raw_files=raw_files,
                )
                result.partial_network_only = True
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code="QUERY_LIMITED_TOP_N",
                        message="Places Search returns at most {} ranked candidates per one of {} boundary-intersecting tiles; it is broader than one national bbox but not an exhaustive FSQ-OS extract.".format(
                            source.options.get("limit", 50), len(tiles)
                        ),
                    )
                )
                result.manifest["query_bbox"] = [min_lon, min_lat, max_lon, max_lat]
                result.manifest["query_tile_count"] = len(tiles)
                result.manifest["query_tile_size_deg"] = tile_size
                result.manifest["api_version"] = "2025-06-17"
                result.manifest["excluded_nonroad_rows"] = len(excluded_nonroad)
                result.manifest["excluded_wrong_country_rows"] = (
                    excluded_wrong_country
                )
                if excluded_nonroad:
                    result.issues.append(
                        _issue(
                            severity="WARNING",
                            iso3=country.iso3,
                            facility_type=facility_type,
                            source_id=source.source_id,
                            code="NONROAD_FACILITY",
                            message="Excluded {} obvious marine/aviation/terminal candidates.".format(
                                len(excluded_nonroad)
                            ),
                        )
                    )
                self._finalize_result(
                    result, entry_url=source.entry_url, auth_mode=source.auth_mode
                )
                results.append(result)
        return results

    def _run_yello(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        whitelist_status = os.environ.get("YELLO_IP_WHITELIST_STATUS", "").strip().lower()
        if whitelist_status not in {"approved", "active", "yes", "true", "whitelisted"}:
            return [
                self._blocked_or_dry_result(
                    country,
                    source,
                    facility_type,
                    code="AUTH_REQUIRED",
                    message="FindYello IP whitelist status is not approved/active.",
                )
                for facility_type in facilities
            ]
        try:
            extra_headers = json.loads(os.environ.get("YELLO_EXTRA_HEADERS_JSON", "{}") or "{}")
        except json.JSONDecodeError as exc:
            raise ValueError("Invalid YELLO_EXTRA_HEADERS_JSON") from exc
        headers = dict(extra_headers)
        headers["From"] = os.environ["YELLO_CONTACT_EMAIL"]
        max_rps = float(os.environ["YELLO_MAX_RPS"])
        pause = max(0.0, 1.0 / max_rps) if max_rps > 0 else 1.0
        seeds = self.config.yello_seeds.get(country.iso3, [])
        if not seeds:
            raise ValueError("ZERO_RESULTS: no configured FindYello seeds")
        source_dir = self.run_dir / country.iso3 / "PTR" / source.source_id
        raw_dir = source_dir / "raw"
        page_queue = list(seeds)
        seen_pages: Set[str] = set()
        profile_urls: Set[str] = set()
        advertised_totals: Dict[str, Optional[int]] = {}
        showing_max = 0
        page_hashes: Set[str] = set()
        with AcquisitionHttpClient(
            user_agent=os.environ["YELLO_PARTNER_USER_AGENT"],
            timeout_sec=60.0,
            max_retries=4,
            min_pause_sec=pause,
        ) as client:
            while page_queue and len(seen_pages) < 500:
                url = page_queue.pop(0)
                if url in seen_pages:
                    continue
                response = client.request("GET", url, headers=headers)
                response.raise_for_status()
                html = response.text
                content_hash = hashlib.sha256(response.content).hexdigest()
                if content_hash in page_hashes:
                    continue
                page_hashes.add(content_hash)
                seen_pages.add(url)
                filename = "listing_{:04d}_{}.html".format(
                    len(seen_pages), hashlib.sha256(url.encode("utf-8")).hexdigest()[:10]
                )
                atomic_write_text(raw_dir / filename, html)
                advertised_totals[url] = YelloParser.advertised_total(html)
                _, showing_end, _ = YelloParser.showing_range(html)
                showing_max = max(showing_max, showing_end or 0)
                profile_urls.update(YelloParser.profile_links(html, url))
                for next_url in YelloParser.pagination_links(html, url):
                    if next_url not in seen_pages and next_url not in page_queue:
                        page_queue.append(next_url)
                time.sleep(pause)
            records: List[Dict[str, Any]] = []
            rejected: List[Dict[str, Any]] = []
            fetched_profiles: Set[str] = set()
            profile_queue = sorted(profile_urls)
            while profile_queue and len(fetched_profiles) < 5000:
                url = profile_queue.pop(0)
                if url in fetched_profiles:
                    continue
                response = client.request("GET", url, headers=headers)
                response.raise_for_status()
                html = response.text
                fetched_profiles.add(url)
                filename = "profile_{:05d}_{}.html".format(
                    len(fetched_profiles), hashlib.sha256(url.encode("utf-8")).hexdigest()[:10]
                )
                atomic_write_text(raw_dir / filename, html)
                for location_url in YelloParser.view_all_location_links(html, url):
                    if location_url not in fetched_profiles and location_url not in profile_queue:
                        profile_queue.append(location_url)
                for row in YelloParser.parse_businesses(html, url):
                    if row.get("allowed_category"):
                        records.append(row)
                    else:
                        rejected.append(dict(row, rejection_reason="category_not_allowlisted"))
                time.sleep(pause)
        unique: Dict[str, Dict[str, Any]] = {}
        for row in records:
            key = "|".join(
                normalize_text(row.get(field, "")).lower()
                for field in ("name", "address", "latitude", "longitude")
            )
            unique[key] = row
        write_csv(
            source_dir / "qa" / "rejected_category_candidates.csv",
            ["name", "address", "telephone", "url", "latitude", "longitude", "category", "rejection_reason"],
            rejected,
        )
        normalized = normalize_generic_rows(
            list(unique.values()),
            run_id=self.run_id,
            country_name=country.name,
            iso3=country.iso3,
            facility_type="PTR",
            source_id=source.source_id,
            source_table="",
            source_url=source.entry_url,
        )
        result = self._write_standardized(
            country,
            source,
            "PTR",
            normalized,
            len(records) + len(rejected),
            raw_files=list(raw_dir.glob("*.html")),
        )
        result.manifest["yello_counts"] = {
            "advertised_totals": advertised_totals,
            "showing_max": showing_max,
            "listing_pages_seen": len(seen_pages),
            "unique_profile_urls": len(profile_urls),
            "profiles_parsed": len(fetched_profiles),
            "accepted_unique_locations": len(unique),
            "rejected_category_candidates": len(rejected),
        }
        self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
        return [result]

    def _run_anp(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        shared = self.run_dir / "_shared" / source.source_id
        with AcquisitionHttpClient(timeout_sec=120.0) as client:
            expected, rows, raw_paths = ANPAdapter.fetch_all(
                client,
                source.entry_url,
                shared / "raw",
                progress_callback=lambda page, total, count: self.progress.write(),
            )
        results = []
        for facility_type in facilities:
            source_dir = self.run_dir / country.iso3 / facility_type / source.source_id
            parsed_path = source_dir / "parsed" / "records_standardized.csv"
            normalized = normalize_anp_rows(
                rows,
                run_id=self.run_id,
                facility_type=facility_type,
                source_table=str(parsed_path.relative_to(self.config.repo_root)).replace("\\", "/"),
                source_url=source.entry_url,
            )
            result = self._write_standardized(country, source, facility_type, normalized, expected)
            result.manifest["shared_raw_paths"] = [
                str(Path(path).relative_to(self.config.repo_root)).replace("\\", "/") for path in raw_paths
            ]
            self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_ckan(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        package_url = source.entry_url
        with AcquisitionHttpClient() as client:
            payload = client.get_json(package_url)
            package = CKANAdapter.validate_package_payload(payload)
            resources = CKANAdapter.discover_resources(package)
            pattern = re.compile(str(source.options.get("resource_name_regex", ".*")), flags=re.I)
            selected = next(
                (
                    resource
                    for resource in resources
                    if resource["priority"] < 999 and pattern.search(resource["name"])
                ),
                None,
            )
            if selected is None:
                raise ValueError("ZERO_RESULTS: CKAN has no matching downloadable resource")
            source_dir_base = self.run_dir / country.iso3 / facilities[0] / source.source_id
            raw_dir = source_dir_base / "raw"
            atomic_write_json(raw_dir / "package_show.json", payload)
            atomic_write_json(raw_dir / "resources.json", resources)
            url = selected["url"]
            if source.options.get("upgrade_http") and url.startswith("http://"):
                url = "https://" + url[7:]
            suffix = Path(urlparse(url).path).suffix or "." + selected["format"].lower()
            saved = client.save(url, raw_dir / ("resource" + suffix))
        DirectFileAdapter.ensure_data_file(saved.path, saved.content_type)
        rows, table_qa = DirectFileAdapter.read_table(saved.path)
        results = []
        for facility_type in facilities:
            result = self._write_standardized(
                country,
                source,
                facility_type,
                normalize_generic_rows(
                    rows,
                    run_id=self.run_id,
                    country_name=country.name,
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    source_table="",
                    source_url=selected["url"],
                    source_updated_at=selected["last_modified"] or selected["metadata_modified"],
                ),
                len(rows),
                raw_files=[saved.path, saved.headers_path],
            )
            result.manifest["ckan_selected_resource"] = selected
            result.manifest["table_read_qa"] = table_qa
            self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_socrata(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        domain = str(source.options["domain"])
        dataset_id = str(source.options["dataset_id"])
        with AcquisitionHttpClient(timeout_sec=120.0) as client:
            metadata = client.get_json("{}/api/views/{}".format(domain.rstrip("/"), dataset_id))
            expected, rows = SocrataAdapter.fetch_all(
                client,
                domain,
                dataset_id,
                select=str(source.options.get("select", "")),
                where=str(source.options.get("where", "")),
                order=str(source.options.get("order", "")),
                page_size=int(source.options.get("page_size", 50000)),
                app_token=load_socrata_app_token(self.config.repo_root),
            )
        results = []
        for facility_type in facilities:
            facility_rows = split_epm_rows(rows, facility_type) if source.options.get("split_epm") else rows
            source_dir = self.run_dir / country.iso3 / facility_type / source.source_id
            raw_dir = source_dir / "raw"
            atomic_write_json(raw_dir / "metadata.json", metadata)
            write_jsonl(raw_dir / "rows.jsonl", facility_rows)
            normalized = normalize_generic_rows(
                facility_rows,
                run_id=self.run_id,
                country_name=country.name,
                iso3=country.iso3,
                facility_type=facility_type,
                source_id=source.source_id,
                source_table="",
                source_url="{}/resource/{}.json".format(domain.rstrip("/"), dataset_id),
                source_updated_at=str(metadata.get("rowsUpdatedAt", "")),
            )
            result = self._write_standardized(
                country,
                source,
                facility_type,
                normalized,
                expected,
                raw_files=[raw_dir / "metadata.json", raw_dir / "rows.jsonl"],
            )
            if source.options.get("partial_network_only"):
                result.partial_network_only = True
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code="PARTIAL_NETWORK_ONLY",
                        message="This source covers an operator network, not the national inventory.",
                    )
                )
                self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_local_excel(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        relative_path = Path(str(source.options["path"]))
        path = (self.config.repo_root / relative_path).resolve()
        if not path.is_file():
            raise FileNotFoundError("Local source workbook is missing: {}".format(relative_path))
        DirectFileAdapter.ensure_data_file(path)
        parser = normalize_text(source.options.get("parser", ""))
        if parser == "rwa_evci_supplied":
            rows, table_qa = DirectFileAdapter.read_rwanda_evci_supplied_workbook(path)
        elif parser == "com_logcluster_supplied":
            rows, table_qa = (
                DirectFileAdapter.read_comoros_logcluster_supplied_workbook(path)
            )
        else:
            rows, table_qa = DirectFileAdapter.read_table(path)
        results: List[SourceResult] = []
        for facility_type in facilities:
            if parser in {"nz_eeca_public_ev", "nz_eeca_cofunded_ev"} and facility_type == "EV":
                normalized = normalize_nz_eeca_rows(
                    rows,
                    run_id=self.run_id,
                    source_id=source.source_id,
                    source_table="",
                    source_url=source.entry_url,
                    cofunded=parser == "nz_eeca_cofunded_ev",
                )
            elif source.source_id == "cl_ecocarga_xlsx" and facility_type == "EV":
                normalized = normalize_chile_ecocarga_rows(
                    rows,
                    run_id=self.run_id,
                    source_table="",
                    source_url=source.entry_url,
                )
            else:
                normalized = normalize_generic_rows(
                    rows,
                    run_id=self.run_id,
                    country_name=country.name,
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    source_table="",
                    source_url=source.entry_url,
                )
            result = self._write_standardized(
                country,
                source,
                facility_type,
                normalized,
                len(rows),
                raw_files=[path],
            )
            result.manifest["table_read_qa"] = table_qa
            result.manifest["physical_station_deduplication"] = {
                "input_connection_rows": len(rows),
                "output_physical_station_rows": len(normalized),
            }
            if source.options.get("partial_network_only"):
                result.partial_network_only = True
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code="PARTIAL_NETWORK_ONLY",
                        message="This supplied dataset is a co-funded subset, not the full national network.",
                    )
                )
            self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_paraguay_mic(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        source_dir = self.run_dir / country.iso3 / facilities[0] / source.source_id
        raw_dir = source_dir / "raw"
        endpoint = str(source.options.get("endpoint", source.entry_url))
        with AcquisitionHttpClient(timeout_sec=180.0) as client:
            saved = client.save(endpoint, raw_dir / "estaciones.geojson")
        payload = json.loads(saved.path.read_text(encoding="utf-8"))
        if payload.get("type") != "FeatureCollection" or not isinstance(payload.get("features"), list):
            raise ValueError("SCHEMA_CHANGED: MIC response is not a GeoJSON FeatureCollection")
        rows = [ArcGISAdapter.feature_to_row(feature) for feature in payload["features"]]
        results: List[SourceResult] = []
        for facility_type in facilities:
            normalized = normalize_generic_rows(
                rows,
                run_id=self.run_id,
                country_name=country.name,
                iso3=country.iso3,
                facility_type=facility_type,
                source_id=source.source_id,
                source_table="",
                source_url=endpoint,
            )
            result = self._write_standardized(
                country,
                source,
                facility_type,
                normalized,
                len(payload["features"]),
                raw_files=[saved.path, saved.headers_path],
            )
            result.manifest["feature_collection_count"] = len(payload["features"])
            self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_uruguay_ute(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        source_dir = self.run_dir / country.iso3 / facilities[0] / source.source_id
        raw_dir = source_dir / "raw"
        endpoint = str(source.options.get("endpoint", source.entry_url))
        headers = {"uniqueKeyUser": str(source.options.get("unique_key_user", "nginx"))}
        with AcquisitionHttpClient(timeout_sec=180.0) as client:
            saved = client.save(endpoint, raw_dir / "station_status_map.json", headers=headers)
        payload = json.loads(saved.path.read_text(encoding="utf-8"))
        rows = payload.get("data")
        if not isinstance(rows, list):
            raise ValueError("SCHEMA_CHANGED: UTE response has no data list")
        filtered: List[Dict[str, Any]] = []
        for raw_row in rows:
            row = dict(raw_row)
            address = normalize_text(row.get("address", "")).lower()
            # The portal page footer contains UTE headquarters at Paraguay 2431,
            # but the dedicated station API also contains real chargers whose
            # station names mention Palacio de la Luz. Exclude only the footer
            # address if it ever leaks into the API response.
            if "paraguay 2431" in address:
                continue
            row["longitude"] = row.get("lng", "")
            row["latitude"] = row.get("lat", "")
            filtered.append(row)
        results: List[SourceResult] = []
        for facility_type in facilities:
            normalized = normalize_generic_rows(
                filtered,
                run_id=self.run_id,
                country_name=country.name,
                iso3=country.iso3,
                facility_type=facility_type,
                source_id=source.source_id,
                source_table="",
                source_url=endpoint,
            )
            result = self._write_standardized(
                country,
                source,
                facility_type,
                normalized,
                len(rows),
                raw_files=[saved.path, saved.headers_path],
            )
            result.manifest["connector_count"] = sum(
                sum(int(item.get("count", 0) or 0) for item in row.get("connectorStatusAcc", []) or [])
                for row in filtered
            )
            result.manifest["excluded_nonstation_rows"] = len(rows) - len(filtered)
            self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_openchargemap(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        if facilities != ["EV"]:
            raise ValueError("SCHEMA_CHANGED: Open Charge Map adapter is EV-only")
        api_key = load_ocm_api_key(self.config.repo_root)
        headers = {"X-API-Key": api_key}
        shared_dir = self.run_dir / "_shared" / source.source_id / "raw"
        referencedata_path = shared_dir / "referencedata.json"
        referencedata_headers = referencedata_path.with_suffix(".json.headers.json")
        endpoint = str(source.options.get("endpoint", "https://api.openchargemap.io/v3/poi/"))
        reference_endpoint = str(
            source.options.get("reference_endpoint", "https://api.openchargemap.io/v3/referencedata/")
        )
        source_dir = self.run_dir / country.iso3 / "EV" / source.source_id
        raw_dir = source_dir / "raw"
        with AcquisitionHttpClient(
            timeout_sec=float(source.options.get("timeout_sec", 180.0)),
            max_retries=int(source.options.get("max_retries", 5)),
            min_pause_sec=float(source.options.get("min_pause_sec", 1.0)),
        ) as client:
            if not referencedata_path.is_file():
                reference_saved = client.save(
                    reference_endpoint,
                    referencedata_path,
                    headers=headers,
                )
                referencedata_headers = reference_saved.headers_path
            saved = client.save(
                endpoint,
                raw_dir / "locations.json",
                params={
                    "output": "json",
                    "countrycode": country.iso2,
                    "maxresults": int(source.options.get("maxresults", 100000)),
                    "compact": "true",
                    "verbose": "false",
                },
                headers=headers,
            )
        reference = json.loads(referencedata_path.read_text(encoding="utf-8"))
        rows = json.loads(saved.path.read_text(encoding="utf-8"))
        if not isinstance(rows, list):
            raise ValueError("SCHEMA_CHANGED: OCM POI response is not a list")
        provider_map = {
            item.get("ID"): item for item in reference.get("DataProviders", []) if isinstance(item, Mapping)
        }
        operator_map = {
            item.get("ID"): item for item in reference.get("Operators", []) if isinstance(item, Mapping)
        }
        connection_type_map = {
            item.get("ID"): item for item in reference.get("ConnectionTypes", []) if isinstance(item, Mapping)
        }
        enriched: List[Dict[str, Any]] = []
        connection_rows: List[Dict[str, Any]] = []
        features: List[Dict[str, Any]] = []
        for raw_row in rows:
            row = dict(raw_row)
            provider_id = row.get("DataProviderID")
            operator_id = row.get("OperatorID")
            row["DataProvider"] = row.get("DataProvider") or provider_map.get(provider_id, {})
            row["OperatorInfo"] = row.get("OperatorInfo") or operator_map.get(operator_id, {})
            connections = []
            for connection in row.get("Connections", []) or []:
                expanded = dict(connection)
                type_id = expanded.get("ConnectionTypeID")
                expanded["ConnectionType"] = (
                    expanded.get("ConnectionType") or connection_type_map.get(type_id, {})
                )
                connections.append(expanded)
                connection_rows.append(
                    {
                        "ocm_id": row.get("ID", ""),
                        "connection_id": expanded.get("ID", ""),
                        "connection_type_id": type_id or "",
                        "connection_type": (expanded.get("ConnectionType") or {}).get("Title", ""),
                        "level_id": expanded.get("LevelID", ""),
                        "power_kw": expanded.get("PowerKW", ""),
                        "quantity": expanded.get("Quantity", ""),
                        "current_type_id": expanded.get("CurrentTypeID", ""),
                        "status_type_id": expanded.get("StatusTypeID", ""),
                    }
                )
            row["Connections"] = connections
            enriched.append(row)
            address_info = row.get("AddressInfo") or {}
            lon = address_info.get("Longitude")
            lat = address_info.get("Latitude")
            if lon not in ("", None) and lat not in ("", None):
                features.append(
                    {
                        "type": "Feature",
                        "geometry": {"type": "Point", "coordinates": [lon, lat]},
                        "properties": {"ocm_id": row.get("ID", "")},
                    }
                )
        geojson_path = raw_dir / "locations.geojson"
        atomic_write_json(geojson_path, {"type": "FeatureCollection", "features": features})
        connections_path = source_dir / "parsed" / "connections.csv"
        write_csv(
            connections_path,
            [
                "ocm_id",
                "connection_id",
                "connection_type_id",
                "connection_type",
                "level_id",
                "power_kw",
                "quantity",
                "current_type_id",
                "status_type_id",
            ],
            connection_rows,
        )
        normalized = normalize_ocm_rows(
            enriched,
            run_id=self.run_id,
            country_name=country.name,
            iso3=country.iso3,
            source_table="",
            source_url=endpoint,
        )
        result = self._write_standardized(
            country,
            source,
            "EV",
            normalized,
            len(rows),
            raw_files=[
                saved.path,
                saved.headers_path,
                geojson_path,
                referencedata_path,
                referencedata_headers,
            ],
        )
        result.output_files.append(
            str(connections_path.relative_to(self.config.repo_root)).replace("\\", "/")
        )
        result.manifest["shared_raw_paths"] = [
            str(referencedata_path.relative_to(self.config.repo_root)).replace("\\", "/"),
            str(referencedata_headers.relative_to(self.config.repo_root)).replace("\\", "/"),
        ]
        result.manifest["connection_count"] = len(connection_rows)
        result.manifest["data_provider_ids"] = sorted(
            {row.get("DataProviderID") for row in rows if row.get("DataProviderID") is not None}
        )
        result.manifest["license_or_permission"] = (
            "Mixed per-record licensing; retained DataProvider attribution/license in source_attributes_json."
        )
        self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
        time.sleep(float(source.options.get("min_pause_sec", 1.0)))
        return [result]

    def _run_direct(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        source_dir = self.run_dir / country.iso3 / facilities[0] / source.source_id
        parser = normalize_text(source.options.get("parser", "")).lower()
        suffix = Path(urlparse(source.entry_url).path).suffix or str(source.options.get("suffix", ".bin"))
        verify_ssl = bool(source.options.get("verify_ssl", True))
        reuse_raw_run_id = normalize_text(source.options.get("reuse_raw_run_id", ""))
        raw_files: List[Path] = []
        saved: Optional[SavedResponse] = None
        if reuse_raw_run_id:
            prior_raw_dir = (
                self.config.run_root
                / reuse_raw_run_id
                / country.iso3
                / facilities[0]
                / source.source_id
                / "raw"
            )
            prior_data = prior_raw_dir / ("download" + suffix)
            prior_headers = prior_data.with_suffix(prior_data.suffix + ".headers.json")
            if not prior_data.is_file() or not prior_headers.is_file():
                raise FileNotFoundError(
                    "Configured reuse_raw_run_id has no immutable direct-source response"
                )
            raw_dir = source_dir / "raw"
            destination = raw_dir / prior_data.name
            headers_destination = raw_dir / prior_headers.name
            if destination.exists() or headers_destination.exists():
                raise FileExistsError(
                    "Recovery run raw destination already exists: {}".format(raw_dir)
                )
            raw_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(prior_data, destination)
            shutil.copy2(prior_headers, headers_destination)
            header_payload = json.loads(
                headers_destination.read_text(encoding="utf-8-sig")
            )
            response_headers = dict(header_payload.get("headers") or {})
            saved = SavedResponse(
                path=destination,
                status_code=int(header_payload.get("status_code") or 200),
                content_type=normalize_text(response_headers.get("content-type")),
                final_url=normalize_text(
                    header_payload.get("final_url") or source.entry_url
                ),
                sha256=sha256_file(destination),
                headers_path=headers_destination,
            )
            raw_files.extend([destination, headers_destination])
        with AcquisitionHttpClient(timeout_sec=120.0, verify_ssl=verify_ssl) as client:
            if parser == "shell_geoapp":
                if reuse_raw_run_id:
                    raise ValueError(
                        "reuse_raw_run_id is supported only for single-file direct sources"
                    )
                endpoint = str(source.options["endpoint"])
                locale = str(source.options["locale"])
                min_lon, min_lat, max_lon, max_lat = load_boundary(
                    country.boundary_path
                ).bounds
                queue = [(min_lon, min_lat, max_lon, max_lat)]
                requested = set()
                rows_by_id: Dict[str, Dict[str, Any]] = {}
                page_count = 0
                saved = None
                while queue:
                    bounds = queue.pop(0)
                    signature = tuple(round(value, 7) for value in bounds)
                    if signature in requested:
                        continue
                    requested.add(signature)
                    page_count += 1
                    if page_count > int(source.options.get("max_pages", 5000)):
                        raise ValueError(
                            "COUNT_MISMATCH: Shell Geoapp traversal exceeded max_pages"
                        )
                    params = [
                        ("sw[]", bounds[1]),
                        ("sw[]", bounds[0]),
                        ("ne[]", bounds[3]),
                        ("ne[]", bounds[2]),
                        ("locale", locale),
                    ]
                    response = client.save(
                        endpoint,
                        source_dir
                        / "raw"
                        / "pages"
                        / "page_{:04d}.json".format(page_count),
                        params=params,
                    )
                    if saved is None:
                        saved = response
                    raw_files.extend([response.path, response.headers_path])
                    payload = json.loads(
                        response.path.read_text(encoding="utf-8-sig")
                    )
                    page_rows, child_bounds = (
                        DirectFileAdapter.parse_shell_geoapp_payload(payload)
                    )
                    for row in page_rows:
                        record_id = normalize_text(row.get("id"))
                        if record_id:
                            rows_by_id[record_id] = row
                    queue.extend(child_bounds)
                if saved is None:
                    raise ValueError("ZERO_RAW: Shell Geoapp traversal made no requests")
                downloaded_row_count = len(rows_by_id)
                rows = [
                    row
                    for row in rows_by_id.values()
                    if normalize_text(row.get("country_code")).upper()
                    == country.iso2
                    and not bool(row.get("inactive"))
                    and normalize_text(row.get("site_category")).casefold()
                    != "ev_only"
                ]
                table_qa = {
                    "format": "shell_geoapp_json",
                    "request_count": page_count,
                    "unique_location_count": downloaded_row_count,
                    "cluster_count": max(0, len(requested) - 1),
                }
            else:
                if saved is None:
                    saved = client.save(
                        source.entry_url, source_dir / "raw" / ("download" + suffix)
                    )
                    raw_files.extend([saved.path, saved.headers_path])
                DirectFileAdapter.ensure_data_file(saved.path, saved.content_type)
                if parser == "pea_volta_xlsx":
                    rows, table_qa = DirectFileAdapter.read_pea_volta_workbook(
                        saved.path
                    )
                elif parser == "cardoil_xlsx":
                    rows, table_qa = DirectFileAdapter.read_cardoil_workbook(
                        saved.path, country.iso3
                    )
                elif parser == "kml_points":
                    rows, table_qa = DirectFileAdapter.read_kml_points(saved.path)
                else:
                    rows, table_qa = DirectFileAdapter.read_table(saved.path)
                downloaded_row_count = len(rows)
        if parser == "phoenix_wp_store_locator":
            payload = json.loads(saved.path.read_text(encoding="utf-8-sig"))
            rows = DirectFileAdapter.parse_phoenix_store_locator(payload)
            table_qa["unique_station_count"] = len(rows)
        elif parser == "kml_points":
            before_access_filter = len(rows)
            rows = [
                row
                for row in rows
                if normalize_text(
                    dict(row.get("extended_data") or {}).get("Public/Private")
                ).casefold()
                != "private"
            ]
            table_qa["private_station_rows_excluded"] = (
                before_access_filter - len(rows)
            )
        if parser == "petronas_stations_json":
            rows = [
                row
                for row in rows
                if not bool(row.get("closed"))
                and normalize_text(row.get("status", "")).upper() == "OPERATIONAL"
            ]
        elif parser == "caltex_station_json":
            rows = [
                row
                for row in rows
                if normalize_text(row.get("siteType", "")).casefold() == "station"
                and normalize_text(row.get("siteCategory", "")).casefold()
                == "station"
            ]
        results = []
        for facility_type in facilities:
            result = self._write_standardized(
                country,
                source,
                facility_type,
                normalize_generic_rows(
                    rows,
                    run_id=self.run_id,
                    country_name=country.name,
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    source_table="",
                    source_url=saved.final_url,
                ),
                len(rows),
                raw_files=raw_files,
            )
            result.manifest["table_read_qa"] = table_qa
            result.manifest["download_row_count"] = downloaded_row_count
            result.manifest["filtered_row_count"] = len(rows)
            result.manifest["direct_parser"] = parser or "generic"
            if reuse_raw_run_id:
                result.manifest["reused_immutable_raw_from_run_id"] = (
                    reuse_raw_run_id
                )
            if source.options.get("partial_network_only"):
                result.partial_network_only = True
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code=str(
                            source.options.get(
                                "partial_coverage_code", "PARTIAL_NETWORK_ONLY"
                            )
                        ),
                        message=str(
                            source.options.get(
                                "partial_coverage_message",
                                "This direct source covers only part of the national station universe.",
                            )
                        ),
                    )
                )
            if source.options.get("license_or_permission"):
                result.manifest["license_or_permission"] = str(
                    source.options["license_or_permission"]
                )
            if not verify_ssl:
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code="TLS_CHAIN_UNVERIFIED",
                        message=(
                            "The official portal certificate chain was not accepted by "
                            "the bundled Python CA store; TLS verification was disabled "
                            "for this download and the response is retained and hashed."
                        ),
                    )
                )
            self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_lta_ev_batch(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        source_dir = self.run_dir / country.iso3 / "EV" / source.source_id
        raw_dir = source_dir / "raw"
        key = load_lta_datamall_account_key(self.config.repo_root)
        with AcquisitionHttpClient(timeout_sec=120.0) as client:
            batch_payload = client.get_json(
                source.entry_url,
                headers={"AccountKey": key},
            )
            links = batch_payload.get("value") if isinstance(batch_payload, Mapping) else None
            if not isinstance(links, list) or not links or not links[0].get("Link"):
                raise ValueError("SCHEMA_CHANGED: LTA EVCBatch returned no download link")
            # The link is short-lived and signed.  The HTTP helper strips its query
            # string from metadata so credentials never enter manifests or logs.
            saved = client.save(str(links[0]["Link"]), raw_dir / "ev_locations.json")
        payload = json.loads(saved.path.read_text(encoding="utf-8-sig"))
        rows = payload.get("evLocationsData") if isinstance(payload, Mapping) else None
        if not isinstance(rows, list):
            raise ValueError("SCHEMA_CHANGED: LTA EV file has no evLocationsData list")
        operational_rows: List[Dict[str, Any]] = []
        for row in rows:
            charging_points = row.get("chargingPoints") or []
            active = any(
                str(point.get("status", "")).strip() == "1"
                and (
                    not point.get("plugTypes")
                    or any(
                        not plug.get("evIds")
                        or any(
                            str(ev_id.get("status", "")).strip() == "1"
                            for ev_id in plug.get("evIds") or []
                        )
                        for plug in point.get("plugTypes") or []
                    )
                )
                for point in charging_points
            )
            if active:
                operational_rows.append(dict(row))
        normalized = normalize_generic_rows(
            operational_rows,
            run_id=self.run_id,
            country_name=country.name,
            iso3=country.iso3,
            facility_type="EV",
            source_id=source.source_id,
            source_table="",
            source_url=source.entry_url,
            source_updated_at=normalize_text(payload.get("LastUpdatedTime", "")),
        )
        result = self._write_standardized(
            country,
            source,
            "EV",
            normalized,
            len(rows),
            raw_files=[saved.path, saved.headers_path],
        )
        result.manifest["download_row_count"] = len(rows)
        result.manifest["operational_location_count"] = len(operational_rows)
        result.manifest["signed_link_not_persisted"] = True
        self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
        return [result]

    def _run_static_html(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        shared = self.run_dir / "_shared" / source.source_id / "raw"
        verify_ssl = bool(source.options.get("verify_ssl", True))
        with AcquisitionHttpClient(verify_ssl=verify_ssl) as client:
            parser = normalize_text(source.options.get("parser", "npmc")).lower()
            if parser == "ghana_staroil_js":
                response = client.request("GET", source.entry_url)
                response.raise_for_status()
                original_response_sha256 = hashlib.sha256(
                    response.content
                ).hexdigest()
                html = response.content.decode("utf-8", errors="replace")
                html = re.sub(
                    r"(maps\.googleapis\.com/maps/api/js\?key=)[^&\"']+",
                    r"\1[REDACTED_PUBLISHER_BROWSER_KEY]",
                    html,
                    flags=re.IGNORECASE,
                )
                page_path = shared / "page.redacted.html"
                headers_path = shared / "page.redacted.html.headers.json"
                atomic_write_text(page_path, html)
                atomic_write_json(
                    headers_path,
                    {
                        "request_url": sanitize_url(str(response.request.url)),
                        "final_url": sanitize_url(str(response.url)),
                        "status_code": response.status_code,
                        "content_type": response.headers.get(
                            "Content-Type", ""
                        ),
                        "original_response_sha256": original_response_sha256,
                        "redaction": (
                            "Publisher-embedded Google browser API key was "
                            "removed before persistence."
                        ),
                    },
                )
            else:
                page_path = shared / "page.html"
                headers_path = shared / "page.html.headers.json"
                if not (page_path.exists() and headers_path.exists()):
                    saved = client.save(source.entry_url, page_path)
                    page_path = saved.path
                    headers_path = saved.headers_path
                html = page_path.read_text(
                    encoding="utf-8", errors="replace"
                )
                original_response_sha256 = ""
            raw_files = [page_path, headers_path]
            source_metrics: Dict[str, Any] = {}
            if parser == "bsm_shell":
                rows = []
                links = StaticHtmlAdapter.bsm_detail_links(html, source.entry_url)
                for index, link in enumerate(links, start=1):
                    detail = client.save(
                        link,
                        shared / "details" / "{:04d}.html".format(index),
                    )
                    rows.append(
                        StaticHtmlAdapter.parse_bsm_detail(
                            detail.path.read_text(encoding="utf-8", errors="replace"),
                            link,
                        )
                    )
                    raw_files.extend([detail.path, detail.headers_path])
                parsed = {"PTR": rows}
            elif parser == "jamuna_filling_pdf":
                pdf_url = str(source.options.get("pdf_url", "")).strip()
                if not pdf_url:
                    raise ValueError(
                        "CONFIG_MISSING: Jamuna filling-station PDF URL is absent"
                    )
                pdf_response = client.save(
                    pdf_url,
                    shared / "existing_filling_stations.pdf",
                )
                raw_files.extend([pdf_response.path, pdf_response.headers_path])
                rows = []
                with pdfplumber.open(pdf_response.path) as document:
                    for page_number, page in enumerate(document.pages, start=1):
                        rows.extend(
                            StaticHtmlAdapter.parse_jamuna_coordinate_text(
                                page.extract_text(layout=True) or "",
                                page_number,
                            )
                        )
                unique_by_coordinate: Dict[Tuple[str, str], Dict[str, Any]] = {}
                for row in rows:
                    coordinate_key = (
                        normalize_text(row.get("latitude")),
                        normalize_text(row.get("longitude")),
                    )
                    unique_by_coordinate.setdefault(coordinate_key, row)
                minimum_links = int(source.options.get("minimum_links", 700))
                if len(rows) < minimum_links:
                    raise ValueError(
                        "COUNT_MISMATCH: Jamuna PDF yielded {} coordinate links, expected at least {}".format(
                            len(rows), minimum_links
                        )
                    )
                parsed = {"PTR": list(unique_by_coordinate.values())}
            elif parser == "padma_dealer_pdf":
                padma_rows = []
                with pdfplumber.open(page_path) as document:
                    for page_number, page in enumerate(document.pages, start=1):
                        padma_rows.extend(
                            StaticHtmlAdapter.parse_padma_page_words(
                                page.extract_words(),
                                page_number,
                            )
                        )
                unique_ids = {
                    normalize_text(row.get("id")) for row in padma_rows
                }
                if len(unique_ids) != len(padma_rows):
                    raise ValueError(
                        "COUNT_MISMATCH: Padma account IDs are not unique"
                    )
                closed_rows = [
                    row for row in padma_rows if row.get("closed_or_revoked")
                ]
                active_rows = [
                    row for row in padma_rows if not row.get("closed_or_revoked")
                ]
                minimum_rows = int(source.options.get("minimum_rows", 800))
                if len(padma_rows) < minimum_rows:
                    raise ValueError(
                        "COUNT_MISMATCH: Padma PDF yielded {} rows, expected at least {}".format(
                            len(padma_rows), minimum_rows
                        )
                    )
                closed_path = shared / "closed_or_revoked.json"
                atomic_write_json(closed_path, closed_rows)
                raw_files.append(closed_path)
                source_metrics = {
                    "publisher_rows": len(padma_rows),
                    "closed_or_revoked_excluded_rows": len(closed_rows),
                    "current_candidate_rows": len(active_rows),
                    "source_vintage": "2019-07-23",
                }
                parsed = {"PTR": active_rows}
            elif parser == "rpgcl_cng_pdf":
                page_payloads = []
                with pdfplumber.open(page_path) as document:
                    for page_number, page in enumerate(document.pages, start=1):
                        section_matches = page.search(
                            r"\d+\.\s*[A-Z][A-Z .&'-]+-\d+",
                            regex=True,
                            case=False,
                        )
                        sections = []
                        for match in section_matches:
                            heading_match = re.search(
                                r"\d+\.\s*([A-Z][A-Z .&'-]+?)-(\d+)",
                                normalize_text(match.get("text")),
                                flags=re.IGNORECASE,
                            )
                            if heading_match:
                                sections.append(
                                    {
                                        "district": heading_match.group(1),
                                        "expected_count": int(
                                            heading_match.group(2)
                                        ),
                                        "top": float(match.get("top") or 0.0),
                                    }
                                )
                        tables = [
                            {
                                "top": float(table.bbox[1]),
                                "rows": table.extract(),
                            }
                            for table in page.find_tables()
                        ]
                        page_payloads.append(
                            {
                                "page_number": page_number,
                                "text": page.extract_text(layout=True) or "",
                                "sections": sections,
                                "tables": tables,
                            }
                        )
                    pdf_metadata = {
                        str(key): normalize_text(value)
                        for key, value in (document.metadata or {}).items()
                    }
                rpgcl_rows, district_sections = (
                    StaticHtmlAdapter.parse_rpgcl_cng_pdf_pages(page_payloads)
                )
                minimum_rows = int(source.options.get("minimum_rows", 600))
                if len(rpgcl_rows) < minimum_rows:
                    raise ValueError(
                        "COUNT_MISMATCH: RPGCL PDF yielded {} rows, expected at least {}".format(
                            len(rpgcl_rows), minimum_rows
                        )
                    )
                district_audit_path = shared / "district_count_audit.json"
                atomic_write_json(district_audit_path, district_sections)
                raw_files.append(district_audit_path)
                source_metrics = {
                    "publisher_heading_total": sum(
                        int(row["expected_count"]) for row in district_sections
                    ),
                    "parsed_physical_station_rows": len(rpgcl_rows),
                    "district_count": len(district_sections),
                    "heading_mismatch_count": sum(
                        1
                        for row in district_sections
                        if int(row["difference"]) != 0
                    ),
                    "pdf_metadata": pdf_metadata,
                    "source_vintage": "2019-06-30",
                    "historical_snapshot": True,
                    "restricted_raw_personal_data": True,
                    "personal_fields_discarded": [
                        "proprietor_name",
                        "personal_contact",
                    ],
                }
                parsed = {"CNG": rpgcl_rows}
            elif parser == "mda_transautogaz_cng_pdf":
                with pdfplumber.open(page_path) as document:
                    if len(document.pages) != 1:
                        raise ValueError(
                            "SCHEMA_CHANGED: Moldova Transautogaz PDF is no longer one page"
                        )
                    rows = StaticHtmlAdapter.parse_moldova_transautogaz_cng_text(
                        document.pages[0].extract_text(layout=True) or ""
                    )
                source_metrics = {
                    "publisher_rows": len(rows),
                    "gnc_rows": len(rows),
                    "lpg_only_rows_excluded": 1,
                    "historical_snapshot": True,
                }
                parsed = {"CNG": rows}
            elif parser == "uzb_ugaz_cng_pdf":
                page_tables = []
                with pdfplumber.open(page_path) as document:
                    for page_number, page in enumerate(document.pages, start=1):
                        page_tables.append(
                            (page_number, page.extract_tables() or [])
                        )
                rows = StaticHtmlAdapter.parse_uzbekistan_ugaz_tables(
                    page_tables
                )
                expected_rows = int(source.options.get("expected_rows", 421))
                if len(rows) not in {expected_rows, expected_rows - 1}:
                    raise ValueError(
                        "COUNT_MISMATCH: U-Gas parsed {} rows, expected {}".format(
                            len(rows), expected_rows
                        )
                    )
                source_metrics = {
                    "publisher_rows": len(rows),
                    "serial_min": min(row["source_serial"] for row in rows),
                    "serial_max": max(row["source_serial"] for row in rows),
                    "publisher_missing_serials": rows[0].get(
                        "publisher_missing_serials", []
                    ),
                    "missing_contract_number_rows": sum(
                        not row["contract_number"] for row in rows
                    ),
                    "source_snapshot_date": source.options.get(
                        "source_updated_at", "2025-06-01"
                    ),
                    "partial_register": True,
                }
                parsed = {"CNG": rows}
            elif parser == "blr_evika_ev":
                rows, source_metrics = StaticHtmlAdapter.parse_evika_ev_map(
                    html
                )
                parsed = {"EV": rows}
            elif parser == "kaz_qec_ev":
                rows = StaticHtmlAdapter.parse_two_column_address_table(
                    html,
                    int(source.options.get("expected_rows", 168)),
                    "Qazaq Energy Charge",
                )
                source_metrics = {"publisher_rows": len(rows)}
                parsed = {"EV": rows}
            elif parser == "uzb_saneg":
                parsed, source_metrics = (
                    StaticHtmlAdapter.parse_saneg_station_table(html)
                )
            elif parser == "mng_shunkhlai_prices":
                rows, source_metrics = (
                    StaticHtmlAdapter.parse_shunkhlai_price_table(html)
                )
                parsed = {"PTR": rows}
            elif parser == "tjk_sugdneft_js":
                expected_rows = int(source.options.get("expected_rows", 17))
                rows = StaticHtmlAdapter.parse_sugdneft_station_javascript(
                    html, expected_rows
                )
                source_metrics = {
                    "publisher_rows": len(rows),
                    "coordinate_source": "publisher_embedded_locator",
                }
                parsed = {"PTR": rows}
            elif parser == "google_mymaps_kml":
                kml_url = normalize_text(source.options.get("kml_url"))
                if not kml_url:
                    raise ValueError(
                        "CONFIG_MISSING: Google My Maps KML URL is absent"
                    )
                kml_response = client.save(
                    kml_url,
                    shared / "publisher_map.kml",
                )
                raw_files.extend(
                    [kml_response.path, kml_response.headers_path]
                )
                expected_rows = int(source.options.get("expected_rows", 0))
                rows = StaticHtmlAdapter.parse_google_mymaps_kml(
                    kml_response.path.read_bytes(), expected_rows
                )
                source_metrics = {
                    "publisher_rows": len(rows),
                    "coordinate_source": "publisher_google_mymaps_kml",
                }
                parsed = {facilities[0]: rows}
            elif parser == "puma_africa_pdf":
                page_tables = []
                with pdfplumber.open(page_path) as document:
                    for page_number, page in enumerate(
                        document.pages, start=1
                    ):
                        page_tables.append(
                            (page_number, page.extract_tables() or [])
                        )
                expected_by_iso2 = dict(
                    source.options.get("expected_by_iso2", {})
                )
                expected_rows = int(expected_by_iso2.get(country.iso2, 0))
                if expected_rows <= 0:
                    raise ValueError(
                        "CONFIG_MISSING: Puma Africa expected count is absent "
                        "for {}".format(country.iso2)
                    )
                rows = StaticHtmlAdapter.parse_puma_africa_pdf_tables(
                    page_tables, country.iso2, expected_rows
                )
                source_metrics = {
                    "publisher_country_rows": len(rows),
                    "source_pdf_pages": len(page_tables),
                    "address_only_source": True,
                }
                parsed = {"PTR": rows}
            elif parser == "ewura_cng_fact_sheet":
                with pdfplumber.open(page_path) as document:
                    if len(document.pages) != 72:
                        raise ValueError(
                            "SCHEMA_CHANGED: EWURA fact sheet no longer has 72 pages"
                        )
                    first_tables = document.pages[54].extract_tables() or []
                    continuation_tables = (
                        document.pages[55].extract_tables() or []
                    )
                first_candidates = [
                    table
                    for table in first_tables
                    if table
                    and any(
                        normalize_text(cell) == "S/N"
                        for cell in (table[0] or [])
                    )
                    and len(table[0]) == 9
                ]
                continuation_candidates = [
                    table
                    for table in continuation_tables
                    if table
                    and any(
                        normalize_text(cell) == "S/N"
                        for cell in (table[0] or [])
                    )
                    and len(table[0]) == 12
                ]
                if (
                    len(first_candidates) != 1
                    or len(continuation_candidates) != 1
                ):
                    raise ValueError(
                        "SCHEMA_CHANGED: EWURA CNG station tables are not unique"
                    )
                all_rows = StaticHtmlAdapter.parse_ewura_cng_station_tables(
                    first_candidates[0], continuation_candidates[0]
                )
                operational = [
                    row
                    for row in all_rows
                    if row["status"].casefold() == "operational"
                ]
                non_operational = [
                    row
                    for row in all_rows
                    if row["status"].casefold() != "operational"
                ]
                if len(operational) != 9 or len(non_operational) != 7:
                    raise ValueError(
                        "COUNT_MISMATCH: EWURA expected 9 operational and "
                        "7 non-operational CNG rows"
                    )
                planning_path = shared / "non_operational_planning_rows.json"
                atomic_write_json(planning_path, non_operational)
                raw_files.append(planning_path)
                source_metrics = {
                    "publisher_rows": len(all_rows),
                    "operational_rows": len(operational),
                    "non_operational_rows_excluded": len(non_operational),
                    "personal_fields_discarded": [
                        "workshop_contacts",
                        "certifier_contacts",
                    ],
                }
                parsed = {"CNG": operational}
            elif parser == "ghana_staroil_js":
                rows = (
                    StaticHtmlAdapter.parse_ghana_staroil_station_javascript(
                        html,
                        int(source.options.get("minimum_rows", 150)),
                    )
                )
                source_metrics = {
                    "publisher_coordinate_rows": len(rows),
                    "coordinate_source": "publisher_embedded_locator",
                    "publisher_browser_key_redacted_before_persistence": True,
                    "original_response_sha256": original_response_sha256,
                }
                parsed = {"PTR": rows}
            elif parser == "crack_platoon_ev":
                active_rows, private_rows, crack_counts = (
                    StaticHtmlAdapter.parse_crack_platoon_ev(html)
                )
                minimum_map_cards = int(
                    source.options.get("minimum_map_cards", 20)
                )
                minimum_coordinate_details = int(
                    source.options.get("minimum_coordinate_details", 16)
                )
                if (
                    crack_counts["map_card_count"] < minimum_map_cards
                    or crack_counts["coordinate_detail_count"]
                    < minimum_coordinate_details
                ):
                    raise ValueError(
                        "COUNT_MISMATCH: Crack Platoon map/detail counts are {}".format(
                            crack_counts
                        )
                    )
                private_path = shared / "explicit_private_exclusions.json"
                atomic_write_json(private_path, private_rows)
                raw_files.append(private_path)
                source_metrics = dict(crack_counts)
                parsed = {"EV": active_rows}
            elif parser == "e_amrit_ev":
                rows = StaticHtmlAdapter.parse_e_amrit_charging_stations(html)
                unique_ids = {
                    normalize_text(row.get("id")) for row in rows
                }
                if len(unique_ids) != len(rows):
                    raise ValueError(
                        "COUNT_MISMATCH: e-AMRIT station IDs are duplicated"
                    )
                source_metrics = {
                    "endpoint_row_count": len(rows),
                    "publisher_page_claim_active": int(
                        source.options.get("publisher_page_claim_active", 0)
                    ),
                    "personal_fields_discarded": ["contact", "phones"],
                }
                parsed = {"EV": rows}
            elif parser == "ceypetco_districts":
                link_by_path: Dict[str, str] = {}
                for tag in BeautifulSoup(html, "lxml").select("a[href]"):
                    href = str(tag.get("href", ""))
                    if "/fs-" not in href:
                        continue
                    parsed_link = urlsplit(urljoin(source.entry_url, href))
                    normalized_path = parsed_link.path.rstrip("/") + "/"
                    link_by_path[normalized_path.casefold()] = (
                        "https://ceypetco.gov.lk" + normalized_path
                    )
                links = sorted(link_by_path.values())
                expected_districts = int(
                    source.options.get("expected_districts", 25)
                )
                if len(links) != expected_districts:
                    raise ValueError(
                        "COUNT_MISMATCH: CEYPETCO discovered {} district pages, expected {}".format(
                            len(links), expected_districts
                        )
                    )
                rows = []
                for index, link in enumerate(links, start=1):
                    district = client.save(
                        link,
                        shared / "districts" / "{:02d}.html".format(index),
                    )
                    rows.extend(
                        StaticHtmlAdapter.parse_ceypetco_district(
                            district.path.read_text(
                                encoding="utf-8", errors="replace"
                            ),
                            link,
                        )
                    )
                    raw_files.extend([district.path, district.headers_path])
                parsed = {"PTR": rows}
            elif parser == "stcb_fuel_locations":
                parsed = {
                    "PTR": StaticHtmlAdapter.parse_stcb_fuel_locations(html)
                }
            elif parser == "noc_dealer_pdfs":
                import npttf2utf
                from npttf2utf import FontMapper

                mapper = FontMapper(
                    str(Path(npttf2utf.__file__).with_name("map.json"))
                )
                province_ids = list(
                    source.options.get("province_file_ids", range(30, 37))
                )
                rows_by_key: Dict[str, Dict[str, Any]] = {}
                for province_index, file_id in enumerate(province_ids, start=1):
                    pdf_response = client.save(
                        str(source.options["pdf_url_template"]).format(
                            file_id=file_id
                        ),
                        shared
                        / "province_pdfs"
                        / "province_{:02d}.pdf".format(province_index),
                    )
                    raw_files.extend(
                        [pdf_response.path, pdf_response.headers_path]
                    )
                    with pdfplumber.open(pdf_response.path) as document:
                        for page_number, page in enumerate(document.pages, start=1):
                            for table in page.extract_tables() or []:
                                for raw_row in table[1:]:
                                    cells = [
                                        normalize_text(value)
                                        for value in (raw_row or [])
                                    ]
                                    if len(cells) < 9 or not re.fullmatch(
                                        r"\d+", cells[0]
                                    ):
                                        continue
                                    firm = mapper.map_to_unicode(
                                        cells[3], "Preeti"
                                    )
                                    address = mapper.map_to_unicode(
                                        cells[5], "Preeti"
                                    )
                                    region = mapper.map_to_unicode(
                                        cells[6], "Preeti"
                                    )
                                    zone = mapper.map_to_unicode(
                                        cells[7], "Preeti"
                                    )
                                    district = mapper.map_to_unicode(
                                        cells[8], "Preeti"
                                    )
                                    file_number = cells[1]
                                    stable_key = "|".join(
                                        value.casefold()
                                        for value in (
                                            file_number,
                                            firm,
                                            address,
                                            district,
                                        )
                                    )
                                    rows_by_key[stable_key] = {
                                        "id": "{}-{}-{}".format(
                                            file_id, file_number or cells[0], cells[0]
                                        ),
                                        "name": firm,
                                        "address": ", ".join(
                                            value
                                            for value in (
                                                address,
                                                district,
                                                zone,
                                                region,
                                                "Nepal",
                                            )
                                            if value
                                        ),
                                        "municipality": district,
                                        "region": region,
                                        "appointment_date_bs": cells[2],
                                        "file_number": file_number,
                                        "fuel_products": cells[10]
                                        if len(cells) > 10
                                        else "",
                                        "source_pdf_file_id": file_id,
                                        "source_pdf_page": page_number,
                                        "personal_fields_discarded": [
                                            "proprietor_name",
                                            "PAN",
                                            "personal_contact",
                                        ],
                                    }
                    self.progress.payload["message"] = (
                        "NOC dealer PDFs {}/{}; {} privacy-minimized rows".format(
                            province_index, len(province_ids), len(rows_by_key)
                        )
                    )
                    self.progress.write()
                parsed = {"PTR": list(rows_by_key.values())}
            elif parser == "pertamina_brightspace":
                base_url = str(
                    source.options.get(
                        "base_url", "https://brightspace.pertamina.com"
                    )
                ).rstrip("/")
                headers = {
                    "X-Requested-With": "XMLHttpRequest",
                    "Referer": source.entry_url,
                }
                city_rows: Dict[str, Dict[str, Any]] = {}
                alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                search_terms = [
                    first + second for first in alphabet for second in alphabet
                ]
                for index, term in enumerate(search_terms, start=1):
                    response = client.save(
                        base_url + "/list/regencies",
                        shared / "regencies" / "{}.json".format(term),
                        params={"q[term]": term, "idProvince": ""},
                        headers=headers,
                    )
                    payload = json.loads(
                        response.path.read_text(encoding="utf-8-sig")
                    )
                    candidates = (
                        payload.get("payload") if isinstance(payload, Mapping) else None
                    )
                    if not isinstance(candidates, list):
                        raise ValueError(
                            "SCHEMA_CHANGED: Brightspace regency search has no payload list"
                        )
                    for item in candidates:
                        if isinstance(item, Mapping) and normalize_text(item.get("id")):
                            city_rows[normalize_text(item["id"])] = dict(item)
                    raw_files.extend([response.path, response.headers_path])
                    if index % 100 == 0:
                        self.progress.payload["message"] = (
                            "Brightspace regency discovery {}/{}; {} unique".format(
                                index, len(search_terms), len(city_rows)
                            )
                        )
                        self.progress.write()
                minimum_cities = int(source.options.get("minimum_cities", 400))
                if len(city_rows) < minimum_cities:
                    raise ValueError(
                        "COUNT_MISMATCH: Brightspace discovered {} cities, expected at least {}".format(
                            len(city_rows), minimum_cities
                        )
                    )
                listing_rows: Dict[str, Dict[str, Any]] = {}
                for city_index, (city_id, city) in enumerate(
                    sorted(city_rows.items()), start=1
                ):
                    page_number = 1
                    while True:
                        response = client.save(
                            base_url + "/list/spbu/items",
                            shared
                            / "listings"
                            / "{:04d}_page_{:03d}.json".format(
                                city_index, page_number
                            ),
                            params={"IdKota": city_id, "Page": page_number},
                            headers=headers,
                        )
                        payload = json.loads(
                            response.path.read_text(encoding="utf-8-sig")
                        )
                        items = (
                            payload.get("items")
                            if isinstance(payload, Mapping)
                            else None
                        )
                        if not isinstance(items, list):
                            raise ValueError(
                                "SCHEMA_CHANGED: Brightspace station listing has no items list"
                            )
                        for item in items:
                            if not isinstance(item, Mapping):
                                continue
                            detail_id = normalize_text(item.get("idAgent_PK"))
                            if detail_id:
                                mapped = dict(item)
                                mapped["_discovered_city_id"] = city_id
                                mapped["_discovered_city_name"] = city.get("text", "")
                                listing_rows[detail_id] = mapped
                        raw_files.extend([response.path, response.headers_path])
                        total_pages = int(payload.get("totalPages") or 1)
                        if page_number >= total_pages:
                            break
                        page_number += 1
                    if city_index % 100 == 0:
                        self.progress.payload["message"] = (
                            "Brightspace city listings {}/{}; {} unique stations".format(
                                city_index, len(city_rows), len(listing_rows)
                            )
                        )
                        self.progress.write()
                rows = []
                for detail_index, (detail_id, listing_row) in enumerate(
                    sorted(listing_rows.items()), start=1
                ):
                    detail = client.save(
                        base_url + "/detail/spbu",
                        shared / "details" / "{:05d}.html".format(detail_index),
                        params={"id": detail_id},
                        headers={"Referer": source.entry_url},
                    )
                    rows.append(
                        StaticHtmlAdapter.parse_brightspace_detail(
                            detail.path.read_text(
                                encoding="utf-8", errors="replace"
                            ),
                            detail_id,
                            listing_row,
                        )
                    )
                    raw_files.extend([detail.path, detail.headers_path])
                    if detail_index % 100 == 0:
                        self.progress.payload["message"] = (
                            "Brightspace details {}/{}".format(
                                detail_index, len(listing_rows)
                            )
                        )
                        self.progress.write()
                parsed = {"PTR": rows}
            elif parser == "bhpetrol":
                max_pages = int(source.options.get("max_pages", 50))
                discovered_pages = StaticHtmlAdapter.bhpetrol_page_numbers(html)
                if not discovered_pages:
                    raise ValueError("SCHEMA_CHANGED: BHPetrol pagination is absent")
                last_page = max(discovered_pages)
                if last_page > max_pages:
                    raise ValueError(
                        "COUNT_MISMATCH: BHPetrol advertised page count exceeds configured maximum"
                    )
                page_rows = StaticHtmlAdapter.bhpetrol_page_rows(html)
                page_hashes = {hashlib.sha256(html.encode("utf-8")).hexdigest()}
                for page_number in range(2, last_page + 1):
                    listing = client.save(
                        source.entry_url
                        + ("&" if "?" in source.entry_url else "?")
                        + "query-20-page={}".format(page_number),
                        shared / "listings" / "page_{:02d}.html".format(page_number),
                    )
                    page_html = listing.path.read_text(
                        encoding="utf-8", errors="replace"
                    )
                    page_hash = hashlib.sha256(page_html.encode("utf-8")).hexdigest()
                    if page_hash in page_hashes:
                        raise ValueError(
                            "COUNT_MISMATCH: duplicate BHPetrol pagination response"
                        )
                    page_hashes.add(page_hash)
                    page_rows.extend(StaticHtmlAdapter.bhpetrol_page_rows(page_html))
                    raw_files.extend([listing.path, listing.headers_path])
                unique_rows = {
                    normalize_text(row.get("id")): row
                    for row in page_rows
                    if normalize_text(row.get("id"))
                }
                if len(unique_rows) != len(page_rows):
                    raise ValueError(
                        "COUNT_MISMATCH: BHPetrol record IDs are duplicated across pages"
                    )
                parsed = {"PTR": list(unique_rows.values())}
            elif parser == "evone_public_list":
                parsed = {"EV": StaticHtmlAdapter.parse_evone_public_list(html)}
            elif parser == "single_station_article":
                parsed = {
                    facilities[0]: [
                        StaticHtmlAdapter.parse_single_station_article(
                            html,
                            list(source.options.get("expected_tokens", [])),
                            dict(source.options.get("station_row", {})),
                        )
                    ]
                }
            elif parser == "tls_anp_current_grants":
                listing_pages = [html]
                max_pages = int(source.options.get("max_pages", 5))
                for page_number in range(2, max_pages + 1):
                    listing = client.save(
                        source.entry_url.rstrip("/")
                        + "/page/{}/".format(page_number),
                        shared / "listings" / "page_{:02d}.html".format(page_number),
                    )
                    listing_pages.append(
                        listing.path.read_text(encoding="utf-8", errors="replace")
                    )
                    raw_files.extend([listing.path, listing.headers_path])
                links = sorted(
                    {
                        link
                        for page_html in listing_pages
                        for link in StaticHtmlAdapter.anp_grant_links(
                            page_html, source.entry_url
                        )
                    }
                )
                rows = []
                for index, link in enumerate(links, start=1):
                    detail = client.save(
                        link,
                        shared / "details" / "{:04d}.html".format(index),
                    )
                    rows.extend(
                        StaticHtmlAdapter.parse_anp_grant_detail(
                            detail.path.read_text(
                                encoding="utf-8", errors="replace"
                            ),
                            link,
                        )
                    )
                    raw_files.extend([detail.path, detail.headers_path])
                unique_rows = {
                    normalize_text(row.get("id") or row.get("detail_url")): row
                    for row in rows
                }
                parsed = {"PTR": list(unique_rows.values())}
            elif parser == "denko":
                parsed = {"PTR": StaticHtmlAdapter.parse_denko(html)}
            elif parser == "max_energy":
                parsed = {"PTR": StaticHtmlAdapter.parse_max_energy(html)}
            elif parser == "gas_south_vehicle_cng":
                parsed = {"CNG": StaticHtmlAdapter.parse_gas_south_vehicle_cng(html)}
            elif parser == "tls_anp_licensed_snapshot":
                parsed = {"PTR": StaticHtmlAdapter.parse_tls_anp_licensed_snapshot(html)}
            elif parser == "shell_singapore_model":
                parsed = {"PTR": StaticHtmlAdapter.parse_shell_singapore_model(html)}
            elif parser == "lao_state_fuel":
                rows = []
                province_count = int(source.options.get("province_count", 18))
                endpoint = str(
                    source.options.get(
                        "province_endpoint",
                        "https://www.laostatefuel.com/branch/filter/province/{province_id}",
                    )
                )
                for province_id in range(1, province_count + 1):
                    response = client.save(
                        endpoint.format(province_id=province_id),
                        shared
                        / "provinces"
                        / "province_{:02d}.json".format(province_id),
                    )
                    payload = json.loads(
                        response.path.read_text(encoding="utf-8", errors="replace")
                    )
                    if not isinstance(payload, list):
                        raise ValueError(
                            "SCHEMA_CHANGED: Lao State Fuel province response is not a list"
                        )
                    for item in payload:
                        province = dict(item.get("province") or {})
                        district = dict(item.get("district") or {})
                        station_name = (
                            item.get("name_en")
                            or item.get("name_lo")
                            or item.get("village_en")
                            or item.get("village_lo")
                        )
                        village = item.get("village_en") or item.get("village_lo") or ""
                        rows.append(
                            {
                                "id": item.get("id", ""),
                                "name": station_name,
                                "address": ", ".join(
                                    normalize_text(value)
                                    for value in (
                                        village,
                                        district.get("name_en") or district.get("name_lo"),
                                        province.get("name_en") or province.get("name_lo"),
                                    )
                                    if normalize_text(value)
                                ),
                                "municipality": district.get("name_en")
                                or district.get("name_lo")
                                or "",
                                "province": province.get("name_en")
                                or province.get("name_lo")
                                or "",
                                "latitude": item.get("lat", ""),
                                "longitude": item.get("lng", ""),
                                "telephone": item.get("telephone", ""),
                                "source_record_updated_at": item.get("updated_at", ""),
                            }
                        )
                    raw_files.extend([response.path, response.headers_path])
                unique_rows = {
                    normalize_text(row.get("id")): row
                    for row in rows
                    if normalize_text(row.get("id"))
                }
                parsed = {"PTR": list(unique_rows.values())}
            else:
                parsed = StaticHtmlAdapter.parse_npmc(html)
        results = []
        for facility_type in facilities:
            rows = parsed.get(facility_type, [])
            normalized = normalize_generic_rows(
                rows,
                run_id=self.run_id,
                country_name=country.name,
                iso3=country.iso3,
                facility_type=facility_type,
                source_id=source.source_id,
                source_table="",
                source_url=source.entry_url,
                source_updated_at=normalize_text(
                    source.options.get("source_updated_at", "")
                ),
            )
            result = self._write_standardized(
                country,
                source,
                facility_type,
                normalized,
                len(rows),
                raw_files=raw_files,
            )
            result.manifest.update(source_metrics)
            result.partial_network_only = True
            result.source_date_unknown = bool(
                source.options.get("source_date_unknown", True)
            )
            result.issues.append(
                _issue(
                    severity="WARNING",
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    code="PARTIAL_NETWORK_ONLY",
                    message="Static operator data represents a partial operator network only.",
                )
            )
            if not verify_ssl:
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code="TLS_CHAIN_UNVERIFIED",
                        message=(
                            "The official source was fetched with certificate-chain "
                            "verification disabled; response hashes and headers were preserved."
                        ),
                    )
                )
            minimum_rows = int(source.options.get("minimum_rows", 0))
            if len(rows) < minimum_rows:
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code="COVERAGE_LOW",
                        message="The parsed directory is below the configured minimum.",
                        evidence={"parsed_rows": len(rows), "minimum_rows": minimum_rows},
                    )
                )
            if source.options.get("historical_snapshot"):
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code="STALE_SOURCE",
                        message=(
                            "This address table is a historical licensing snapshot; "
                            "retain it until newer verified records supersede it and "
                            "do not infer current public access from the snapshot alone."
                        ),
                    )
                )
            self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_cne(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        with AcquisitionHttpClient() as client:
            payload = client.get_json(source.entry_url, params={"token": os.environ["CNE_TOKEN"]})
        rows = payload.get("data") if isinstance(payload, Mapping) else payload
        if not isinstance(rows, list):
            raise ValueError("SCHEMA_CHANGED: CNE response has no row list")
        results = []
        for facility_type in facilities:
            normalized = normalize_generic_rows(
                rows,
                run_id=self.run_id,
                country_name=country.name,
                iso3=country.iso3,
                facility_type=facility_type,
                source_id=source.source_id,
                source_table="",
                source_url=source.entry_url,
            )
            results.append(self._write_standardized(country, source, facility_type, normalized, len(rows)))
        return results

    def _run_arcgis(
        self, country: CountryConfig, source: SourceConfig, facilities: Sequence[str]
    ) -> List[SourceResult]:
        with AcquisitionHttpClient(timeout_sec=90.0) as client:
            if source.options.get("item_id"):
                item_id = str(source.options["item_id"])
                item = client.get_json(
                    "https://www.arcgis.com/sharing/rest/content/items/{}".format(item_id),
                    params={"f": "json"},
                )
                item_data = client.get_json(
                    "https://www.arcgis.com/sharing/rest/content/items/{}/data".format(item_id),
                    params={"f": "json"},
                )
                service_url = ArcGISAdapter.item_service_url(item, item_data)
                if not service_url:
                    raise ValueError("SCHEMA_CHANGED: ArcGIS item has no service URL")
            else:
                item = {}
                item_data = {}
                service_url = source.entry_url
            service = client.get_json(service_url, params={"f": "pjson"})
            layers = service.get("layers") or []
            layer_id = source.options.get("layer_id")
            if layer_id is None:
                name_regex = re.compile(str(source.options.get("layer_name_regex", ".*")), flags=re.I)
                selected_layer = next((layer for layer in layers if name_regex.search(str(layer.get("name", "")))), None)
                if selected_layer is None:
                    raise ValueError("ZERO_RESULTS: no ArcGIS layer matched")
                layer_id = selected_layer["id"]
            layer_url = "{}/{}".format(service_url.rstrip("/"), layer_id)
            layer = client.get_json(layer_url, params={"f": "pjson"})
            where_clause = str(source.options.get("where", "1=1")).strip() or "1=1"
            ids_payload = client.get_json(
                layer_url + "/query",
                params={"where": where_clause, "returnIdsOnly": "true", "f": "json"},
            )
            object_ids = ids_payload.get("objectIds") or []
            count_payload = client.get_json(
                layer_url + "/query",
                params={"where": where_clause, "returnCountOnly": "true", "f": "json"},
            )
            expected = int(count_payload.get("count", 0))
            chunks = ArcGISAdapter.oid_chunks(object_ids, int(layer.get("maxRecordCount", 1000)))
            features = []
            for chunk in chunks:
                payload = client.get_json(
                    layer_url + "/query",
                    params={
                        "objectIds": ",".join(str(value) for value in chunk),
                        "outFields": "*",
                        "returnGeometry": "true",
                        "outSR": 4326,
                        "f": "geojson",
                    },
                )
                features.extend(payload.get("features") or [])
                self.progress.payload["message"] = (
                    "ArcGIS {}: fetched {}/{} features.".format(
                        source.source_id, len(features), expected
                    )
                )
                self.progress.write()
        if expected != len(features) or len(object_ids) != len(features):
            raise ValueError(
                "COUNT_MISMATCH: ArcGIS count={}, ids={}, features={}".format(
                    expected, len(object_ids), len(features)
                )
            )
        rows = [ArcGISAdapter.feature_to_row(feature) for feature in features]
        results = []
        for facility_type in facilities:
            source_dir = self.run_dir / country.iso3 / facility_type / source.source_id
            raw_dir = source_dir / "raw"
            atomic_write_json(raw_dir / "item.json", item)
            atomic_write_json(raw_dir / "item_data.json", item_data)
            atomic_write_json(raw_dir / "service.json", service)
            atomic_write_json(raw_dir / "layer.json", layer)
            atomic_write_json(raw_dir / "features.geojson", {"type": "FeatureCollection", "features": features})
            result = self._write_standardized(
                country,
                source,
                facility_type,
                normalize_generic_rows(
                    rows,
                    run_id=self.run_id,
                    country_name=country.name,
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    source_table="",
                    source_url=layer_url,
                ),
                expected,
                raw_files=list(raw_dir.glob("*")),
            )
            result.manifest["arcgis_item_metadata"] = {
                key: item.get(key)
                for key in ("id", "owner", "created", "modified", "licenseInfo", "description", "url")
            }
            result.manifest["arcgis_where"] = where_clause
            result.partial_network_only = bool(
                source.options.get("partial_network_only", False)
            )
            result.source_date_unknown = bool(
                source.options.get("source_date_unknown", False)
            )
            if result.partial_network_only:
                result.issues.append(
                    _issue(
                        severity="WARNING",
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_id=source.source_id,
                        code="PARTIAL_NETWORK_ONLY",
                        message="This ArcGIS layer is a partial operational-purpose dataset, not a statutory full register.",
                    )
                )
            self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
            results.append(result)
        return results

    def _run_overture_region(
        self, groups: Sequence[Tuple[CountryConfig, SourceConfig, List[str]]]
    ) -> None:
        source = groups[0][1]
        scope_key = groups[0][0].iso3 if len(groups) == 1 else "REGION"
        shared = self.run_dir / "_shared" / source.source_id / scope_key
        raw_dir = shared / "raw"
        country_boundaries = {
            country.iso3: load_boundary(country.boundary_path)
            for country, _, _ in groups
        }
        country_query_bboxes = {
            iso3: _overture_query_bboxes(boundary)
            for iso3, boundary in country_boundaries.items()
        }
        query_bboxes = [
            bbox
            for country, _, _ in groups
            for bbox in country_query_bboxes[country.iso3]
        ]
        atomic_write_json(
            raw_dir / "query_bboxes.json",
            {
                "country_bboxes": country_query_bboxes,
                "antimeridian_safe": True,
            },
        )
        task_ids = {"{}_{}".format(country.iso3, source.source_id) for country, _, _ in groups}
        try:
            with AcquisitionHttpClient(timeout_sec=90.0) as client:
                release_id, assets, _ = OvertureAdapter.discover_release_assets(
                    client, query_bboxes, raw_dir
                )
            candidate_csv = shared / "parsed" / "regional_candidate_categories.csv"
            memory_limit = str(
                source.options.get("memory_limit", "2GB")
            )
            worker_threads = int(source.options.get("threads", 2))
            temp_directory = shared / "_tmp_duckdb"
            atomic_write_json(
                raw_dir / "resource_settings.json",
                {
                    "memory_limit": memory_limit,
                    "threads": worker_threads,
                    "temp_directory": str(
                        temp_directory.relative_to(self.config.repo_root)
                    ).replace("\\", "/"),
                },
            )
            context = mp.get_context("spawn")
            result_queue = context.Queue()
            worker = context.Process(
                target=_overture_extract_process,
                args=(
                    assets,
                    query_bboxes,
                    candidate_csv,
                    raw_dir / "schema.json",
                    raw_dir / "query.sql",
                    memory_limit,
                    worker_threads,
                    temp_directory,
                    result_queue,
                ),
            )
            maximum_runtime_sec = float(
                source.options.get("max_runtime_sec", 5400)
            )
            query_started = time.monotonic()
            worker.start()
            try:
                while worker.is_alive():
                    worker.join(timeout=20)
                    elapsed = time.monotonic() - query_started
                    self.progress.payload["message"] = (
                        "Overture regional candidate query is running for "
                        "{:.0f}s; STAC release and selected partitions are "
                        "checkpointed.".format(elapsed)
                    )
                    self.progress.payload["checkpoint_files"] = [
                        str(
                            (raw_dir / name).relative_to(
                                self.config.repo_root
                            )
                        ).replace("\\", "/")
                        for name in (
                            "stac_root.json",
                            "stac_places.json",
                            "stac_place_collection.json",
                            "stac_selected_items.json",
                            "query_bboxes.json",
                            "schema.json",
                            "query.sql",
                            "resource_settings.json",
                        )
                        if (raw_dir / name).exists()
                    ]
                    self.progress.write()
                    if elapsed >= maximum_runtime_sec and worker.is_alive():
                        worker.terminate()
                        worker.join(timeout=10)
                        if worker.is_alive():
                            worker.kill()
                            worker.join(timeout=10)
                        raise RuntimeError(
                            "TECHNICAL_TIMEOUT: Overture regional query "
                            "exceeded {:.0f}s".format(maximum_runtime_sec)
                        )
                try:
                    worker_result = result_queue.get(timeout=5)
                except queue.Empty as exc:
                    raise RuntimeError(
                        "Overture worker exited without a result "
                        "(exitcode={})".format(worker.exitcode)
                    ) from exc
                if not worker_result.get("ok"):
                    raise RuntimeError(
                        "{}: {}".format(
                            worker_result.get("error_type", "OvertureError"),
                            worker_result.get("error_message", ""),
                        )
                    )
                raw_count = int(worker_result["row_count"])
            finally:
                if worker.is_alive():
                    worker.terminate()
                    worker.join(timeout=10)
                result_queue.close()
                result_queue.join_thread()
            with candidate_csv.open("r", encoding="utf-8", newline="") as handle:
                candidate_rows = [dict(row) for row in csv.DictReader(handle)]
            category_counts: Dict[str, int] = defaultdict(int)
            for row in candidate_rows:
                category = normalize_text(
                    row.get("taxonomy_primary") or row.get("category_primary") or row.get("basic_category")
                )
                category_counts[category] += 1
            write_csv(
                shared / "qa" / "candidate_category_counts.csv",
                ["category", "row_count", "allowlisted_ptr", "allowlisted_ev"],
                [
                    {
                        "category": category,
                        "row_count": count,
                        "allowlisted_ptr": category.lower() in OvertureAdapter.ALLOWLIST["PTR"],
                        "allowlisted_ev": category.lower() in OvertureAdapter.ALLOWLIST["EV"],
                    }
                    for category, count in sorted(category_counts.items())
                ],
            )
            for country, _, facilities in groups:
                country_candidate_rows = [
                    row
                    for row in candidate_rows
                    if any(
                        _within_bbox(
                            row.get("longitude"),
                            row.get("latitude"),
                            bbox[0],
                            bbox[1],
                            bbox[2],
                            bbox[3],
                        )
                        for bbox in country_query_bboxes[country.iso3]
                    )
                ]
                for facility_type in facilities:
                    source_dir = self.run_dir / country.iso3 / facility_type / source.source_id
                    normalized = normalize_overture_rows(
                        country_candidate_rows,
                        run_id=self.run_id,
                        country_name=country.name,
                        iso3=country.iso3,
                        facility_type=facility_type,
                        source_table=str((source_dir / "parsed" / "records_standardized.csv").relative_to(self.config.repo_root)).replace("\\", "/"),
                        release_id=release_id,
                    )
                    result = self._write_standardized(
                        country,
                        source,
                        facility_type,
                        normalized,
                        raw_count,
                        raw_files=[
                            raw_dir / "stac_root.json",
                            raw_dir / "stac_places.json",
                            raw_dir / "stac_place_collection.json",
                            raw_dir / "stac_selected_items.json",
                            raw_dir / "query_bboxes.json",
                            raw_dir / "schema.json",
                            raw_dir / "query.sql",
                            raw_dir / "resource_settings.json",
                            candidate_csv,
                        ],
                    )
                    result.manifest["overture_release_id"] = release_id
                    result.manifest["overture_query_bboxes"] = country_query_bboxes[
                        country.iso3
                    ]
                    result.manifest["candidate_category_counts"] = category_counts
                    self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
                    self.results.append(result)
            for task_id in sorted(task_ids):
                self.progress.advance(task_id, "completed", "{} finished".format(task_id))
        except Exception as exc:
            for country, _, facilities in groups:
                for facility_type in facilities:
                    result = self._failed_result(country, source, facility_type, exc)
                    self._finalize_result(result)
                    self.results.append(result)
            for task_id in sorted(task_ids):
                self.progress.advance(task_id, "failed", "{} failed".format(task_id), str(exc))

    def _write_standardized(
        self,
        country: CountryConfig,
        source: SourceConfig,
        facility_type: str,
        rows: List[Dict[str, Any]],
        raw_count: int,
        raw_files: Optional[Sequence[Path]] = None,
    ) -> SourceResult:
        source_dir = self.run_dir / country.iso3 / facility_type / source.source_id
        parsed_path = source_dir / "parsed" / "records_standardized.csv"
        source_table = str(parsed_path.relative_to(self.config.repo_root)).replace("\\", "/")
        for row in rows:
            row["source_station_table"] = source_table
        accepted, address_only, rejected = validate_coordinates(rows, country.boundary_path)
        write_csv(parsed_path, STANDARD_STATION_FIELDS, accepted)
        write_csv(source_dir / "parsed" / "address_only.csv", STANDARD_STATION_FIELDS, address_only)
        rejected_fields = STANDARD_STATION_FIELDS + ["coordinate_rejection_reason"]
        write_csv(source_dir / "qa" / "rejected_coordinates.csv", rejected_fields, rejected)
        result = SourceResult(
            source_id=source.source_id,
            country_iso3=country.iso3,
            facility_type=facility_type,
            status="completed" if accepted or address_only else "partial",
            source_dir=source_dir,
            record_count_raw=raw_count,
            record_count_parsed=len(rows),
            accepted_coordinate_rows=len(accepted),
            address_only_rows=len(address_only),
            rejected_coordinate_rows=len(rejected),
            output_files=[
                str(parsed_path.relative_to(self.config.repo_root)).replace("\\", "/"),
                str((source_dir / "parsed" / "address_only.csv").relative_to(self.config.repo_root)).replace("\\", "/"),
                str((source_dir / "qa" / "rejected_coordinates.csv").relative_to(self.config.repo_root)).replace("\\", "/"),
            ],
        )
        if not rows:
            result.issues.append(
                _issue(
                    severity="WARNING",
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    code="ZERO_RESULTS",
                    message="Source succeeded but produced zero parsed station records.",
                )
            )
        if address_only:
            result.issues.append(
                _issue(
                    severity="WARNING",
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    code="MISSING_COORDINATES",
                    message="Some records have an address but no usable coordinates.",
                    evidence={"address_only_rows": len(address_only)},
                )
            )
        if rejected:
            result.issues.append(
                _issue(
                    severity="WARNING",
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    code="OUT_OF_COUNTRY_COORDINATE",
                    message="Some coordinates were invalid or outside the local ADM0 boundary.",
                    evidence={"rejected_coordinate_rows": len(rejected)},
                )
            )
        if not accepted and rows:
            result.issues.append(
                _issue(
                    severity="WARNING",
                    iso3=country.iso3,
                    facility_type=facility_type,
                    source_id=source.source_id,
                    code="MISSING_COORDINATES",
                    message="No parsed record has an accepted in-country coordinate.",
                )
            )
        result.manifest["raw_files"] = [
            str(path.relative_to(self.config.repo_root)).replace("\\", "/")
            for path in (raw_files or [])
            if path.exists()
        ]
        self._materialize_source_table(country, source, facility_type, accepted)
        self._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
        return result

    def _materialize_source_table(
        self,
        country: CountryConfig,
        source: SourceConfig,
        facility_type: str,
        accepted: List[Dict[str, Any]],
    ) -> None:
        if not accepted:
            return
        stations_dir = self.config.region_root / country.iso3 / facility_type / "Stations"
        output = stations_dir / "stations_{}_{}_{}_standardized.csv".format(
            country.iso3.lower(), facility_type.lower(), source.source_id.lower()
        )
        if output.exists() and not self.overwrite:
            raise FileExistsError(
                "Refusing to overwrite generated source table without --overwrite: {}".format(output)
            )
        previous_rows = 0
        if output.exists():
            with output.open("r", encoding="utf-8-sig", newline="") as handle:
                previous_rows = max(0, sum(1 for _ in handle) - 1)
            if previous_rows > 0 and not accepted:
                raise ValueError("Refusing empty overwrite of {}".format(output))
        write_csv(output, STANDARD_STATION_FIELDS, accepted)

    def _finalize_result(
        self,
        result: SourceResult,
        *,
        entry_url: str = "",
        auth_mode: str = "none",
    ) -> None:
        result.source_dir.mkdir(parents=True, exist_ok=True)
        declared_raw_paths = list(result.manifest.get("raw_files", [])) + list(
            result.manifest.get("shared_raw_paths", [])
        )
        raw_files = [
            self.config.repo_root / path
            for path in dict.fromkeys(declared_raw_paths)
            if (self.config.repo_root / path).is_file()
        ]
        raw_hashes = {str(path.relative_to(self.config.repo_root)).replace("\\", "/"): sha256_file(path) for path in raw_files}
        result.manifest.update(
            {
                "source_id": result.source_id,
                "country_iso3": result.country_iso3,
                "facility_type": result.facility_type,
                "status": result.status,
                "retrieved_at_utc": utc_now(),
                "entry_url": sanitize_url(entry_url),
                "resolved_download_url": "",
                "auth_mode": auth_mode,
                "http_statuses": [],
                "etag": None,
                "last_modified": None,
                "content_type": "",
                "raw_sha256": raw_hashes,
                "record_count_raw": result.record_count_raw,
                "record_count_parsed": result.record_count_parsed,
                "accepted_coordinate_rows": result.accepted_coordinate_rows,
                "address_only_rows": result.address_only_rows,
                "rejected_coordinate_rows": result.rejected_coordinate_rows,
                "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
                "script_git_commit": git_commit_or_unknown(self.config.repo_root),
                "license_or_permission": result.manifest.get("license_or_permission", ""),
                "partial_network_only": result.partial_network_only,
                "source_date_unknown": result.source_date_unknown,
                "output_files": result.output_files,
                "exec_plan_path": self.config.exec_plan_path,
                "notes": [],
            }
        )
        atomic_write_json(result.source_dir / "source_manifest.json", result.manifest)
        write_jsonl(result.source_dir / "issues.jsonl", [issue.as_dict() for issue in result.issues])
        qa = {
            "schema_version": "1.0",
            "task_id": "{}_{}_{}_{}".format(
                self.run_id, result.country_iso3.lower(), result.facility_type.lower(), result.source_id
            ),
            "stage": "station_source_acquisition",
            "country_code": result.country_iso3,
            "region_group": self.config.region_group,
            "station_type": result.facility_type,
            "created_at_utc": utc_now(),
            "input_files": list(
                dict.fromkeys(
                    list(result.manifest.get("raw_files", []))
                    + list(result.manifest.get("shared_raw_paths", []))
                )
            ),
            "output_files": result.output_files,
            "input_row_count": result.record_count_raw,
            "output_row_count": result.record_count_parsed,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": result.rejected_coordinate_rows,
            "duplicate_count": 0,
            "warning_count": sum(issue.severity == "WARNING" for issue in result.issues),
            "error_count": sum(issue.severity == "ERROR" for issue in result.issues),
            "notes": [issue.message for issue in result.issues],
            "raw_station_rows": result.record_count_raw,
            "standardized_station_rows": result.record_count_parsed,
            "deleted_or_merged_rows": 0,
            "suspected_repetition_merged": 0,
            "encoding_used": "source-specific; see manifest",
            "coordinate_validation_method": "WGS84 range plus local ADM0 covers",
            "station_location_manifest_path": "",
            "accepted_coordinate_rows": result.accepted_coordinate_rows,
            "rejected_coordinate_rows": result.rejected_coordinate_rows,
            "address_only_pending_rows": result.address_only_rows,
            "exec_plan_path": self.config.exec_plan_path,
        }
        atomic_write_json(result.source_dir / "qa_summary.json", qa)

    def _write_pending_tables(self) -> None:
        grouped: Dict[Tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
        for result in self.results:
            address_path = result.source_dir / "parsed" / "address_only.csv"
            if not address_path.is_file():
                continue
            with address_path.open("r", encoding="utf-8-sig", newline="") as handle:
                grouped[(result.country_iso3, result.facility_type)].extend(csv.DictReader(handle))
        for (iso3, facility_type), rows in grouped.items():
            if not rows:
                continue
            output = (
                self.config.region_root
                / iso3
                / facility_type
                / "Stations"
                / "stations_{}_{}_address_only_pending_geocode.csv".format(iso3.lower(), facility_type.lower())
            )
            if output.exists() and not self.overwrite:
                continue
            write_csv(output, STANDARD_STATION_FIELDS, rows)

    def _write_reports(self) -> None:
        all_issues = [issue.as_dict() for result in self.results for issue in result.issues]
        write_jsonl(self.run_dir / "all_issues.jsonl", all_issues)
        counts = []
        coverage = []
        for result in self.results:
            counts.append(
                {
                    "country_iso3": result.country_iso3,
                    "facility_type": result.facility_type,
                    "source_id": result.source_id,
                    "status": result.status,
                    "record_count_raw": result.record_count_raw,
                    "record_count_parsed": result.record_count_parsed,
                    "accepted_coordinate_rows": result.accepted_coordinate_rows,
                    "address_only_rows": result.address_only_rows,
                    "rejected_coordinate_rows": result.rejected_coordinate_rows,
                    "partial_network_only": result.partial_network_only,
                }
            )
            denominator = result.record_count_parsed
            coverage.append(
                {
                    "country_iso3": result.country_iso3,
                    "facility_type": result.facility_type,
                    "source_id": result.source_id,
                    "parsed_rows": denominator,
                    "coordinate_rows": result.accepted_coordinate_rows,
                    "coordinate_coverage": (
                        round(result.accepted_coordinate_rows / denominator, 6) if denominator else ""
                    ),
                    "address_only_rows": result.address_only_rows,
                    "rejected_coordinate_rows": result.rejected_coordinate_rows,
                }
            )
        write_csv(
            self.run_dir / "counts_by_country_source.csv",
            [
                "country_iso3",
                "facility_type",
                "source_id",
                "status",
                "record_count_raw",
                "record_count_parsed",
                "accepted_coordinate_rows",
                "address_only_rows",
                "rejected_coordinate_rows",
                "partial_network_only",
            ],
            counts,
        )
        write_csv(
            self.run_dir / "coordinate_coverage.csv",
            [
                "country_iso3",
                "facility_type",
                "source_id",
                "parsed_rows",
                "coordinate_rows",
                "coordinate_coverage",
                "address_only_rows",
                "rejected_coordinate_rows",
            ],
            coverage,
        )
        status_counts: Dict[str, int] = defaultdict(int)
        for result in self.results:
            status_counts[result.status] += 1
        obtained_coordinates = sum(result.accepted_coordinate_rows for result in self.results)
        address_only = sum(result.address_only_rows for result in self.results)
        summary = [
            "# {} station acquisition run `{}`".format(self.config.region_group, self.run_id),
            "",
            "- Generated at: `{}`".format(utc_now()),
            "- Source task results: `{}`".format(len(self.results)),
            "- Status counts: `{}`".format(dict(sorted(status_counts.items()))),
            "- Accepted coordinate-bearing source rows: `{}`".format(obtained_coordinates),
            "- Address-only pending-geocode rows: `{}`".format(address_only),
            "- Issues: `{}`".format(len(all_issues)),
            "",
            "The counts are source records, not deduplicated national station totals. Operator-only sources are marked separately.",
            "",
            "## Required result distinctions",
            "",
            "- Successfully obtained with coordinates: see `coordinate_coverage.csv` where `coordinate_rows > 0`.",
            "- Successfully obtained with address only: see `address_only_rows > 0`.",
            "- Partial operator networks: see `partial_network_only = True`.",
            "- Stale sources, authorization blocks, and no-result sources: see `all_issues.jsonl`.",
            "- No source result is interpreted as proof that a country has zero stations.",
            "",
        ]
        atomic_write_text(self.run_dir / "summary.md", "\n".join(summary))
        qa = {
            "schema_version": "1.0",
            "task_id": self.run_id,
            "stage": "station_source_acquisition",
            "country_code": "MULTI",
            "region_group": self.config.region_group,
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": [
                str((self.config.config_dir / "task_manifest.csv").relative_to(self.config.repo_root)).replace("\\", "/"),
                str((self.config.config_dir / "sources.yaml").relative_to(self.config.repo_root)).replace("\\", "/"),
            ],
            "output_files": self._report_paths(),
            "input_row_count": len(self.config.tasks),
            "output_row_count": len(self.results),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": sum(result.rejected_coordinate_rows for result in self.results),
            "duplicate_count": 0,
            "warning_count": sum(
                issue.severity == "WARNING" for result in self.results for issue in result.issues
            ),
            "error_count": sum(issue.severity == "ERROR" for result in self.results for issue in result.issues),
            "notes": [],
            "raw_station_rows": sum(result.record_count_raw for result in self.results),
            "standardized_station_rows": sum(result.record_count_parsed for result in self.results),
            "deleted_or_merged_rows": 0,
            "suspected_repetition_merged": 0,
            "encoding_used": "source-specific manifests",
            "coordinate_validation_method": "WGS84 range plus local ADM0 covers",
            "station_location_manifest_path": "",
            "accepted_coordinate_rows": sum(result.accepted_coordinate_rows for result in self.results),
            "rejected_coordinate_rows": sum(result.rejected_coordinate_rows for result in self.results),
            "address_only_pending_rows": sum(result.address_only_rows for result in self.results),
            "exec_plan_path": self.config.exec_plan_path,
        }
        atomic_write_json(self.run_dir / "acquisition.qa.json", qa)

    def _report_paths(self) -> List[str]:
        return [
            str((self.run_dir / filename).relative_to(self.config.repo_root)).replace("\\", "/")
            for filename in (
                "summary.md",
                "all_issues.jsonl",
                "counts_by_country_source.csv",
                "coordinate_coverage.csv",
                "acquisition.progress.json",
                "acquisition.qa.json",
            )
        ]
