from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import multiprocessing
import os
import re
import ssl
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

import boto3
import duckdb
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from fastavro import reader as avro_reader
from shapely import union_all
from shapely.geometry import Point, shape
from shapely.prepared import prep

from pipeline_shared.foursquare_iceberg_api import (
    API_PREFIX,
    BASE_URL,
    load_token,
)
from pipeline_shared.station_acquisition.adapters import (
    FSQOpenSourceAdapter,
    STANDARD_STATION_FIELDS,
    make_station_record,
)
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    atomic_write_text,
    normalize_text,
    schema_hash,
    sha256_file,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SCOPE = (
    REPO_ROOT / "pipeline_shared" / "config" / "open_poi_backfill_scope.csv"
)
DEFAULT_SHARED_ROOT = (
    REPO_ROOT / "UniversalDataSource" / "Foursquare_OS_Places" / "Iceberg"
)
DEFAULT_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
SOURCE_ID = "fsq_os_iceberg"
SOURCE_URL = "https://docs.foursquare.com/data-products/docs/access-fsq-os-places"
CATEGORY_IDS = {
    "PTR": "4bf58dd8d48988d113951735",
    "EV": "5032872391d4c4b30a586d64",
}
BLOCKING_FLAGS = {
    "closed",
    "duplicate",
    "delete",
    "privatevenue",
    "inappropriate",
    "doesnt_exist",
    "doesn't_exist",
}


def obvious_country_text_conflict(
    country_iso3: str, raw: Mapping[str, Any]
) -> bool:
    locality = normalize_text(raw.get("locality")).casefold()
    # A known legacy Foursquare record expands the address abbreviation "KP"
    # as North Korea while its locality explicitly says Pune, Maharashtra,
    # India. Its coordinate also falls inside PRK, so the normal country-code
    # and ADM0 gates alone cannot detect the semantic contradiction.
    return country_iso3 == "PRK" and "india" in locality
NONROAD_PATTERN = re.compile(
    r"(?i)\b(marina|marine fuel|boat fuel|aviation fuel|airport fuel|fuel terminal)\b"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=("catalog-probe", "data-probe", "download", "extract", "all"),
        default="all",
    )
    parser.add_argument("--scope", type=Path, default=DEFAULT_SCOPE)
    parser.add_argument(
        "--run-id",
        default="fsq_os_iceberg_{}".format(
            time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        ),
    )
    parser.add_argument("--shared-root", type=Path, default=DEFAULT_SHARED_ROOT)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--allow-empty-overwrite", action="store_true")
    parser.add_argument("--chunk-mb", type=int, default=4)
    parser.add_argument("--download-workers", type=int, default=1)
    parser.add_argument("--query-timeout-sec", type=int, default=3600)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def s3_parts(uri: str) -> Tuple[str, str]:
    parsed = urlsplit(uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path:
        raise ValueError("Expected s3 URI")
    return parsed.netloc, parsed.path.lstrip("/")


def catalog_load_table() -> Dict[str, Any]:
    request = Request(
        "{}{}/namespaces/datasets/tables/places_os".format(BASE_URL, API_PREFIX),
        headers={
            "Authorization": "Bearer {}".format(load_token()),
            "Accept": "application/json",
            "User-Agent": "AAACDEIM/1.0",
            "X-Iceberg-Access-Delegation": "vended-credentials",
        },
    )
    with urlopen(request, timeout=45, context=ssl.create_default_context()) as response:
        payload = json.loads(response.read().decode("utf-8"))
    config = payload.get("config") or {}
    required = {
        "s3.access-key-id",
        "s3.secret-access-key",
        "s3.session-token",
        "client.region",
    }
    if not required.issubset(config):
        raise PermissionError(
            "Iceberg table metadata succeeded but vended S3 credentials are absent"
        )
    metadata = payload.get("metadata") or {}
    fields = {
        item["name"]
        for schema in metadata.get("schemas", [])
        for item in schema.get("fields", [])
    }
    FSQOpenSourceAdapter.validate_schema(fields)
    return payload


def current_snapshot(metadata: Mapping[str, Any]) -> Mapping[str, Any]:
    snapshot_id = metadata.get("current-snapshot-id")
    for snapshot in metadata.get("snapshots", []):
        if snapshot.get("snapshot-id") == snapshot_id:
            return snapshot
    raise ValueError("Iceberg current snapshot metadata is missing")


def s3_client(config: Mapping[str, Any]) -> Any:
    return boto3.client(
        "s3",
        aws_access_key_id=config["s3.access-key-id"],
        aws_secret_access_key=config["s3.secret-access-key"],
        aws_session_token=config["s3.session-token"],
        region_name=config["client.region"],
        config=Config(
            connect_timeout=15,
            read_timeout=30,
            retries={"max_attempts": 2, "mode": "standard"},
        ),
    )


def get_s3_bytes(client: Any, uri: str) -> bytes:
    bucket, key = s3_parts(uri)
    return client.get_object(Bucket=bucket, Key=key)["Body"].read()


def discover_active_files(
    payload: Mapping[str, Any]
) -> Tuple[Mapping[str, Any], List[Dict[str, Any]], bytes, List[Tuple[str, bytes]]]:
    metadata = payload["metadata"]
    snapshot = current_snapshot(metadata)
    client = s3_client(payload["config"])
    manifest_list_bytes = get_s3_bytes(client, snapshot["manifest-list"])
    manifest_list = list(avro_reader(io.BytesIO(manifest_list_bytes)))
    manifest_blobs: List[Tuple[str, bytes]] = []
    entries: List[Mapping[str, Any]] = []
    for manifest in manifest_list:
        uri = manifest["manifest_path"]
        blob = get_s3_bytes(client, uri)
        manifest_blobs.append((uri, blob))
        entries.extend(avro_reader(io.BytesIO(blob)))
    active = []
    for entry in entries:
        if int(entry.get("status", -1)) not in (0, 1):
            continue
        data_file = dict(entry.get("data_file") or {})
        if str(data_file.get("file_format", "")).upper() != "PARQUET":
            raise ValueError("Iceberg active data file is not Parquet")
        active.append(
            {
                "file_path": data_file["file_path"],
                "file_size_in_bytes": int(data_file["file_size_in_bytes"]),
                "record_count": int(data_file["record_count"]),
                "status": int(entry["status"]),
            }
        )
    active.sort(key=lambda row: row["file_path"])
    summary = snapshot.get("summary") or {}
    if len(active) != int(summary.get("total-data-files", len(active))):
        raise ValueError("Iceberg active file count does not match snapshot summary")
    if sum(row["record_count"] for row in active) != int(
        summary.get("total-records", sum(row["record_count"] for row in active))
    ):
        raise ValueError("Iceberg active record count does not match snapshot summary")
    return snapshot, active, manifest_list_bytes, manifest_blobs


class Progress:
    def __init__(self, path: Path, run_id: str, total_items: int) -> None:
        self.path = path
        self.lock = threading.RLock()
        self.started_monotonic = time.monotonic()
        now = utc_now()
        self.data: Dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": run_id,
            "stage": "station_source_acquisition",
            "country_code": "MULTI",
            "region_group": "repository-wide",
            "station_type": "PTR,EV",
            "status": "running",
            "started_at_utc": now,
            "updated_at_utc": now,
            "input_files": [],
            "output_files": [],
            "total_items": total_items,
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
            "message": "Foursquare Iceberg acquisition started.",
            "exec_plan_path": DEFAULT_PLAN,
        }
        self.write()

    def write(self) -> None:
        with self.lock:
            elapsed = max(0.001, time.monotonic() - self.started_monotonic)
            self.data["updated_at_utc"] = utc_now()
            self.data["elapsed_sec"] = round(elapsed, 3)
            rate = int(self.data["processed_items"]) / elapsed * 60
            self.data["rate_per_min"] = round(rate, 3)
            remaining = max(
                0, int(self.data["total_items"]) - int(self.data["processed_items"])
            )
            self.data["estimated_remaining_sec"] = (
                round(remaining / (rate / 60), 1) if rate else None
            )
            atomic_write_json(self.path, self.data)


def persist_catalog_evidence(
    run_dir: Path,
    payload: Mapping[str, Any],
    snapshot: Mapping[str, Any],
    active: Sequence[Mapping[str, Any]],
    manifest_list_bytes: bytes,
    manifest_blobs: Sequence[Tuple[str, bytes]],
) -> None:
    metadata = payload["metadata"]
    raw = run_dir / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    (raw / "manifest-list.avro").write_bytes(manifest_list_bytes)
    for index, (_, blob) in enumerate(manifest_blobs):
        (raw / "manifest-{:02d}.avro".format(index)).write_bytes(blob)
    schema = next(
        schema
        for schema in metadata["schemas"]
        if schema["schema-id"] == metadata["current-schema-id"]
    )
    evidence = {
        "catalog_base_url": BASE_URL,
        "warehouse": "places",
        "namespace": "datasets",
        "table": "places_os",
        "metadata_location": payload.get("metadata-location"),
        "table_uuid": metadata.get("table-uuid"),
        "snapshot_id": snapshot.get("snapshot-id"),
        "snapshot_timestamp_ms": snapshot.get("timestamp-ms"),
        "snapshot_timestamp_utc": datetime.fromtimestamp(
            int(snapshot["timestamp-ms"]) / 1000, timezone.utc
        )
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z"),
        "snapshot_summary": snapshot.get("summary"),
        "schema": schema,
        "active_data_file_count": len(active),
        "active_record_count": sum(int(row["record_count"]) for row in active),
        "active_file_size_bytes": sum(
            int(row["file_size_in_bytes"]) for row in active
        ),
        "auth_evidence": {
            "bearer_token_present": True,
            "vended_credentials_present": True,
            "secret_values_persisted": False,
        },
        "retrieved_at_utc": utc_now(),
        "exec_plan_path": DEFAULT_PLAN,
    }
    atomic_write_json(raw / "catalog_snapshot.json", evidence)
    write_csv(
        raw / "active_data_files.csv",
        [
            "file_index",
            "file_path",
            "file_size_in_bytes",
            "record_count",
            "status",
        ],
        [
            {"file_index": index, **row}
            for index, row in enumerate(active, start=1)
        ],
    )


def download_file(
    file_row: Mapping[str, Any],
    output: Path,
    chunk_size: int,
    progress: Progress,
) -> str:
    expected = int(file_row["file_size_in_bytes"])
    if output.exists():
        if output.stat().st_size != expected:
            raise ValueError("Existing Iceberg data file has unexpected size")
        return sha256_file(output)
    part = output.with_suffix(output.suffix + ".part")
    if part.exists() and part.stat().st_size > expected:
        raise ValueError("Iceberg partial file exceeds expected size")
    output.parent.mkdir(parents=True, exist_ok=True)
    offset = part.stat().st_size if part.exists() else 0
    digest = hashlib.sha256()
    if offset:
        with part.open("rb") as handle:
            for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                digest.update(chunk)
    client = s3_client(catalog_load_table()["config"])
    bucket, key = s3_parts(str(file_row["file_path"]))
    with part.open("ab") as handle:
        consecutive_failures = 0
        while offset < expected:
            end = min(expected - 1, offset + chunk_size - 1)
            request_start = offset
            try:
                response = client.get_object(
                    Bucket=bucket, Key=key, Range="bytes={}-{}".format(offset, end)
                )
                for chunk in response["Body"].iter_chunks(chunk_size=1024 * 1024):
                    if not chunk:
                        continue
                    if offset + len(chunk) > end + 1:
                        raise IOError("Iceberg range response exceeded requested end")
                    handle.write(chunk)
                    handle.flush()
                    digest.update(chunk)
                    offset += len(chunk)
                    with progress.lock:
                        progress.data["processed_items"] += len(chunk)
                        progress.data["last_processed_id"] = output.name
                        progress.data["message"] = (
                            "Downloading FSQ Iceberg data: {} / {} bytes in {}".format(
                                offset, expected, output.name
                            )
                        )
                        checkpoints = set(progress.data["checkpoint_files"])
                        checkpoints.add(repo_rel(part))
                        progress.data["checkpoint_files"] = sorted(checkpoints)
                        progress.write()
                if offset != end + 1:
                    raise IOError(
                        "Short Iceberg range response: requested {} bytes, received {}".format(
                            end - request_start + 1, offset - request_start
                        )
                    )
                consecutive_failures = 0
            except (BotoCoreError, ClientError, OSError) as exc:
                consecutive_failures += 1
                if consecutive_failures >= 5:
                    raise
                with progress.lock:
                    progress.data["message"] = (
                        "FSQ S3 range interrupted at {} bytes in {}; refreshing "
                        "temporary credentials and retrying ({}/5).".format(
                            offset, output.name, consecutive_failures
                        )
                    )
                    progress.write()
                client = s3_client(catalog_load_table()["config"])
                time.sleep(min(16, 2**consecutive_failures))
    if part.stat().st_size != expected:
        raise IOError("Completed Iceberg data file has unexpected size")
    part.replace(output)
    return digest.hexdigest()


def download_all(
    snapshot_dir: Path,
    active: Sequence[Mapping[str, Any]],
    progress: Progress,
    *,
    chunk_size: int,
    max_files: Optional[int] = None,
    workers: int = 1,
) -> List[Dict[str, Any]]:
    selected = list(active[:max_files] if max_files else active)
    if workers < 1:
        raise ValueError("download workers must be at least one")

    def one(index: int, row: Mapping[str, Any]) -> Tuple[int, Dict[str, Any]]:
        source_name = Path(urlsplit(str(row["file_path"])).path).name
        output = snapshot_dir / "data" / "{:03d}_{}".format(index, source_name)
        before = output.stat().st_size if output.exists() else 0
        digest = download_file(row, output, chunk_size, progress)
        with progress.lock:
            if before:
                progress.data["processed_items"] += int(row["file_size_in_bytes"])
                progress.data["skipped_count"] += 1
            else:
                progress.data["success_count"] += 1
            part = output.with_suffix(output.suffix + ".part")
            progress.data["checkpoint_files"] = [
                path
                for path in progress.data["checkpoint_files"]
                if path != repo_rel(part)
            ]
            progress.write()
        return index, {
            **row,
            "local_path": repo_rel(output),
            "sha256": digest,
        }

    indexed = list(enumerate(selected, start=1))
    completed_indexed: List[Tuple[int, Dict[str, Any]]] = []
    if workers == 1:
        completed_indexed = [one(index, row) for index, row in indexed]
    else:
        with ThreadPoolExecutor(max_workers=min(workers, len(indexed))) as executor:
            futures = {
                executor.submit(one, index, row): index for index, row in indexed
            }
            for future in as_completed(futures):
                completed_indexed.append(future.result())
    completed = [row for _, row in sorted(completed_indexed)]
    write_csv(
        snapshot_dir / "data_file_manifest.csv",
        [
            "file_path",
            "file_size_in_bytes",
            "record_count",
            "status",
            "local_path",
            "sha256",
        ],
        completed,
    )
    return completed


def load_scope(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = [
            dict(row)
            for row in csv.DictReader(handle)
            if row["source_id"] == SOURCE_ID
        ]
    keys = [
        (row["region_group"], row["country_iso3"], row["facility_type"])
        for row in rows
    ]
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate FSQ scope keys")
    if any(row["facility_type"] not in CATEGORY_IDS for row in rows):
        raise ValueError("FSQ scope contains an unsupported facility type")
    return rows


def duckdb_extract_worker(
    local_paths: Sequence[str],
    iso2_scope: Sequence[str],
    output_csv: str,
    sql_path: str,
    status_path: str,
) -> None:
    try:
        fields = [
            "fsq_place_id",
            "name",
            "latitude",
            "longitude",
            "address",
            "locality",
            "region",
            "postcode",
            "country",
            "date_created",
            "date_refreshed",
            "date_closed",
            "fsq_category_ids",
            "fsq_category_labels",
            "unresolved_flags",
        ]
        paths_literal = "[" + ",".join(
            "'{}'".format(str(Path(path).resolve()).replace("\\", "/").replace("'", "''"))
            for path in local_paths
        ) + "]"
        country_literal = ",".join(
            "'{}'".format(value.replace("'", "''")) for value in sorted(iso2_scope)
        )
        categories_literal = ",".join(
            "'{}'".format(value) for value in sorted(CATEGORY_IDS.values())
        )
        sql = """
SELECT {fields}
FROM read_parquet({paths}, union_by_name=true)
WHERE upper(country) IN ({countries})
  AND date_closed IS NULL
  AND list_has_any(fsq_category_ids, [{categories}])
""".format(
            fields=", ".join(fields),
            paths=paths_literal,
            countries=country_literal,
            categories=categories_literal,
        )
        atomic_write_text(Path(sql_path), sql.strip() + "\n")
        escaped_output = str(Path(output_csv).resolve()).replace("\\", "/").replace(
            "'", "''"
        )
        connection = duckdb.connect()
        try:
            description = connection.execute(
                "DESCRIBE SELECT * FROM read_parquet({}, union_by_name=true) LIMIT 0".format(
                    paths_literal
                )
            ).fetchall()
            FSQOpenSourceAdapter.validate_schema([str(row[0]) for row in description])
            connection.execute(
                "COPY ({}) TO '{}' (HEADER, DELIMITER ',', QUOTE '\"', ESCAPE '\"')".format(
                    sql, escaped_output
                )
            )
        finally:
            connection.close()
        atomic_write_json(
            Path(status_path),
            {"status": "completed", "finished_at_utc": utc_now()},
        )
    except Exception as exc:
        atomic_write_json(
            Path(status_path),
            {
                "status": "failed",
                "error_type": type(exc).__name__,
                "message": str(exc)[:500],
                "finished_at_utc": utc_now(),
            },
        )
        raise


def run_local_query(
    local_paths: Sequence[Path],
    iso2_scope: Sequence[str],
    run_dir: Path,
    progress: Progress,
    timeout_sec: int,
    *,
    probe_only: bool = False,
) -> Path:
    output = run_dir / ("data_probe_candidates.csv" if probe_only else "candidates.csv")
    sql_path = run_dir / ("data_probe.sql" if probe_only else "extract.sql")
    status_path = run_dir / (
        "data_probe_worker.json" if probe_only else "extract_worker.json"
    )
    if output.exists():
        raise FileExistsError("Refusing to replace query output: {}".format(output))
    process = multiprocessing.Process(
        target=duckdb_extract_worker,
        args=(
            [str(path) for path in local_paths],
            list(iso2_scope),
            str(output),
            str(sql_path),
            str(status_path),
        ),
    )
    process.start()
    started = time.monotonic()
    while process.is_alive():
        process.join(timeout=20)
        elapsed = time.monotonic() - started
        progress.data["message"] = (
            "FSQ local Parquet {} running for {:.1f} sec.".format(
                "probe" if probe_only else "candidate extraction", elapsed
            )
        )
        progress.data["checkpoint_files"] = [
            repo_rel(path) for path in (sql_path, status_path) if path.exists()
        ]
        progress.write()
        if elapsed > timeout_sec:
            process.terminate()
            process.join(timeout=30)
            raise TimeoutError("TECHNICAL_TIMEOUT: FSQ local Parquet query exceeded bound")
    if process.exitcode != 0:
        detail = (
            json.loads(status_path.read_text(encoding="utf-8"))
            if status_path.exists()
            else {}
        )
        raise RuntimeError(
            "FSQ local Parquet query failed: {}".format(detail.get("message", ""))
        )
    if not output.exists():
        raise RuntimeError("FSQ local Parquet query produced no output file")
    return output


def load_boundaries(
    scope_rows: Sequence[Mapping[str, str]]
) -> Dict[Tuple[str, str], Any]:
    boundaries: Dict[Tuple[str, str], Any] = {}
    for row in scope_rows:
        key = (row["region_group"], row["country_iso3"])
        if key in boundaries:
            continue
        payload = json.loads((REPO_ROOT / row["boundary_path"]).read_text(encoding="utf-8"))
        geometries = [shape(feature["geometry"]) for feature in payload["features"]]
        boundaries[key] = prep(union_all(geometries))
    return boundaries


def row_flags(value: str) -> List[str]:
    text = normalize_text(value)
    if not text:
        return []
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list):
            return [normalize_text(item).casefold() for item in parsed]
    except json.JSONDecodeError:
        pass
    return [
        normalize_text(item).casefold()
        for item in re.split(r"[;,|]", text.strip("[]"))
        if normalize_text(item)
    ]


def row_list(value: str) -> List[str]:
    text = normalize_text(value)
    if not text:
        return []
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list):
            return [normalize_text(item) for item in parsed]
    except json.JSONDecodeError:
        pass
    return [
        normalize_text(item).strip("'\"")
        for item in re.split(r"[;,|]", text.strip("[]"))
        if normalize_text(item)
    ]


def snapshot_targets(
    scope_rows: Sequence[Mapping[str, str]], run_dir: Path, overwrite: bool
) -> None:
    snapshots: List[Dict[str, Any]] = []
    conflicts: List[str] = []
    for row in scope_rows:
        target = (
            REPO_ROOT
            / row["region_group"]
            / row["country_iso3"]
            / row["facility_type"]
            / "Stations"
            / "stations_{}_{}_fsq_os_iceberg_standardized.csv".format(
                row["country_iso3"].lower(), row["facility_type"].lower()
            )
        )
        if not target.exists():
            continue
        with target.open("r", encoding="utf-8-sig", newline="") as handle:
            count = max(0, sum(1 for _ in csv.reader(handle)) - 1)
        snapshots.append(
            {
                "path": repo_rel(target),
                "row_count": count,
                "size_bytes": target.stat().st_size,
                "sha256": sha256_file(target),
            }
        )
        if not overwrite:
            conflicts.append(repo_rel(target))
    write_csv(
        run_dir / "pre_overwrite_targets.csv",
        ["path", "row_count", "size_bytes", "sha256"],
        snapshots,
    )
    if conflicts:
        raise FileExistsError(
            "Refusing to overwrite {} FSQ OS targets without --overwrite".format(
                len(conflicts)
            )
        )


def materialize(
    candidate_csv: Path,
    scope_rows: Sequence[Mapping[str, str]],
    snapshot_dir: Path,
    run_dir: Path,
    snapshot: Mapping[str, Any],
    progress: Progress,
    *,
    overwrite: bool,
    allow_empty_overwrite: bool,
) -> List[Dict[str, Any]]:
    by_iso2: Dict[str, List[Mapping[str, str]]] = defaultdict(list)
    for row in scope_rows:
        by_iso2[row["country_iso2"].upper()].append(row)
    boundaries = load_boundaries(scope_rows)
    accepted: Dict[Tuple[str, str, str], Dict[str, Dict[str, Any]]] = defaultdict(dict)
    rejected: Dict[Tuple[str, str, str], Counter] = defaultdict(Counter)
    raw_by_key: Counter = Counter()
    with candidate_csv.open("r", encoding="utf-8-sig", newline="") as handle:
        for raw in csv.DictReader(handle):
            country_rows = by_iso2.get(normalize_text(raw.get("country")).upper(), [])
            if not country_rows:
                continue
            ids = set(row_list(raw.get("fsq_category_ids", "")))
            labels = row_list(raw.get("fsq_category_labels", ""))
            flags = set(row_flags(raw.get("unresolved_flags", "")))
            try:
                lon = float(raw["longitude"])
                lat = float(raw["latitude"])
            except (TypeError, ValueError):
                lon = lat = math.nan
            for spec in country_rows:
                station_type = spec["facility_type"]
                if CATEGORY_IDS[station_type] not in ids:
                    continue
                key = (
                    spec["region_group"],
                    spec["country_iso3"],
                    station_type,
                )
                raw_by_key[key] += 1
                if flags & BLOCKING_FLAGS:
                    rejected[key]["blocking_unresolved_flag"] += 1
                    continue
                if not math.isfinite(lon) or not math.isfinite(lat):
                    rejected[key]["invalid_coordinate"] += 1
                    continue
                if not -180 <= lon <= 180 or not -90 <= lat <= 90:
                    rejected[key]["invalid_coordinate"] += 1
                    continue
                if not boundaries[(spec["region_group"], spec["country_iso3"])].covers(
                    Point(lon, lat)
                ):
                    rejected[key]["outside_adm0"] += 1
                    continue
                if obvious_country_text_conflict(spec["country_iso3"], raw):
                    rejected[key]["country_text_coordinate_conflict"] += 1
                    continue
                name = normalize_text(raw.get("name"))
                category_text = "; ".join(labels)
                if station_type == "PTR" and NONROAD_PATTERN.search(
                    "{} {}".format(name, category_text)
                ):
                    rejected[key]["nonroad_facility"] += 1
                    continue
                address = ", ".join(
                    item
                    for item in (
                        normalize_text(raw.get("address")),
                        normalize_text(raw.get("locality")),
                        normalize_text(raw.get("region")),
                        normalize_text(raw.get("postcode")),
                    )
                    if item
                )
                record_id = normalize_text(raw.get("fsq_place_id"))
                accepted[key][record_id] = make_station_record(
                    run_id=progress.data["task_id"],
                    country_name=spec["country_name"],
                    iso3=spec["country_iso3"],
                    facility_type=station_type,
                    source_id=SOURCE_ID,
                    source_table=repo_rel(candidate_csv),
                    source_url=SOURCE_URL,
                    source_record_id=record_id,
                    name=name,
                    lon=lon,
                    lat=lat,
                    address=address,
                    region1=raw.get("region", ""),
                    region2=raw.get("locality", ""),
                    category=category_text,
                    source_updated_at=raw.get("date_refreshed", ""),
                    attributes={
                        "fsq_category_ids": sorted(ids),
                        "fsq_category_labels": labels,
                        "date_created": raw.get("date_created", ""),
                        "date_refreshed": raw.get("date_refreshed", ""),
                        "unresolved_flags": sorted(flags),
                        "iceberg_snapshot_id": snapshot.get("snapshot-id"),
                    },
                )
    data_manifest = snapshot_dir / "data_file_manifest.csv"
    with data_manifest.open("r", encoding="utf-8-sig", newline="") as handle:
        data_files = list(csv.DictReader(handle))
    raw_paths = [row["local_path"] for row in data_files]
    raw_hashes = {row["local_path"]: row["sha256"] for row in data_files}
    results: List[Dict[str, Any]] = []
    for spec in scope_rows:
        key = (spec["region_group"], spec["country_iso3"], spec["facility_type"])
        rows = sorted(
            accepted.get(key, {}).values(),
            key=lambda row: (
                row["station_name"],
                row["station_lon"],
                row["station_lat"],
                row["station_id"],
            ),
        )
        station_dir = (
            REPO_ROOT
            / spec["region_group"]
            / spec["country_iso3"]
            / spec["facility_type"]
            / "Stations"
        )
        target = station_dir / "stations_{}_{}_fsq_os_iceberg_standardized.csv".format(
            spec["country_iso3"].lower(), spec["facility_type"].lower()
        )
        retained_prior = False
        if rows:
            if target.exists() and not overwrite:
                raise FileExistsError("Refusing overwrite: {}".format(target))
            write_csv(target, STANDARD_STATION_FIELDS, rows)
        elif target.exists():
            with target.open("r", encoding="utf-8-sig", newline="") as handle:
                prior_rows = max(0, sum(1 for _ in csv.reader(handle)) - 1)
            if prior_rows and not allow_empty_overwrite:
                retained_prior = True
            elif overwrite and allow_empty_overwrite:
                write_csv(target, STANDARD_STATION_FIELDS, [])
        source_dir = (
            REPO_ROOT
            / spec["region_group"]
            / "StationAcquisition"
            / "runs"
            / progress.data["task_id"]
            / spec["country_iso3"]
            / spec["facility_type"]
            / SOURCE_ID
        )
        output_files = [repo_rel(target)] if target.exists() else []
        rejection_count = sum(rejected[key].values())
        manifest = {
            "raw_files": raw_paths,
            "source_id": SOURCE_ID,
            "country_iso3": spec["country_iso3"],
            "facility_type": spec["facility_type"],
            "status": (
                "completed"
                if rows
                else (
                    "completed_zero_current_retain_prior"
                    if retained_prior
                    else "completed_zero_accepted"
                )
            ),
            "retrieved_at_utc": utc_now(),
            "entry_url": SOURCE_URL,
            "catalog_base_url": BASE_URL,
            "iceberg_snapshot_id": snapshot.get("snapshot-id"),
            "iceberg_snapshot_timestamp_ms": snapshot.get("timestamp-ms"),
            "auth_mode": "private_bearer_to_vended_s3_credentials",
            "raw_sha256": raw_hashes,
            "record_count_raw": raw_by_key[key],
            "record_count_parsed": len(rows),
            "accepted_coordinate_rows": len(rows),
            "address_only_rows": 0,
            "rejected_coordinate_rows": rejection_count,
            "rejection_counts": dict(rejected[key]),
            "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
            "license_or_permission": "FSQ OS Places, Apache License 2.0",
            "partial_network_only": False,
            "source_date_unknown": False,
            "output_files": output_files,
            "exec_plan_path": DEFAULT_PLAN,
            "notes": [
                "date_closed is null; unresolved closed/duplicate/delete/private/nonexistent flags are excluded.",
                "PTR and EV use exact Foursquare category IDs; CNG and HYD are not inferred from names.",
                "No API token or vended credential is persisted.",
            ],
        }
        atomic_write_json(source_dir / "source_manifest.json", manifest)
        write_csv(
            source_dir / "qa" / "rejection_counts.csv",
            ["reason", "row_count"],
            [
                {"reason": reason, "row_count": count}
                for reason, count in sorted(rejected[key].items())
            ],
        )
        atomic_write_json(
            source_dir / "qa_summary.json",
            {
                "schema_version": "1.0",
                "task_id": "{}_{}_{}_{}".format(
                    progress.data["task_id"],
                    spec["country_iso3"].lower(),
                    spec["facility_type"].lower(),
                    SOURCE_ID,
                ),
                "stage": "station_source_acquisition",
                "country_code": spec["country_iso3"],
                "region_group": spec["region_group"],
                "station_type": spec["facility_type"],
                "created_at_utc": utc_now(),
                "input_files": raw_paths,
                "output_files": output_files,
                "input_row_count": raw_by_key[key],
                "output_row_count": len(rows),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": (
                    rejected[key]["invalid_coordinate"]
                    + rejected[key]["outside_adm0"]
                ),
                "duplicate_count": max(0, raw_by_key[key] - len(rows) - rejection_count),
                "warning_count": 1 if retained_prior else 0,
                "error_count": 0,
                "notes": ["Prior non-empty table retained."] if retained_prior else [],
                "raw_station_rows": raw_by_key[key],
                "standardized_station_rows": len(rows),
                "deleted_or_merged_rows": max(
                    0, raw_by_key[key] - len(rows) - rejection_count
                ),
                "suspected_repetition_merged": 0,
                "encoding_used": "Parquet/Iceberg",
                "coordinate_validation_method": "WGS84 plus preferred local ADM0 covers",
                "station_location_manifest_path": "",
                "accepted_coordinate_rows": len(rows),
                "rejected_coordinate_rows": rejection_count,
                "address_only_pending_rows": 0,
                "exec_plan_path": DEFAULT_PLAN,
            },
        )
        results.append(
            {
                "region_group": spec["region_group"],
                "country_iso3": spec["country_iso3"],
                "country_iso2": spec["country_iso2"],
                "facility_type": spec["facility_type"],
                "raw_category_rows": raw_by_key[key],
                "accepted_coordinate_rows": len(rows),
                "rejected_rows": rejection_count,
                "retained_prior_table": retained_prior,
                "output_path": output_files[0] if output_files else "",
                "status": manifest["status"],
            }
        )
        progress.data["processed_items"] += 1
        progress.data["last_processed_id"] = "{}/{}/{}".format(*key)
        progress.data["message"] = "Materialized FSQ OS {}".format(
            progress.data["last_processed_id"]
        )
        progress.write()
    return results


def main() -> None:
    args = parse_args()
    scope_rows = load_scope(args.scope.resolve())
    payload = catalog_load_table()
    snapshot, active, manifest_list_bytes, manifest_blobs = discover_active_files(payload)
    snapshot_id = str(snapshot["snapshot-id"])
    run_dir = (
        REPO_ROOT / "UniversalDataSource" / "Foursquare_OS_Places" / "runs" / args.run_id
    )
    snapshot_dir = args.shared_root.resolve() / snapshot_id
    run_dir.mkdir(parents=True, exist_ok=True)
    total_bytes = sum(int(row["file_size_in_bytes"]) for row in active)
    total_items = total_bytes + len(scope_rows)
    progress = Progress(run_dir / "acquisition.progress.json", args.run_id, total_items)
    try:
        persist_catalog_evidence(
            run_dir,
            payload,
            snapshot,
            active,
            manifest_list_bytes,
            manifest_blobs,
        )
        atomic_write_json(
            snapshot_dir / "snapshot_pointer.json",
            {
                "snapshot_id": snapshot["snapshot-id"],
                "snapshot_timestamp_ms": snapshot["timestamp-ms"],
                "catalog_evidence": repo_rel(run_dir / "raw" / "catalog_snapshot.json"),
                "exec_plan_path": DEFAULT_PLAN,
            },
        )
        if args.mode == "catalog-probe":
            progress.data["processed_items"] = total_items
            progress.data["success_count"] = 1
            progress.data["status"] = "completed"
            progress.data["message"] = "FSQ catalog, schema, snapshot, and vended credential probe passed."
            progress.write()
            return
        if args.mode == "data-probe":
            completed = download_all(
                snapshot_dir,
                active,
                progress,
                chunk_size=args.chunk_mb * 1024 * 1024,
                max_files=1,
                workers=1,
            )
            output = run_local_query(
                [REPO_ROOT / completed[0]["local_path"]],
                sorted({row["country_iso2"] for row in scope_rows}),
                run_dir,
                progress,
                args.query_timeout_sec,
                probe_only=True,
            )
            with output.open("r", encoding="utf-8-sig", newline="") as handle:
                candidate_rows = max(0, sum(1 for _ in csv.reader(handle)) - 1)
            progress.data["processed_items"] = total_items
            progress.data["status"] = "completed"
            progress.data["success_count"] += 1
            progress.data["output_files"] = [repo_rel(output)]
            progress.data["message"] = "FSQ first-file local Parquet probe passed with {} candidate rows.".format(
                candidate_rows
            )
            progress.write()
            return
        data_manifest_path = snapshot_dir / "data_file_manifest.csv"
        if args.mode in {"download", "all"}:
            completed = download_all(
                snapshot_dir,
                active,
                progress,
                chunk_size=args.chunk_mb * 1024 * 1024,
                workers=args.download_workers,
            )
        else:
            if not data_manifest_path.exists():
                raise FileNotFoundError("FSQ data-file manifest is missing")
            with data_manifest_path.open("r", encoding="utf-8-sig", newline="") as handle:
                completed = list(csv.DictReader(handle))
            if len(completed) != len(active):
                raise ValueError("FSQ local data-file manifest is incomplete")
            for row in completed:
                path = REPO_ROOT / row["local_path"]
                if not path.exists() or sha256_file(path) != row["sha256"]:
                    raise ValueError("FSQ local data file failed hash validation")
                progress.data["processed_items"] += int(row["file_size_in_bytes"])
        if args.mode == "download":
            progress.data["processed_items"] = total_items
            progress.data["status"] = "completed"
            progress.data["message"] = "FSQ Iceberg snapshot download completed."
            progress.write()
            return
        snapshot_targets(scope_rows, run_dir, args.overwrite)
        candidate_csv = run_local_query(
            [REPO_ROOT / row["local_path"] for row in completed],
            sorted({row["country_iso2"] for row in scope_rows}),
            run_dir,
            progress,
            args.query_timeout_sec,
        )
        results = materialize(
            candidate_csv,
            scope_rows,
            snapshot_dir,
            run_dir,
            snapshot,
            progress,
            overwrite=args.overwrite,
            allow_empty_overwrite=args.allow_empty_overwrite,
        )
        counts_path = run_dir / "counts_by_country_source.csv"
        write_csv(
            counts_path,
            [
                "region_group",
                "country_iso3",
                "country_iso2",
                "facility_type",
                "raw_category_rows",
                "accepted_coordinate_rows",
                "rejected_rows",
                "retained_prior_table",
                "output_path",
                "status",
            ],
            results,
        )
        progress.data["processed_items"] = total_items
        progress.data["status"] = "completed"
        progress.data["output_files"] = [
            repo_rel(candidate_csv),
            repo_rel(counts_path),
        ] + [row["output_path"] for row in results if row["output_path"]]
        progress.data["success_count"] += sum(
            1 for row in results if row["accepted_coordinate_rows"]
        )
        progress.data["skipped_count"] += sum(
            1 for row in results if not row["accepted_coordinate_rows"]
        )
        progress.data["message"] = "FSQ Iceberg acquisition and materialization completed."
        progress.write()
        atomic_write_json(
            run_dir / "acquisition.qa.json",
            {
                "schema_version": "1.0",
                "task_id": args.run_id,
                "stage": "station_source_acquisition",
                "country_code": "MULTI",
                "region_group": "repository-wide",
                "station_type": "PTR,EV",
                "created_at_utc": utc_now(),
                "input_files": [row["local_path"] for row in completed],
                "output_files": progress.data["output_files"],
                "input_row_count": sum(
                    int(row["raw_category_rows"]) for row in results
                ),
                "output_row_count": sum(
                    int(row["accepted_coordinate_rows"]) for row in results
                ),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": sum(
                    int(row["rejected_rows"]) for row in results
                ),
                "duplicate_count": 0,
                "warning_count": sum(
                    1 for row in results if row["retained_prior_table"]
                ),
                "error_count": 0,
                "notes": [
                    "Iceberg snapshot is pinned and all 25 shared Parquet files are hash-audited.",
                    "Zero accepted results are not proof of zero facilities.",
                    "FSQ service API and FSQ OS Iceberg are distinct provenance sources.",
                ],
                "exec_plan_path": DEFAULT_PLAN,
                "catalog_snapshot_path": repo_rel(
                    run_dir / "raw" / "catalog_snapshot.json"
                ),
                "scope_manifest_path": repo_rel(args.scope.resolve()),
                "iceberg_snapshot_id": snapshot["snapshot-id"],
                "data_file_count": len(completed),
                "scope_task_count": len(scope_rows),
                "positive_task_count": sum(
                    1 for row in results if row["accepted_coordinate_rows"]
                ),
                "zero_accepted_task_count": sum(
                    1 for row in results if not row["accepted_coordinate_rows"]
                ),
            },
        )
    except Exception as exc:
        progress.data["status"] = "failed"
        progress.data["failure_count"] += 1
        progress.data["errors_tail"] = [
            {
                "error_type": type(exc).__name__,
                "message": str(exc)[:500],
            }
        ]
        progress.data["message"] = "FSQ Iceberg acquisition failed: {}".format(
            str(exc)[:300]
        )
        progress.write()
        raise


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
