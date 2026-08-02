from __future__ import annotations

import csv
import hashlib
import json
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List

from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.io_utils import atomic_write_json, load_boundary, utc_now


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Latin_America"
CONFIG_DIR = REGION_ROOT / "StationAcquisition" / "config"
GEOCODE_ROOT = REGION_ROOT / "StationAcquisition" / "geocoding"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-source-geocode-simpoints.md"


def read_csv(path: Path) -> List[Dict[str, str]]:
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> int:
    config = load_config(CONFIG_DIR)
    cache_path = GEOCODE_ROOT / "google_geocode_cache.csv"
    cache = read_csv(cache_path)
    cache_ids = [row["candidate_id"] for row in cache]
    errors: List[str] = []
    if len(cache_ids) != len(set(cache_ids)):
        errors.append("Cache contains duplicate candidate_id values.")
    response_files = sorted((GEOCODE_ROOT / "responses").glob("*/*.json"))
    response_ids = {path.stem for path in response_files}
    if set(cache_ids) != response_ids:
        errors.append(
            "Cache/response ID mismatch: cache_only={}, response_only={}".format(
                len(set(cache_ids) - response_ids), len(response_ids - set(cache_ids))
            )
        )
    hash_mismatches = 0
    missing_responses = 0
    for row in cache:
        response_path = REPO_ROOT / row["response_path"]
        if not response_path.is_file():
            missing_responses += 1
            continue
        if sha256_file(response_path) != row["response_sha256"]:
            hash_mismatches += 1
    if missing_responses:
        errors.append("{} cached responses are missing.".format(missing_responses))
    if hash_mismatches:
        errors.append("{} cached response hashes mismatch.".format(hash_mismatches))

    boundaries = {
        iso3: prep(load_boundary(country.boundary_path))
        for iso3, country in config.countries.items()
    }
    source_rows = 0
    source_table_counts: Dict[str, int] = {}
    source_outside_adm0 = 0
    source_missing_columns: Dict[str, List[str]] = {}
    source_paths = sorted(
        REGION_ROOT.glob("*/*/Stations/*_google_geocode_standardized.csv")
    )
    for path in source_paths:
        rows = read_csv(path)
        relative = path.relative_to(REPO_ROOT).as_posix()
        source_table_counts[relative] = len(rows)
        source_rows += len(rows)
        if rows:
            missing = [field for field in STANDARD_STATION_FIELDS if field not in rows[0]]
            if missing:
                source_missing_columns[relative] = missing
        for row in rows:
            try:
                lon = float(row["station_lon"])
                lat = float(row["station_lat"])
            except (KeyError, TypeError, ValueError):
                source_outside_adm0 += 1
                continue
            if not boundaries[row["country_code"]].covers(Point(lon, lat)):
                source_outside_adm0 += 1
    if source_missing_columns:
        errors.append("One or more geocoded source tables are missing required columns.")
    if source_outside_adm0:
        errors.append(
            "{} materialized geocoded rows fail ADM0 containment.".format(
                source_outside_adm0
            )
        )

    pending_counts: Dict[str, int] = {}
    pending_rows = 0
    for path in sorted(
        REGION_ROOT.glob("*/*/Stations/*_address_only_pending_geocode.csv")
    ):
        rows = read_csv(path)
        relative = path.relative_to(REPO_ROOT).as_posix()
        pending_counts[relative] = len(rows)
        pending_rows += len(rows)

    statuses = Counter(row["status"] for row in cache)
    intermediate_status_count = sum(
        count
        for status, count in statuses.items()
        if status not in {"ok", "rejected_outside_adm0"}
    )
    if intermediate_status_count:
        errors.append(
            "{} cache rows retain an intermediate/unexpected status.".format(
                intermediate_status_count
            )
        )
    if statuses.get("ok", 0) != 7366 or statuses.get("rejected_outside_adm0", 0) != 3:
        errors.append("Final cache status counts differ from the completed paid run.")
    if source_rows != 8191:
        errors.append(
            "Materialized country/type geocoded rows differ from expected 8,191."
        )
    if pending_rows != 4:
        errors.append("Final pending source rows differ from expected 4.")

    qa: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "latam_station_geocoding_final_audit_{}".format(
            utc_now().replace(":", "-")
        ),
        "stage": "station_geocoding",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "MULTI",
        "status": "completed" if not errors else "failed",
        "created_at_utc": utc_now(),
        "input_files": [
            cache_path.relative_to(REPO_ROOT).as_posix(),
            *[path.relative_to(REPO_ROOT).as_posix() for path in response_files],
        ],
        "output_files": [
            *source_table_counts,
            *pending_counts,
        ],
        "input_row_count": len(cache),
        "output_row_count": source_rows,
        "required_columns_present": not source_missing_columns,
        "missing_required_columns": source_missing_columns,
        "invalid_coordinate_count": source_outside_adm0,
        "duplicate_count": len(cache_ids) - len(set(cache_ids)),
        "warning_count": statuses.get("rejected_outside_adm0", 0),
        "error_count": len(errors),
        "notes": errors,
        "cache_row_count": len(cache),
        "cache_unique_candidate_count": len(set(cache_ids)),
        "response_file_count": len(response_files),
        "missing_response_count": missing_responses,
        "response_hash_mismatch_count": hash_mismatches,
        "cache_status_counts": dict(sorted(statuses.items())),
        "materialized_source_table_counts": source_table_counts,
        "materialized_geocoded_row_count": source_rows,
        "materialized_outside_adm0_count": source_outside_adm0,
        "pending_table_counts": pending_counts,
        "remaining_pending_source_rows": pending_rows,
        "key_pool_source": "API.md",
        "key_pool_section": "1.2.geocoding",
        "configured_key_count": 8,
        "runtime_disabled_key_aliases": ["geocoding_01", "geocoding_06"],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    output_path = GEOCODE_ROOT / "geocoding.final.qa.json"
    atomic_write_json(output_path, qa)
    print(
        json.dumps(
            {
                "status": qa["status"],
                "cache_status_counts": qa["cache_status_counts"],
                "response_file_count": qa["response_file_count"],
                "response_hash_mismatch_count": qa["response_hash_mismatch_count"],
                "materialized_geocoded_row_count": qa[
                    "materialized_geocoded_row_count"
                ],
                "remaining_pending_source_rows": qa[
                    "remaining_pending_source_rows"
                ],
                "error_count": qa["error_count"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
