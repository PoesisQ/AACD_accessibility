from __future__ import annotations

import argparse
import base64
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping

import httpx

from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    validate_coordinates,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
API_ENDPOINT = "https://portals.petrolimex.com.vn/~apis/portals/cms.item/search"
SOURCE_URL = "https://www.petrolimex.com.vn/stations.aspx"
EXEC_PLAN_PATH = (
    ".agent/plans/completed/"
    "2026-07-27_southeast-asia-station-acquisition-and-places-recovery.md"
)
FILTER = {
    "And": [
        {"SystemID": {"Equals": "6783dc1271ff449e95b74a9520964169"}},
        {"RepositoryID": {"Equals": "a95451e23b474fe5886bfb7cf843f53c"}},
        {"RepositoryEntityID": {"Equals": "fc001e95204947538c944d3e8195d2dd"}},
        {"Status": {"Equals": "Published"}},
    ]
}


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def b64url(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode("utf-8")).decode("ascii").rstrip("=")


def request_params(page_number: int, page_size: int = 50) -> Dict[str, str]:
    request = {
        "FilterBy": FILTER,
        "SortBy": {"Created": "Ascending"},
        "Pagination": {
            "TotalRecords": -1,
            "TotalPages": 0,
            "PageSize": page_size,
            "PageNumber": page_number,
        },
    }
    return {
        "x-request": b64url(json.dumps(request, separators=(",", ":"))),
        "x-device-id": b64url("aaacdeim-station-acquisition@portals"),
        "x-app-name": b64url("NGX Websites"),
        "x-app-platform": b64url("Desktop PWA"),
        "language": "vi-VN",
    }


def parse_position(value: Any) -> tuple[Any, Any]:
    parts = [part.strip() for part in str(value or "").split(",")]
    if len(parts) != 2 or not parts[0] or not parts[1]:
        return "", ""
    try:
        return float(parts[1]), float(parts[0])
    except ValueError:
        return "", ""


def station_address(record: Mapping[str, Any]) -> str:
    parts: List[str] = []
    for field in ("Address", "County", "District", "Province", "Country"):
        value = str(record.get(field) or "").strip()
        if value and value not in parts:
            parts.append(value)
    if not any("Việt Nam" in part or "Vietnam" in part for part in parts):
        parts.append("Việt Nam")
    return ", ".join(parts)


def normalize_records(
    records: Iterable[Mapping[str, Any]], run_id: str, source_table: str
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for record in records:
        record_id = str(record.get("ID") or "").strip()
        if not record_id:
            continue
        lon, lat = parse_position(record.get("GPSLocation"))
        rows.append(
            {
                "task_id": "{}_vnm_ptr_vnm_petrolimex".format(run_id),
                "country_name": "Vietnam",
                "country_code": "VNM",
                "station_type": "PTR",
                "station_id": "vnm_petrolimex_{}".format(record_id),
                "station_name": str(record.get("Title") or "").strip(),
                "station_lon": lon,
                "station_lat": lat,
                "station_address": station_address(record),
                "region_level_1": str(record.get("Province") or "").strip(),
                "region_level_2": str(record.get("District") or "").strip(),
                "region_level_3": str(record.get("County") or "").strip(),
                "source_station_table": source_table,
                "source_name": "vnm_petrolimex",
                "source_record_id": record_id,
                "source_url": SOURCE_URL,
                "source_category": "official_operator_locator",
                "source_updated_at": str(record.get("LastModified") or "").strip(),
                "source_attributes_json": json.dumps(
                    {
                        "owned_by": record.get("OwnedBy"),
                        "phone": record.get("Phone"),
                        "email": record.get("Email"),
                        "gps_location_raw": record.get("GPSLocation"),
                        "status": record.get("Status"),
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            }
        )
    return rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--boundary",
        type=Path,
        default=Path(
            "Southeast_Asia/VNM/MapData/Basemap/"
            "geoboundaries_gbopen_vnm_adm0.geojson"
        ),
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        default=Path("Southeast_Asia/StationAcquisition/runs"),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(
            "Southeast_Asia/VNM/PTR/Stations/"
            "stations_vnm_ptr_vnm_petrolimex_standardized.csv"
        ),
    )
    parser.add_argument("--page-size", type=int, default=5000)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    run_dir = REPO_ROOT / args.output_root / args.run_id
    raw_dir = run_dir / "VNM/PTR/vnm_petrolimex/raw"
    parsed_path = run_dir / "VNM/PTR/vnm_petrolimex/parsed/records_standardized.csv"
    rejected_path = run_dir / "VNM/PTR/vnm_petrolimex/rejected/rejected.csv"
    address_path = (
        REPO_ROOT
        / "Southeast_Asia/VNM/PTR/Stations/"
        "stations_vnm_ptr_vnm_petrolimex_address_only_pending_geocode.csv"
    )
    output_path = REPO_ROOT / args.output
    progress_path = run_dir / "petrolimex_acquisition.progress.json"
    qa_path = run_dir / "petrolimex_acquisition.qa.json"
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": "VNM",
        "region_group": "Southeast_Asia",
        "station_type": "PTR",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [],
        "output_files": [],
        "total_items": 1,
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
        "message": "Petrolimex official locator acquisition started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    if output_path.exists() and not args.overwrite:
        raise FileExistsError("{} exists; use --overwrite".format(output_path))
    all_records: Dict[str, Dict[str, Any]] = {}
    raw_hashes: Dict[str, str] = {}
    total_pages = 1
    reported_total_records = 0
    raw_record_count = 0
    try:
        with httpx.Client(
            timeout=60.0,
            follow_redirects=True,
            headers={
                "Origin": "https://www.petrolimex.com.vn",
                "Referer": SOURCE_URL,
                "User-Agent": "AAACDEIM station acquisition/1.0",
            },
        ) as client:
            page_number = 1
            while page_number <= total_pages:
                raw_path = raw_dir / "page_{:03d}.json".format(page_number)
                if raw_path.exists():
                    payload = json.loads(raw_path.read_text(encoding="utf-8"))
                else:
                    response = client.get(
                        API_ENDPOINT,
                        params=request_params(page_number, args.page_size),
                    )
                    response.raise_for_status()
                    payload = response.json()
                    atomic_write_json(raw_path, payload)
                raw_hashes[raw_path.relative_to(REPO_ROOT).as_posix()] = hashlib.sha256(
                    raw_path.read_bytes()
                ).hexdigest()
                pagination = payload.get("Pagination") or {}
                total_pages = int(pagination.get("TotalPages") or total_pages)
                reported_total_records = int(
                    pagination.get("TotalRecords") or reported_total_records
                )
                progress["total_items"] = total_pages
                objects = payload.get("Objects") or []
                raw_record_count += len(objects)
                for record in objects:
                    record_id = str(record.get("ID") or "").strip()
                    if record_id:
                        all_records[record_id] = dict(record)
                progress.update(
                    {
                        "processed_items": page_number,
                        "success_count": page_number,
                        "last_processed_id": "page_{}".format(page_number),
                        "updated_at_utc": utc_now(),
                        "elapsed_sec": round(time.monotonic() - started, 3),
                        "checkpoint_files": [
                            raw_path.relative_to(REPO_ROOT).as_posix()
                        ],
                    }
                )
                atomic_write_json(progress_path, progress)
                page_number += 1
        if reported_total_records and len(all_records) != reported_total_records:
            raise RuntimeError(
                "Petrolimex pagination count mismatch: reported {}, unique {}".format(
                    reported_total_records, len(all_records)
                )
            )
        source_table = parsed_path.relative_to(REPO_ROOT).as_posix()
        rows = normalize_records(all_records.values(), args.run_id, source_table)
        accepted, address_only, rejected = validate_coordinates(
            rows, REPO_ROOT / args.boundary
        )
        if not accepted:
            raise RuntimeError("Petrolimex returned no accepted coordinate-bearing rows")
        write_csv(parsed_path, STANDARD_STATION_FIELDS, accepted)
        write_csv(output_path, STANDARD_STATION_FIELDS, accepted)
        write_csv(address_path, STANDARD_STATION_FIELDS, address_only)
        write_csv(
            rejected_path,
            STANDARD_STATION_FIELDS + ["coordinate_rejection_reason"],
            rejected,
        )
        output_files = [
            parsed_path.relative_to(REPO_ROOT).as_posix(),
            output_path.relative_to(REPO_ROOT).as_posix(),
            address_path.relative_to(REPO_ROOT).as_posix(),
            rejected_path.relative_to(REPO_ROOT).as_posix(),
        ]
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "output_files": output_files,
                "elapsed_sec": round(time.monotonic() - started, 3),
                "message": "Petrolimex official locator acquisition completed.",
            }
        )
        atomic_write_json(progress_path, progress)
        qa = {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_source_acquisition",
            "country_code": "VNM",
            "region_group": "Southeast_Asia",
            "station_type": "PTR",
            "status": "completed",
            "created_at_utc": utc_now(),
            "source_url": SOURCE_URL,
            "reported_total_records": reported_total_records,
            "raw_record_count": raw_record_count,
            "input_row_count": len(rows),
            "output_row_count": len(accepted),
            "address_only_row_count": len(address_only),
            "rejected_row_count": len(rejected),
            "invalid_coordinate_count": len(rejected),
            "duplicate_count": raw_record_count - len(all_records),
            "warning_count": len(address_only) + len(rejected),
            "error_count": 0,
            "required_columns_present": True,
            "missing_required_columns": [],
            "raw_file_count": len(raw_hashes),
            "raw_sha256_by_path": raw_hashes,
            "output_files": output_files,
            "notes": [
                "The public Petrolimex map API is the locator's own paginated backend.",
                "GPSLocation is documented by the page JavaScript as latitude,longitude; standardized output stores longitude before latitude.",
                "Every promoted coordinate passed the preferred Vietnam ADM0 boundary.",
            ],
            "exec_plan_path": EXEC_PLAN_PATH,
        }
        atomic_write_json(qa_path, qa)
        return 0
    except Exception as exc:
        progress.update(
            {
                "status": "failed",
                "updated_at_utc": utc_now(),
                "failure_count": progress.get("failure_count", 0) + 1,
                "elapsed_sec": round(time.monotonic() - started, 3),
                "errors_tail": [{"id": "vnm_petrolimex", "error": str(exc)[:500]}],
                "message": "Petrolimex official locator acquisition failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
