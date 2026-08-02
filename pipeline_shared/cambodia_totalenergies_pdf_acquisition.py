from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import pdfplumber

from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    sha256_file,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
RAW_PATH = Path(
    "Southeast_Asia/Sources/Cambodia_TotalEnergies_station_location_list.pdf"
)
SOURCE_URL = (
    "https://dxm.content-center.totalenergies.com/api/wedia/dam/variation/"
    "xysh7dg731ta7z6okon8ri5jjy/original%2Cdefault"
)
EXEC_PLAN_PATH = (
    ".agent/plans/completed/"
    "2026-07-27_southeast-asia-station-acquisition-and-places-recovery.md"
)


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def stable_id(number: str, name: str, address: str) -> str:
    return "khm_total_" + hashlib.sha256(
        "{}|{}|{}".format(number, name, address).casefold().encode("utf-8")
    ).hexdigest()[:20]


def parse_rows(path: Path, run_id: str) -> List[Dict[str, Any]]:
    with pdfplumber.open(path) as document:
        if len(document.pages) != 1:
            raise ValueError("SCHEMA_CHANGED: expected one-page station table")
        tables = document.pages[0].extract_tables()
    if len(tables) != 1 or not tables[0]:
        raise ValueError("SCHEMA_CHANGED: expected one PDF table")
    table = tables[0]
    if table[0] != ["No.", "Service Station", "Time", "Address"]:
        raise ValueError("SCHEMA_CHANGED: unexpected PDF table header")
    rows: List[Dict[str, Any]] = []
    for values in table[1:]:
        if len(values) != 4:
            raise ValueError("SCHEMA_CHANGED: unexpected PDF row width")
        number, name, hours, address = [
            " ".join(str(value or "").strip().split()) for value in values
        ]
        if not number.isdigit() or not name or not address:
            raise ValueError("SCHEMA_CHANGED: invalid PDF station row")
        full_address = (
            address
            if "cambodia" in address.casefold()
            else address + ", Cambodia"
        )
        record_id = stable_id(number, name, address)
        rows.append(
            {
                "task_id": run_id,
                "country_name": "Cambodia",
                "country_code": "KHM",
                "station_type": "PTR",
                "station_id": record_id,
                "station_name": name,
                "station_lon": "",
                "station_lat": "",
                "station_address": full_address,
                "region_level_1": (
                    "Kandal"
                    if "kandal province" in address.casefold()
                    else "Phnom Penh"
                ),
                "region_level_2": "",
                "region_level_3": "",
                "source_station_table": RAW_PATH.as_posix(),
                "source_name": "khm_totalenergies_2021",
                "source_record_id": number,
                "source_url": SOURCE_URL,
                "source_category": "PTR",
                "source_updated_at": "2021-04-07",
                "source_attributes_json": json.dumps(
                    {
                        "list_number": number,
                        "business_hours": hours,
                        "source_status": "historical_official_operator_snapshot",
                        "visual_qa": "single-page table rendered and inspected",
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            }
        )
    identifiers = [row["source_record_id"] for row in rows]
    if len(rows) != 50 or len(set(identifiers)) != 50:
        raise ValueError(
            "COUNT_MISMATCH: expected 50 unique TotalEnergies stations"
        )
    return rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started = time.monotonic()
    run_dir = (
        REPO_ROOT
        / "Southeast_Asia/StationAcquisition/runs"
        / args.run_id
        / "KHM/PTR/khm_totalenergies_2021"
    )
    parsed_path = run_dir / "parsed/address_only.csv"
    country_path = (
        REPO_ROOT
        / "Southeast_Asia/KHM/PTR/Stations/"
        "stations_khm_ptr_khm_totalenergies_2021_"
        "address_only_pending_geocode.csv"
    )
    progress_path = run_dir.parent.parent.parent / "acquisition.progress.json"
    qa_path = run_dir.parent.parent.parent / "acquisition.qa.json"
    if country_path.exists() and not args.overwrite:
        raise FileExistsError("{} exists; use --overwrite".format(country_path))
    progress = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": "KHM",
        "region_group": "Southeast_Asia",
        "station_type": "PTR",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [RAW_PATH.as_posix()],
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
        "message": "Cambodia TotalEnergies PDF extraction started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    rows = parse_rows(REPO_ROOT / RAW_PATH, args.run_id)
    write_csv(parsed_path, STANDARD_STATION_FIELDS, rows)
    write_csv(country_path, STANDARD_STATION_FIELDS, rows)
    progress.update(
        {
            "status": "completed",
            "updated_at_utc": utc_now(),
            "output_files": [
                parsed_path.relative_to(REPO_ROOT).as_posix(),
                country_path.relative_to(REPO_ROOT).as_posix(),
            ],
            "processed_items": 1,
            "success_count": 1,
            "last_processed_id": "khm_totalenergies_2021",
            "elapsed_sec": round(time.monotonic() - started, 3),
            "message": "Cambodia TotalEnergies PDF extraction completed.",
        }
    )
    atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": "KHM",
        "region_group": "Southeast_Asia",
        "station_type": "PTR",
        "created_at_utc": utc_now(),
        "input_files": [RAW_PATH.as_posix()],
        "output_files": progress["output_files"],
        "input_row_count": 50,
        "output_row_count": 50,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 1,
        "error_count": 0,
        "notes": [
            "The one-page official operator PDF was rendered and visually checked before table extraction.",
            "The PDF was created on 2021-04-07 and is retained as a stale/provisional operator snapshot.",
            "The current TotalEnergies Cambodia site describes an approximately 100-station network, so the 50-row PDF is not treated as exhaustive.",
            "All rows remain address-only until trusted-source Places resolution succeeds.",
        ],
        "raw_sha256": sha256_file(REPO_ROOT / RAW_PATH),
        "address_only_pending_rows": 50,
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(qa_path, qa)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
