from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List

import pandas as pd

from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    validate_coordinates,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
EXEC_PLAN_PATH = (
    ".agent/plans/completed/"
    "2026-07-27_southeast-asia-station-acquisition-and-places-recovery.md"
)
NSW_URL = (
    "https://data.nsw.gov.au/data/dataset/"
    "a97a46fc-2bdd-4b90-ac7f-0cb1e8d7ac3b/resource/"
    "ddad9e92-997b-4233-95b2-4f9c06890767/download/"
    "fuelcheck_pricehistory_jun2026.xlsx"
)
NT_URL = (
    "https://data.nt.gov.au/dataset/"
    "17494f71-4e8d-4672-824d-7aaf61b3610a/resource/"
    "2cead0c3-78e6-4802-ab2d-7aeb091ce1f7/download/"
    "treasury-report-31-oct-to-01-dec-2024.xlsx"
)
FIELDS = [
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


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def clean(value: Any) -> str:
    if pd.isna(value):
        return ""
    return " ".join(str(value).strip().split())


def stable_id(prefix: str, values: Iterable[Any]) -> str:
    normalized = "|".join(clean(value).casefold() for value in values)
    return "{}_{}".format(
        prefix,
        hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:20],
    )


def postcode_text(value: Any) -> str:
    text = clean(value).removesuffix(".0")
    return text.zfill(4) if text.isdigit() else text


def nsw_rows(frame: pd.DataFrame, run_id: str, raw_path: Path) -> List[Dict[str, Any]]:
    columns = ["ServiceStationName", "Address", "Suburb", "Postcode", "Brand"]
    missing = [column for column in columns if column not in frame.columns]
    if missing:
        raise ValueError("NSW workbook missing columns: {}".format(", ".join(missing)))
    unique = frame[columns].drop_duplicates().copy()
    rows: List[Dict[str, Any]] = []
    for record in unique.to_dict("records"):
        name = clean(record["ServiceStationName"])
        address = clean(record["Address"])
        suburb = clean(record["Suburb"])
        postcode = postcode_text(record["Postcode"])
        address_lower = address.casefold()
        already_localized = (
            suburb.casefold() in address_lower
            and "nsw" in address_lower
            and postcode in address
        )
        address_parts = (
            [address, "Australia"]
            if already_localized
            else [address, suburb, "NSW {}".format(postcode), "Australia"]
        )
        full_address = ", ".join(part for part in address_parts if part)
        record_id = stable_id(
            "nsw",
            [name, address, suburb, postcode],
        )
        rows.append(
            {
                "task_id": run_id,
                "country_name": "Australia",
                "country_code": "AUS",
                "station_type": "PTR",
                "station_id": record_id,
                "station_name": name,
                "station_lon": "",
                "station_lat": "",
                "station_address": full_address,
                "region_level_1": "New South Wales",
                "region_level_2": suburb,
                "region_level_3": "",
                "source_station_table": raw_path.as_posix(),
                "source_name": "au_nsw_fuelcheck_history",
                "source_record_id": record_id,
                "source_url": NSW_URL,
                "source_category": "PTR",
                "source_updated_at": "2026-06",
                "source_attributes_json": json.dumps(
                    {
                        "brand": clean(record["Brand"]),
                        "suburb": suburb,
                        "postcode": postcode,
                        "source_status": "historical_official_snapshot",
                        "coordinate_status": "address_only_pending_places",
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            }
        )
    return sorted(rows, key=lambda row: (row["station_name"], row["station_address"]))


def nt_rows(frame: pd.DataFrame, run_id: str, raw_path: Path) -> List[Dict[str, Any]]:
    columns = ["Brand Name", "Region Name", "Suburb", "Postcode", "Lat", "Long"]
    missing = [column for column in columns if column not in frame.columns]
    if missing:
        raise ValueError("NT workbook missing columns: {}".format(", ".join(missing)))
    unique = frame[columns].drop_duplicates().copy()
    rows: List[Dict[str, Any]] = []
    for record in unique.to_dict("records"):
        name = clean(record["Brand Name"])
        region = clean(record["Region Name"])
        suburb = clean(record["Suburb"])
        postcode = postcode_text(record["Postcode"])
        record_id = stable_id(
            "nt",
            [name, suburb, postcode, record["Lat"], record["Long"]],
        )
        rows.append(
            {
                "task_id": run_id,
                "country_name": "Australia",
                "country_code": "AUS",
                "station_type": "PTR",
                "station_id": record_id,
                "station_name": name,
                "station_lon": record["Long"],
                "station_lat": record["Lat"],
                "station_address": ", ".join(
                    part
                    for part in [suburb, "NT {}".format(postcode), "Australia"]
                    if part
                ),
                "region_level_1": "Northern Territory",
                "region_level_2": region,
                "region_level_3": suburb,
                "source_station_table": raw_path.as_posix(),
                "source_name": "au_nt_myfuel_history",
                "source_record_id": record_id,
                "source_url": NT_URL,
                "source_category": "PTR",
                "source_updated_at": "2024-11",
                "source_attributes_json": json.dumps(
                    {
                        "brand": name,
                        "region": region,
                        "suburb": suburb,
                        "postcode": postcode,
                        "source_status": "historical_official_snapshot",
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            }
        )
    return sorted(
        rows,
        key=lambda row: (
            row["station_name"],
            float(row["station_lon"]),
            float(row["station_lat"]),
        ),
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started = time.monotonic()
    source_root = Path(
        "Southwest_Pacific/Sources/Australia_Historical_Fuel"
    )
    nsw_path = source_root / "NSW_FuelCheck_PriceHistory_2026-06.xlsx"
    nt_path = source_root / "NT_MyFuel_2024-11.xlsx"
    boundary_path = Path(
        "Southwest_Pacific/AUS/MapData/Basemap/"
        "geoboundaries_gbopen_aus_adm0.geojson"
    )
    station_dir = Path("Southwest_Pacific/AUS/PTR/Stations")
    nsw_output = station_dir / (
        "stations_aus_ptr_au_nsw_fuelcheck_history_"
        "address_only_pending_geocode.csv"
    )
    nt_output = station_dir / (
        "stations_aus_ptr_au_nt_myfuel_history_standardized.csv"
    )
    run_dir = Path("Southwest_Pacific/StationAcquisition/runs") / args.run_id
    progress_path = run_dir / "historical_fuel.progress.json"
    qa_path = run_dir / "historical_fuel.qa.json"
    outputs = [nsw_output, nt_output]
    if not args.overwrite:
        existing = [path.as_posix() for path in outputs if (REPO_ROOT / path).exists()]
        if existing:
            raise FileExistsError(
                "Generated outputs exist; use --overwrite: {}".format(", ".join(existing))
            )
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "historical_station_standardization",
        "country_code": "AUS",
        "region_group": "Southwest_Pacific",
        "station_type": "PTR",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [nsw_path.as_posix(), nt_path.as_posix()],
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
        "message": "Historical official fuel source standardization started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(REPO_ROOT / progress_path, progress)
    try:
        nsw_frame = pd.read_excel(REPO_ROOT / nsw_path)
        nsw = nsw_rows(nsw_frame, args.run_id, nsw_path)
        if not nsw:
            raise ValueError("NSW official history produced zero station identities")
        write_csv(REPO_ROOT / nsw_output, FIELDS, nsw)
        progress["processed_items"] = 1
        progress["success_count"] = 1
        progress["last_processed_id"] = "au_nsw_fuelcheck_history"
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        atomic_write_json(REPO_ROOT / progress_path, progress)

        nt_frame = pd.read_excel(REPO_ROOT / nt_path)
        nt = nt_rows(nt_frame, args.run_id, nt_path)
        accepted, address_only, rejected = validate_coordinates(
            nt,
            REPO_ROOT / boundary_path,
        )
        if address_only:
            raise ValueError("NT official history unexpectedly contains address-only rows")
        if not accepted:
            raise ValueError("NT official history produced zero accepted coordinates")
        write_csv(REPO_ROOT / nt_output, FIELDS, accepted)
        progress["processed_items"] = 2
        progress["success_count"] = 2
        progress["last_processed_id"] = "au_nt_myfuel_history"
        progress["status"] = "completed"
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["output_files"] = [path.as_posix() for path in outputs]
        progress["message"] = "Historical official fuel sources standardized."
        atomic_write_json(REPO_ROOT / progress_path, progress)
        qa = {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "historical_station_standardization",
            "country_code": "AUS",
            "region_group": "Southwest_Pacific",
            "station_type": "PTR",
            "created_at_utc": utc_now(),
            "input_files": [nsw_path.as_posix(), nt_path.as_posix()],
            "output_files": [path.as_posix() for path in outputs],
            "input_row_count": int(len(nsw_frame) + len(nt_frame)),
            "output_row_count": len(nsw) + len(accepted),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": len(rejected),
            "duplicate_count": int(
                len(nsw_frame) + len(nt_frame) - len(nsw) - len(nt)
            ),
            "warning_count": len(rejected),
            "error_count": 0,
            "notes": [
                "NSW rows are official station identities with address-only geometry pending Places resolution.",
                "NT rows are an official stale snapshot with native coordinates validated against AUS ADM0.",
                "Historical rows remain provisional until replaced by a newer accepted source.",
            ],
            "source_counts": {
                "au_nsw_fuelcheck_history": {
                    "raw_rows": len(nsw_frame),
                    "address_only_rows": len(nsw),
                },
                "au_nt_myfuel_history": {
                    "raw_rows": len(nt_frame),
                    "unique_rows": len(nt),
                    "accepted_coordinate_rows": len(accepted),
                    "rejected_coordinate_rows": len(rejected),
                },
            },
            "exec_plan_path": EXEC_PLAN_PATH,
        }
        atomic_write_json(REPO_ROOT / qa_path, qa)
        return 0
    except Exception as exc:
        progress["status"] = "failed"
        progress["failure_count"] = 1
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["errors_tail"] = [{"error": str(exc)[:500]}]
        progress["message"] = "Historical source standardization failed."
        atomic_write_json(REPO_ROOT / progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
