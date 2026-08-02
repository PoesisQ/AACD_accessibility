from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import httpx
from bs4 import BeautifulSoup

from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    atomic_write_text,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_URL = "https://www.spc.com.sg/our-business/spc-service-station/station-locator/"
EXEC_PLAN_PATH = (
    ".agent/plans/completed/"
    "2026-07-27_southeast-asia-station-acquisition-and-places-recovery.md"
)
POSTCODE_RE = re.compile(r"\b(\d{6})\b")


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def parse_spc_station_html(html: str, run_id: str, source_table: str) -> List[Dict[str, Any]]:
    soup = BeautifulSoup(html, "html.parser")
    unique: Dict[str, Dict[str, Any]] = {}
    for heading in soup.find_all("h2"):
        name = heading.get_text(" ", strip=True)
        if not name.startswith("SPC "):
            continue
        container = heading.parent
        text_parts = [
            node.get_text(" ", strip=True)
            for node in container.find_all("p")
            if node.get_text(" ", strip=True)
        ]
        address = next((text for text in text_parts if POSTCODE_RE.search(text)), "")
        match = POSTCODE_RE.search(address)
        if not address or not match:
            continue
        postcode = match.group(1)
        key = "{}|{}".format(name.casefold(), postcode)
        unique[key] = {
            "task_id": "{}_sgp_ptr_sgp_spc".format(run_id),
            "country_name": "Singapore",
            "country_code": "SGP",
            "station_type": "PTR",
            "station_id": "sgp_spc_{}".format(
                hashlib.sha256(key.encode("utf-8")).hexdigest()[:20]
            ),
            "station_name": name,
            "station_lon": "",
            "station_lat": "",
            "station_address": address,
            "region_level_1": "",
            "region_level_2": "",
            "region_level_3": "",
            "source_station_table": source_table,
            "source_name": "sgp_spc",
            "source_record_id": postcode,
            "source_url": SOURCE_URL,
            "source_category": "official_operator_locator",
            "source_updated_at": "",
            "source_attributes_json": json.dumps(
                {
                    "postcode": postcode,
                    "retrieval_role": "official_operator_address",
                },
                ensure_ascii=False,
                separators=(",", ":"),
            ),
        }
    return sorted(unique.values(), key=lambda row: (row["station_name"], row["station_id"]))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--output-root",
        type=Path,
        default=Path("Southeast_Asia/StationAcquisition/runs"),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(
            "Southeast_Asia/SGP/PTR/Stations/"
            "stations_sgp_ptr_sgp_spc_address_only_pending_geocode.csv"
        ),
    )
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started_at = time.monotonic()
    run_dir = REPO_ROOT / args.output_root / args.run_id
    raw_path = run_dir / "SGP/PTR/sgp_spc/raw/station_locator.html"
    parsed_path = run_dir / "SGP/PTR/sgp_spc/parsed/records_standardized.csv"
    output_path = REPO_ROOT / args.output
    progress_path = run_dir / "spc_acquisition.progress.json"
    qa_path = run_dir / "spc_acquisition.qa.json"
    progress = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": "SGP",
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
        "message": "SPC official station locator acquisition started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    if output_path.exists() and not args.overwrite:
        raise FileExistsError("{} exists; use --overwrite".format(output_path))
    try:
        response = httpx.get(SOURCE_URL, timeout=45.0, follow_redirects=True)
        response.raise_for_status()
        if "text/html" not in response.headers.get("content-type", "").lower():
            raise RuntimeError("SPC locator did not return HTML")
        written_raw = atomic_write_text(raw_path, response.text)
        source_table = parsed_path.relative_to(REPO_ROOT).as_posix()
        rows = parse_spc_station_html(response.text, args.run_id, source_table)
        if len(rows) < 30:
            raise RuntimeError(
                "SPC locator yielded only {} unique station addresses".format(len(rows))
            )
        write_csv(parsed_path, STANDARD_STATION_FIELDS, rows)
        write_csv(output_path, STANDARD_STATION_FIELDS, rows)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "output_files": [
                    parsed_path.relative_to(REPO_ROOT).as_posix(),
                    output_path.relative_to(REPO_ROOT).as_posix(),
                ],
                "processed_items": 1,
                "success_count": 1,
                "last_processed_id": "sgp_spc",
                "elapsed_sec": round(time.monotonic() - started_at, 3),
                "checkpoint_files": [written_raw.relative_to(REPO_ROOT).as_posix()],
                "message": "SPC official station locator acquisition completed.",
            }
        )
        atomic_write_json(progress_path, progress)
        qa = {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_source_acquisition",
            "country_code": "SGP",
            "region_group": "Southeast_Asia",
            "station_type": "PTR",
            "status": "completed",
            "created_at_utc": utc_now(),
            "source_url": SOURCE_URL,
            "raw_sha256": hashlib.sha256(response.content).hexdigest(),
            "input_row_count": len(rows),
            "output_row_count": 0,
            "address_only_row_count": len(rows),
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "required_columns_present": True,
            "missing_required_columns": [],
            "output_files": progress["output_files"],
            "notes": [
                "The official SPC locator yielded unique name/postcode pairs.",
                "Rows remain address-only until exact-postcode OneMap enrichment succeeds.",
                "Duplicate desktop/mobile renderings were removed by name and postcode.",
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
                "processed_items": 1,
                "failure_count": 1,
                "elapsed_sec": round(time.monotonic() - started_at, 3),
                "errors_tail": [{"id": "sgp_spc", "error": str(exc)[:500]}],
                "message": "SPC official station locator acquisition failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
