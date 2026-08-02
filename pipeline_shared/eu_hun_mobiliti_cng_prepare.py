from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path
from typing import Any, Dict, List

import httpx
from bs4 import BeautifulSoup

from pipeline_shared.station_acquisition.adapters import (
    STANDARD_STATION_FIELDS,
    make_station_record,
)
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    schema_hash,
    sha256_file,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION = "EU"
ISO3 = "HUN"
SOURCE_ID = "hun_mobiliti_cng_public"
SOURCE_URL = (
    "https://www.mobiliti.hu/cng/toltoallomasok/"
    "kozforgalmu-toltoallomasok"
)
PLAN_PATH = (
    ".agent/plans/active/2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def relative(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def main() -> int:
    args = parse_args()
    run_dir = REPO_ROOT / REGION / "StationAcquisition" / "runs" / args.run_id
    source_dir = run_dir / ISO3 / "CNG" / SOURCE_ID
    raw_path = source_dir / "raw" / "public_cng_stations.html"
    parsed_path = source_dir / "parsed" / "address_only.csv"
    target = (
        REPO_ROOT
        / REGION
        / ISO3
        / "CNG"
        / "Stations"
        / "stations_hun_cng_hun_mobiliti_cng_public_address_only_pending_geocode.csv"
    )
    progress_path = run_dir / "acquisition.progress.json"
    started = utc_now()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": ISO3,
        "region_group": REGION,
        "station_type": "CNG",
        "status": "running",
        "started_at_utc": started,
        "updated_at_utc": started,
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
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Mobiliti public CNG address extraction started.",
        "exec_plan_path": PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    try:
        response = httpx.get(
            SOURCE_URL,
            follow_redirects=True,
            timeout=120,
            headers={"User-Agent": "AAACDEIM station-source research/1.0"},
        )
        response.raise_for_status()
        if not args.dry_run:
            if raw_path.exists():
                raise FileExistsError(
                    "Immutable raw evidence already exists: {}".format(raw_path)
                )
            raw_path.parent.mkdir(parents=True, exist_ok=True)
            raw_path.write_bytes(response.content)
        soup = BeautifulSoup(response.content, "html.parser")
        tables = [
            table
            for table in soup.find_all("table")
            if len(table.find_all("tr")) >= 4
        ]
        rows: List[Dict[str, Any]] = []
        for table in tables:
            address = ""
            for paragraph in table.find_all_previous("p", limit=12):
                candidate = " ".join(paragraph.get_text(" ", strip=True).split())
                if re.match(r"^\d{4}\s+", candidate):
                    address = candidate
                    break
            if not address:
                raise ValueError("Mobiliti CNG table has no preceding postal address")
            table_fields: Dict[str, str] = {}
            operator_label = ""
            for row in table.find_all("tr"):
                cells = [
                    " ".join(cell.get_text(" ", strip=True).split())
                    for cell in row.find_all(["th", "td"])
                ]
                if len(cells) == 1 and not operator_label:
                    operator_label = cells[0]
                elif len(cells) >= 2:
                    table_fields[cells[0]] = cells[1]
            digest = hashlib.sha256(
                "{}|{}".format(operator_label, address).encode("utf-8")
            ).hexdigest()[:16]
            closure_note = ""
            for paragraph in table.find_all_previous("p", limit=4):
                candidate = " ".join(paragraph.get_text(" ", strip=True).split())
                if "zárva" in candidate.lower() or "átépítés" in candidate.lower():
                    closure_note = candidate
                    break
            address_core = address.split("(", 1)[0].strip()
            address_without_postcode = re.sub(
                r"^\d{4}\s+", "", address_core
            )
            city, _, street_part = address_without_postcode.partition(",")
            street_words = [
                token
                for token in re.findall(
                    r"[^\W\d_]{2,}", street_part, flags=re.UNICODE
                )
                if token.lower() not in {"ker", "út", "utca", "tér"}
            ]
            house_matches = re.findall(r"\b\d+(?:-\d+)?\b", street_part)
            required_place_tokens = [
                token
                for token in (
                    city.strip(),
                    (
                        max(street_words, key=len)[:-1]
                        if street_words
                        and max(street_words, key=len).lower().endswith("i")
                        and len(max(street_words, key=len)) > 5
                        else max(street_words, key=len)
                        if street_words
                        else ""
                    ),
                    house_matches[-1] if house_matches else "",
                )
                if token
            ]
            operator_base = re.sub(
                r"\s+töltőállomás$", "", operator_label
            ).strip()
            operator_aliases = [operator_base + " CNG"]
            if operator_base.lower() == "mobiliti":
                operator_aliases.append(
                    "MVM Mobiliti Kft. CNG töltőállomás"
                )
            elif operator_base.upper() == "MOL":
                operator_aliases.append("MOL Gas station")
            rows.append(
                make_station_record(
                    run_id=args.run_id,
                    country_name="Hungary",
                    iso3=ISO3,
                    facility_type="CNG",
                    source_id=SOURCE_ID,
                    source_table=(
                        relative(parsed_path)
                        if not args.dry_run
                        else "runtime-only/hun_mobiliti_cng_public"
                    ),
                    source_url=SOURCE_URL,
                    source_record_id="mobiliti-cng-{}".format(digest),
                    name="{} CNG".format(
                        operator_base or "Mobiliti public station"
                    ),
                    address="{}, Hungary".format(address),
                    category="public road CNG station",
                    attributes={
                        "coverage_scope": "PARTIAL_NETWORK_ONLY",
                        "operator_page_label": operator_label,
                        "table_fields": table_fields,
                        "temporary_status_note": closure_note,
                        "coordinate_status": "pending_google_places_text_search",
                        "required_place_tokens": required_place_tokens,
                        "operator_aliases": operator_aliases,
                    },
                )
            )
        ids = [str(row["source_record_id"]) for row in rows]
        if len(ids) != len(set(ids)):
            raise ValueError("Mobiliti CNG address rows have duplicate source IDs")
        if target.exists() and not args.overwrite and not args.dry_run:
            raise FileExistsError("{} exists; use --overwrite".format(target))
        if not args.dry_run:
            write_csv(parsed_path, STANDARD_STATION_FIELDS, rows)
            write_csv(target, STANDARD_STATION_FIELDS, rows)
            manifest = {
                "raw_files": [relative(raw_path)],
                "source_id": SOURCE_ID,
                "country_iso3": ISO3,
                "facility_type": "CNG",
                "status": "completed",
                "retrieved_at_utc": utc_now(),
                "entry_url": SOURCE_URL,
                "auth_mode": "none",
                "raw_sha256": {relative(raw_path): sha256_file(raw_path)},
                "record_count_raw": len(tables),
                "record_count_parsed": len(rows),
                "accepted_coordinate_rows": 0,
                "address_only_rows": len(rows),
                "rejected_coordinate_rows": 0,
                "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
                "license_or_permission": (
                    "LICENSE_UNKNOWN: public operator page; retain Mobiliti "
                    "attribution and re-check reuse terms before redistribution"
                ),
                "partial_network_only": True,
                "source_date_unknown": True,
                "source_updated_at": "",
                "output_files": [relative(parsed_path), relative(target)],
                "exec_plan_path": PLAN_PATH,
                "notes": [
                    "Only public-road CNG station tables were parsed.",
                    "Address-only rows are not positive source evidence until Google Places Text Search resolves an in-country station match.",
                    "Temporary closure/reconstruction notes are retained and are not treated as permanent closure evidence.",
                ],
            }
            atomic_write_json(source_dir / "source_manifest.json", manifest)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": 1,
                "success_count": 1,
                "last_processed_id": SOURCE_ID,
                "output_files": (
                    [relative(parsed_path), relative(target)]
                    if not args.dry_run
                    else []
                ),
                "message": "Mobiliti public CNG address extraction completed.",
            }
        )
        atomic_write_json(progress_path, progress)
        atomic_write_json(
            run_dir / "acquisition.qa.json",
            {
                "schema_version": "1.0",
                "task_id": args.run_id,
                "stage": "station_source_acquisition",
                "country_code": ISO3,
                "region_group": REGION,
                "station_type": "CNG",
                "created_at_utc": utc_now(),
                "input_files": [] if args.dry_run else [relative(raw_path)],
                "output_files": [] if args.dry_run else [relative(target)],
                "input_row_count": len(tables),
                "output_row_count": 0,
                "address_only_pending_count": len(rows),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": 0,
                "duplicate_count": 0,
                "warning_count": len(rows),
                "error_count": 0,
                "notes": ["dry_run"] if args.dry_run else [],
                "exec_plan_path": PLAN_PATH,
            },
        )
        return 0
    except Exception as exc:
        progress.update(
            {
                "status": "failed",
                "updated_at_utc": utc_now(),
                "processed_items": 1,
                "failure_count": 1,
                "errors_tail": [
                    {
                        "error": type(exc).__name__,
                        "message": str(exc)[:500],
                    }
                ],
                "message": "Mobiliti public CNG address extraction failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
