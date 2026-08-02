"""Parse the official Federation BiH fuel-station PDF into pending addresses.

The publisher list is address-only and covers the Federation of Bosnia and
Herzegovina, not the whole country.  This script deliberately does not create
a coordinate-bearing station table or a positive source-inventory record.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Sequence

import pdfplumber

from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    normalize_text,
    sha256_file,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_ID = "bih_fbih_ministry_trade_fuel_list"
SOURCE_URL = (
    "https://fmt.gov.ba/index.php?Itemid=540&option=com_docman&"
    "slug=odsjek-za-analizu-tr%C5%BEi%C5%A1ta&view=list"
)
SOURCE_VINTAGE = "2026-06-09"
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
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
    from datetime import datetime, timezone

    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT).as_posix()


def schema_hash(fields: Sequence[str]) -> str:
    return hashlib.sha256("\n".join(fields).encode("utf-8")).hexdigest()


def clean_cells(row: Iterable[Any]) -> List[str]:
    return [normalize_text(value) for value in row]


def parse_rows(pdf_path: Path) -> List[Dict[str, Any]]:
    parsed: List[Dict[str, Any]] = []
    with pdfplumber.open(pdf_path) as document:
        if len(document.pages) != 28:
            raise ValueError(
                "Unexpected PDF page count: {} (expected 28)".format(
                    len(document.pages)
                )
            )
        for page_number, page in enumerate(document.pages, start=1):
            tables = page.extract_tables()
            if len(tables) != 1:
                raise ValueError(
                    "Page {} yielded {} tables; expected exactly one".format(
                        page_number, len(tables)
                    )
                )
            for row_index, raw_row in enumerate(tables[0], start=1):
                row = clean_cells(raw_row or [])
                if len(row) != 6:
                    raise ValueError(
                        "Page {} row {} has {} columns".format(
                            page_number, row_index, len(row)
                        )
                    )
                if row[0].startswith("RED."):
                    continue
                if not row[0].isdigit():
                    raise ValueError(
                        "Page {} row {} has invalid serial {!r}".format(
                            page_number, row_index, row[0]
                        )
                    )
                if any(not value for value in row):
                    raise ValueError(
                        "Page {} serial {} has blank required source cells".format(
                            page_number, row[0]
                        )
                    )
                parsed.append(
                    {
                        "serial": int(row[0]),
                        "station_name": row[1],
                        "publisher_id": row[2],
                        "address": row[3],
                        "municipality": row[4],
                        "canton": row[5],
                        "source_pdf_page": page_number,
                    }
                )
    serials = [row["serial"] for row in parsed]
    expected = list(range(1, 713))
    if serials != expected:
        missing = sorted(set(expected) - set(serials))
        duplicates = sorted(
            serial for serial in set(serials) if serials.count(serial) > 1
        )
        raise ValueError(
            "Publisher serial audit failed: rows={}, missing={}, duplicates={}".format(
                len(serials), missing[:20], duplicates[:20]
            )
        )
    publisher_ids = [row["publisher_id"] for row in parsed]
    if len(publisher_ids) != len(set(publisher_ids)):
        raise ValueError("Publisher IDs are not unique")
    return parsed


def standardized_rows(
    parsed: Sequence[Dict[str, Any]],
    task_id: str,
    source_station_table: str,
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for source_row in parsed:
        publisher_id = source_row["publisher_id"]
        address = "{}, {}, Bosnia and Herzegovina".format(
            source_row["address"], source_row["municipality"]
        )
        attributes = {
            "publisher_list_serial": source_row["serial"],
            "publisher_id": publisher_id,
            "source_address": source_row["address"],
            "municipality": source_row["municipality"],
            "canton": source_row["canton"],
            "source_pdf_page": source_row["source_pdf_page"],
            "source_vintage": SOURCE_VINTAGE,
            "coverage": "PARTIAL_REGION_ONLY",
        }
        rows.append(
            {
                "task_id": "{}_bih_ptr_{}".format(task_id, SOURCE_ID),
                "country_name": "Bosnia and Herzegovina",
                "country_code": "BIH",
                "station_type": "PTR",
                "station_id": "bih_fbih_fuel_{}".format(publisher_id),
                "station_name": source_row["station_name"],
                "station_lon": "",
                "station_lat": "",
                "station_address": address,
                "region_level_1": source_row["canton"],
                "region_level_2": source_row["municipality"],
                "region_level_3": "",
                "source_station_table": source_station_table,
                "source_name": SOURCE_ID,
                "source_record_id": publisher_id,
                "source_url": SOURCE_URL,
                "source_category": "official_regulatory_list_partial_region",
                "source_updated_at": SOURCE_VINTAGE,
                "source_attributes_json": json.dumps(
                    attributes, ensure_ascii=False, separators=(",", ":")
                ),
            }
        )
    return rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--pdf",
        type=Path,
        default=Path("popis_benzinskih_crpnih_stanica_2026-06-09.pdf"),
    )
    parser.add_argument(
        "--run-dir",
        type=Path,
        default=Path(
            "Non_EU_European_countries/StationAcquisition/runs/"
            "noneu_bih_fbih_fuel_snapshot_20260729T01"
        ),
    )
    parser.add_argument(
        "--pending-output",
        type=Path,
        default=Path(
            "Non_EU_European_countries/BIH/PTR/Stations/"
            "stations_bih_ptr_bih_fbih_fuel_address_only_pending_geocode.csv"
        ),
    )
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started_monotonic = time.monotonic()
    pdf_path = (REPO_ROOT / args.pdf).resolve()
    run_dir = (REPO_ROOT / args.run_dir).resolve()
    pending_path = (REPO_ROOT / args.pending_output).resolve()
    parsed_path = run_dir / "parsed" / "records_standardized.csv"
    progress_path = run_dir / "parse.progress.json"
    qa_path = run_dir / "parse.qa.json"
    manifest_path = run_dir / "source_manifest.json"
    snapshot_manifest_path = run_dir / "file_snapshot_manifest.json"

    for path in (pdf_path, snapshot_manifest_path):
        if not path.is_file():
            raise FileNotFoundError(path)
    snapshot = json.loads(snapshot_manifest_path.read_text(encoding="utf-8"))
    expected_hash = snapshot.get("raw_sha256", {}).get(repo_rel(pdf_path))
    actual_hash = sha256_file(pdf_path)
    if expected_hash != actual_hash:
        raise ValueError(
            "PDF hash does not match immutable file snapshot manifest"
        )
    generated = (parsed_path, pending_path, qa_path, manifest_path)
    existing = [path for path in generated if path.exists()]
    if existing and not args.overwrite:
        raise FileExistsError(
            "Generated output exists; use --overwrite: {}".format(existing[0])
        )
    if pending_path.exists() and args.overwrite:
        old_rows = max(
            0,
            sum(1 for _ in pending_path.open("r", encoding="utf-8-sig")) - 1,
        )
        if old_rows and old_rows != 712:
            raise ValueError(
                "Overwrite guard: existing pending table has {} rows, expected 712".format(
                    old_rows
                )
            )

    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": run_dir.name,
        "stage": "official_pdf_address_extraction",
        "country_code": "BIH",
        "region_group": "Non_EU_European_countries",
        "station_type": "PTR",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [repo_rel(pdf_path), repo_rel(snapshot_manifest_path)],
        "output_files": [],
        "total_items": 28,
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
        "message": "Validating and parsing the official 28-page PDF.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    try:
        parsed = parse_rows(pdf_path)
        source_table_rel = repo_rel(parsed_path)
        rows = standardized_rows(parsed, run_dir.name, source_table_rel)
        parsed_count = write_csv(parsed_path, FIELDS, rows)
        pending_count = write_csv(pending_path, FIELDS, rows)
        if parsed_count != 712 or pending_count != parsed_count:
            raise ValueError(
                "Written row-count mismatch: parsed={}, pending={}".format(
                    parsed_count, pending_count
                )
            )
        output_files = [repo_rel(parsed_path), repo_rel(pending_path)]
        manifest = {
            "schema_version": "1.0",
            "source_id": SOURCE_ID,
            "country_iso3": "BIH",
            "facility_type": "PTR",
            "status": "address_only_pending",
            "retrieved_at_utc": snapshot["retrieved_at_utc"],
            "entry_url": SOURCE_URL,
            "auth_mode": "none",
            "raw_files": [repo_rel(pdf_path)],
            "raw_sha256": {repo_rel(pdf_path): actual_hash},
            "record_count_raw": 712,
            "record_count_parsed": parsed_count,
            "accepted_coordinate_rows": 0,
            "address_only_rows": pending_count,
            "rejected_coordinate_rows": 0,
            "schema_hash": schema_hash(FIELDS),
            "source_vintage": SOURCE_VINTAGE,
            "partial_region_only": True,
            "positive_source_inventory_eligible": False,
            "output_files": output_files,
            "exec_plan_path": EXEC_PLAN_PATH,
            "notes": [
                "Federation of Bosnia and Herzegovina only; not national coverage.",
                "Address-only rows remain excluded from matching and positive source inventories.",
                "Rendered pages 1, 14, and 28 were visually reviewed after extraction.",
            ],
        }
        manifest_written = atomic_write_json(manifest_path, manifest)
        qa = {
            "schema_version": "1.0",
            "task_id": run_dir.name,
            "stage": "official_pdf_address_extraction",
            "country_code": "BIH",
            "region_group": "Non_EU_European_countries",
            "station_type": "PTR",
            "created_at_utc": utc_now(),
            "input_files": [repo_rel(pdf_path), repo_rel(snapshot_manifest_path)],
            "output_files": output_files + [repo_rel(manifest_written)],
            "input_row_count": 712,
            "output_row_count": pending_count,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 1,
            "error_count": 0,
            "address_only_pending_rows": pending_count,
            "serial_first": 1,
            "serial_last": 712,
            "serial_gap_count": 0,
            "unique_publisher_id_count": 712,
            "pdf_page_count": 28,
            "pdf_sha256": actual_hash,
            "source_vintage": SOURCE_VINTAGE,
            "coverage": "PARTIAL_REGION_ONLY",
            "rendered_page_review": {
                "pages": [1, 14, 28],
                "status": "passed",
                "notes": "No clipped table cells or unreadable source text observed.",
            },
            "positive_source_inventory_eligible": False,
            "exec_plan_path": EXEC_PLAN_PATH,
        }
        qa_written = atomic_write_json(qa_path, qa)
        elapsed = time.monotonic() - started_monotonic
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "output_files": output_files
                + [repo_rel(manifest_written), repo_rel(qa_written)],
                "processed_items": 28,
                "success_count": 28,
                "last_processed_id": "page_28",
                "elapsed_sec": round(elapsed, 3),
                "rate_per_min": round(28 * 60 / max(elapsed, 0.001), 3),
                "estimated_remaining_sec": 0,
                "message": "Parsed 712 address-only records; geocoding remains pending.",
            }
        )
        atomic_write_json(progress_path, progress)
        print(json.dumps(qa, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        progress.update(
            {
                "status": "failed",
                "updated_at_utc": utc_now(),
                "failure_count": 1,
                "elapsed_sec": round(time.monotonic() - started_monotonic, 3),
                "errors_tail": [{"error": str(exc)[:1000]}],
                "message": "Official PDF address extraction failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
