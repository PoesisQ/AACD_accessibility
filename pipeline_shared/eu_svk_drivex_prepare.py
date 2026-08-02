from __future__ import annotations

import argparse
import hashlib
import re
from pathlib import Path
from typing import Any, Dict, List, Mapping

import httpx
import pdfplumber

from pipeline_shared.station_acquisition.adapters import (
    STANDARD_STATION_FIELDS,
    make_station_record,
)
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    atomic_write_text,
    schema_hash,
    sha256_file,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION = "EU"
ISO3 = "SVK"
SOURCE_ID = "svk_zse_drivex_pdf"
SOURCE_URL = (
    "https://zsedrive.sk/api/web/v1/files/downloadFiles/"
    "ZSE%20Drive%20zoznam%20NS%20DriveX-1742292181304.pdf"
)
PLAN_PATH = (
    ".agent/plans/active/2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
OBSERVATION_DATE = "2025-04-01"
EXPECTED_SITES: Mapping[str, Dict[str, Any]] = {
    "ZSE DriveX BA Landererova": {
        "equipment_count": 4,
        "query": "ZSE Drive Landererova, Bratislava, Slovakia",
        "tokens": ["Landererova", "Bratislava"],
    },
    "ZSE DriveX BA OC Nivy -2PP": {
        "equipment_count": 4,
        "query": "ZSE Drive OC Nivy, Bratislava, Slovakia",
        "tokens": ["Nivy", "Bratislava"],
    },
    "ZSE DriveX BA OC Bory Mall": {
        "equipment_count": 3,
        "query": "ZSE Drive Bory Mall, Bratislava, Slovakia",
        "tokens": ["Bory", "Bratislava"],
    },
    "ZSE DriveX BB OC Europa": {
        "equipment_count": 2,
        "query": "ZSE Drive Europa, Banska Bystrica, Slovakia",
        "tokens": ["Europa", "Bystrica"],
    },
    "ZSE DriveX KE OC Galéria": {
        "equipment_count": 4,
        "query": "ZSE Drive Galeria, Kosice, Slovakia",
        "tokens": ["Galeria", "Kosice"],
    },
    "ZSE DriveX TN Slovnaft Chocholná smer Brno": {
        "equipment_count": 2,
        "query": "ZSE Drive Slovnaft Chocholna smer Brno, Slovakia",
        "tokens": ["Chocholna", "Brno"],
    },
    "ZSE DriveX TN Slovnaft Chocholná smer TN": {
        "equipment_count": 2,
        "query": "ZSE Drive Slovnaft Chocholna smer Trencin, Slovakia",
        "tokens": ["Chocholna", "Trencin"],
    },
    "ZSE DriveX BA D4 Rovinka smer Wien": {
        "equipment_count": 4,
        "query": "ZSE Drive D4 Rovinka smer Wien, Slovakia",
        "tokens": ["Rovinka", "Wien"],
    },
    "ZSE DriveX BA D4 Rovinka smer TT": {
        "equipment_count": 4,
        "query": "ZSE Drive D4 Rovinka smer Trnava, Slovakia",
        "tokens": ["Rovinka", "Trnava"],
    },
    "ZSE DriveX ZM R1 Terminál Beladice": {
        "equipment_count": 8,
        "query": "ZSE Drive R1 Terminal Beladice, Slovakia",
        "tokens": ["Beladice"],
    },
    "ZSE DriveX ZM R1 Tanker Čaradice": {
        "equipment_count": 2,
        "query": "ZSE Drive R1 Tanker Caradice, Slovakia",
        "tokens": ["Caradice"],
    },
    "ZSE DriveX ZV R1 Slovnaft Budča smer NR": {
        "equipment_count": 2,
        "query": "ZSE Drive Slovnaft Budca smer Nitra, Slovakia",
        "tokens": ["Budca", "Nitra"],
    },
    "ZSE DriveX ZV R1 Slovnaft Budča smer BB": {
        "equipment_count": 2,
        "query": "ZSE Drive Slovnaft Budca smer Banska Bystrica, Slovakia",
        "tokens": ["Budca", "Bystrica"],
    },
    "ZSE DriveX TT Empark HDV": {
        "equipment_count": 1,
        "query": "ZSE Drive Empark HDV, Seredska 247/4012, Trnava, Slovakia",
        "tokens": ["Seredska", "Trnava"],
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def relative(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def parse_equipment_counts(text: str) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for site_name, spec in EXPECTED_SITES.items():
        if site_name.endswith(" HDV"):
            count = len(re.findall(re.escape(site_name), text))
        else:
            count = len(
                re.findall(
                    re.escape(site_name) + r"\s+Ultra\s*\d+",
                    text,
                    flags=re.UNICODE,
                )
            )
        counts[site_name] = count
        if count != int(spec["equipment_count"]):
            raise ValueError(
                "DriveX PDF schema/count changed for {}: expected {}, found {}".format(
                    site_name, spec["equipment_count"], count
                )
            )
    if sum(counts.values()) != 44:
        raise ValueError(
            "DriveX PDF equipment total changed: expected 44, found {}".format(
                sum(counts.values())
            )
        )
    return counts


def build_rows(
    run_id: str, parsed_path: Path, counts: Mapping[str, int], dry_run: bool
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for site_name, spec in EXPECTED_SITES.items():
        digest = hashlib.sha256(site_name.encode("utf-8")).hexdigest()[:16]
        rows.append(
            make_station_record(
                run_id=run_id,
                country_name="Slovakia",
                iso3=ISO3,
                facility_type="EV",
                source_id=SOURCE_ID,
                source_table=(
                    relative(parsed_path)
                    if not dry_run
                    else "runtime-only/svk_zse_drivex_pdf"
                ),
                source_url=SOURCE_URL,
                source_record_id="svk-drivex-{}".format(digest),
                name=site_name,
                address=str(spec["query"]),
                category="DriveX public ultra-fast charging site",
                source_updated_at=OBSERVATION_DATE,
                attributes={
                    "coverage_scope": "PARTIAL_NETWORK_ONLY",
                    "temporal_role": "STALE_BUT_USABLE",
                    "equipment_count": counts[site_name],
                    "coordinate_status": "pending_google_places_text_search",
                    "map_query": spec["query"],
                    "required_place_tokens": spec["tokens"],
                    "operator_aliases": ["ZSE Drive", "ZSE DriveX"],
                    "coordinate_resolution_hint_source_url": (
                        "https://www.eurowag.com/company/press-releases/"
                        "second-truck-park-in-slovakia"
                        if site_name.endswith("Empark HDV")
                        else ""
                    ),
                    "physical_site_grouping": (
                        "PDF equipment rows grouped after removing the trailing "
                        "Ultra equipment number; carriageway direction retained."
                    ),
                },
            )
        )
    return rows


def main() -> int:
    args = parse_args()
    run_dir = REPO_ROOT / REGION / "StationAcquisition" / "runs" / args.run_id
    source_dir = run_dir / ISO3 / "EV" / SOURCE_ID
    raw_path = source_dir / "raw" / "drivex_station_list.pdf"
    text_path = source_dir / "parsed" / "pdf_text.txt"
    parsed_path = source_dir / "parsed" / "address_only.csv"
    target = (
        REPO_ROOT
        / REGION
        / ISO3
        / "EV"
        / "Stations"
        / "stations_svk_ev_svk_zse_drivex_pdf_address_only_pending_geocode.csv"
    )
    progress_path = run_dir / "acquisition.progress.json"
    started = utc_now()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": ISO3,
        "region_group": REGION,
        "station_type": "EV",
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
        "message": "Slovakia DriveX PDF extraction started.",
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
        if not response.content.startswith(b"%PDF"):
            raise ValueError("DriveX download is not a PDF")
        if not args.dry_run:
            if raw_path.exists():
                raise FileExistsError(
                    "Immutable raw evidence already exists: {}".format(raw_path)
                )
            raw_path.parent.mkdir(parents=True, exist_ok=True)
            raw_path.write_bytes(response.content)
            pdf_input = raw_path
        else:
            temp_path = REPO_ROOT / "tmp" / "pdfs" / "svk_drivex_dry_run.pdf"
            temp_path.parent.mkdir(parents=True, exist_ok=True)
            temp_path.write_bytes(response.content)
            pdf_input = temp_path
        with pdfplumber.open(pdf_input) as document:
            if len(document.pages) != 1:
                raise ValueError(
                    "DriveX PDF page count changed: expected 1, found {}".format(
                        len(document.pages)
                    )
                )
            text = document.pages[0].extract_text(
                x_tolerance=1, y_tolerance=3, layout=True
            )
        counts = parse_equipment_counts(text)
        rows = build_rows(args.run_id, parsed_path, counts, args.dry_run)
        ids = [str(row["source_record_id"]) for row in rows]
        if len(rows) != 14 or len(ids) != len(set(ids)):
            raise ValueError("DriveX physical-site grouping is not 14 unique rows")
        if target.exists() and not args.overwrite and not args.dry_run:
            raise FileExistsError("{} exists; use --overwrite".format(target))
        if not args.dry_run:
            if target.exists():
                snapshot_path = run_dir / "pre_overwrite_target.json"
                existing_rows = max(
                    0,
                    len(target.read_text(encoding="utf-8-sig").splitlines()) - 1,
                )
                atomic_write_json(
                    snapshot_path,
                    {
                        "path": relative(target),
                        "row_count": existing_rows,
                        "size_bytes": target.stat().st_size,
                        "sha256": sha256_file(target),
                    },
                )
                progress["checkpoint_files"].append(relative(snapshot_path))
                atomic_write_json(progress_path, progress)
            atomic_write_text(text_path, text)
            write_csv(parsed_path, STANDARD_STATION_FIELDS, rows)
            write_csv(target, STANDARD_STATION_FIELDS, rows)
            manifest = {
                "raw_files": [relative(raw_path)],
                "source_id": SOURCE_ID,
                "country_iso3": ISO3,
                "facility_type": "EV",
                "status": "completed",
                "retrieved_at_utc": utc_now(),
                "entry_url": SOURCE_URL,
                "auth_mode": "none",
                "raw_sha256": {relative(raw_path): sha256_file(raw_path)},
                "record_count_raw": 44,
                "record_count_parsed": len(rows),
                "accepted_coordinate_rows": 0,
                "address_only_rows": len(rows),
                "rejected_coordinate_rows": 0,
                "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
                "license_or_permission": (
                    "LICENSE_UNKNOWN: public ZSE Drive download; retain source "
                    "attribution and re-check redistribution terms"
                ),
                "partial_network_only": True,
                "source_date_unknown": False,
                "source_updated_at": OBSERVATION_DATE,
                "output_files": [
                    relative(text_path),
                    relative(parsed_path),
                    relative(target),
                ],
                "exec_plan_path": PLAN_PATH,
                "notes": [
                    "The April 2025 operator list is stale but usable as a provisional baseline.",
                    "Forty-four equipment labels were grouped into 14 physical sites; carriageway directions remain separate sites.",
                    "Address-only rows are not positive source evidence until Places Text Search resolves in-country station matches.",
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
                "message": "Slovakia DriveX PDF extraction completed.",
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
                "station_type": "EV",
                "created_at_utc": utc_now(),
                "input_files": [] if args.dry_run else [relative(raw_path)],
                "output_files": [] if args.dry_run else [relative(target)],
                "input_row_count": 44,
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
                    {"error": type(exc).__name__, "message": str(exc)[:500]}
                ],
                "message": "Slovakia DriveX PDF extraction failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
