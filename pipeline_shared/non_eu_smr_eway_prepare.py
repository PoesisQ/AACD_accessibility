from __future__ import annotations

import argparse
import hashlib
import re
from pathlib import Path
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup, NavigableString, Tag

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
REGION = "Non_EU_European_countries"
ISO3 = "SMR"
SOURCE_ID = "smr_visit_eway"
SOURCE_URL = (
    "https://www.visitsanmarino.com/pub1/VisitSM/en/contenuto/"
    "Vivi/mobilit%C3%A0-sostenibile.html"
)
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def parse_sites(payload: bytes):
    soup = BeautifulSoup(payload, "html.parser")
    marker = soup.find("strong", string=re.compile("electric car charging stations", re.I))
    if marker is None:
        raise ValueError("San Marino E-Way station heading is missing")
    paragraph = marker.find_next("p")
    locality = ""
    rows = []
    for child in paragraph.children:
        if isinstance(child, Tag) and child.name == "strong":
            locality = child.get_text(" ", strip=True)
        elif isinstance(child, NavigableString):
            text = re.sub(r"\s+", " ", str(child)).strip()
            match = re.match(r"^(\d{2})\s+(.+)$", text)
            if match:
                rows.append(
                    {
                        "number": match.group(1),
                        "address": match.group(2),
                        "locality": locality,
                    }
                )
    if [row["number"] for row in rows] != [
        "{:02d}".format(index) for index in range(1, 23)
    ]:
        raise ValueError("San Marino E-Way serials are not exactly 01..22")
    return rows


def main() -> None:
    args = parse_args()
    run_dir = REPO_ROOT / REGION / "StationAcquisition" / "runs" / args.run_id
    source_dir = run_dir / ISO3 / "EV" / SOURCE_ID
    raw_path = source_dir / "raw" / "page.html"
    parsed_path = source_dir / "parsed" / "address_only.csv"
    pending = (
        REPO_ROOT
        / REGION
        / ISO3
        / "EV"
        / "Stations"
        / "stations_smr_ev_smr_visit_eway_address_only_pending_geocode.csv"
    )
    progress_path = run_dir / "acquisition.progress.json"
    started = utc_now()
    progress = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": ISO3,
        "region_group": REGION,
        "station_type": "EV",
        "status": "running",
        "started_at_utc": started,
        "updated_at_utc": started,
        "total_items": 22,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "message": "San Marino E-Way preflight started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    run_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(progress_path, progress)
    if args.dry_run:
        progress.update(
            status="completed",
            updated_at_utc=utc_now(),
            processed_items=22,
            skipped_count=22,
            message="Dry run completed without network calls.",
        )
        atomic_write_json(progress_path, progress)
        return
    if pending.exists() and not args.overwrite:
        raise FileExistsError("Refusing overwrite without --overwrite: {}".format(pending))
    request = Request(SOURCE_URL, headers={"User-Agent": "AAACDEIM/1.0"})
    with urlopen(request, timeout=90) as response:
        payload = response.read()
        status = int(response.status)
        content_type = str(response.headers.get("Content-Type", ""))
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_bytes(payload)
    source_rows = parse_sites(payload)
    rows = []
    for item in source_rows:
        identity = "{}|{}|{}".format(
            item["number"], item["locality"], item["address"]
        )
        rows.append(
            make_station_record(
                run_id=args.run_id,
                country_name="San Marino",
                iso3=ISO3,
                facility_type="EV",
                source_id=SOURCE_ID,
                source_table=rel(parsed_path),
                source_url=SOURCE_URL,
                source_record_id="smr-eway-{}".format(item["number"]),
                name="E-Way {} {}".format(item["number"], item["address"]),
                address="{address}, {locality}, San Marino".format(**item),
                region1=item["locality"],
                category="public EV charging station",
                attributes={
                    "coverage_scope": "OFFICIAL_NETWORK",
                    "source_serial": item["number"],
                    "required_place_tokens": [
                        item["locality"],
                        item["address"].split(" - ")[0],
                    ],
                    "identity_sha256": hashlib.sha256(
                        identity.encode("utf-8")
                    ).hexdigest(),
                    "coordinate_method": "pending_google_places_text_search",
                },
            )
        )
    write_csv(parsed_path, STANDARD_STATION_FIELDS, rows)
    write_csv(pending, STANDARD_STATION_FIELDS, rows)
    manifest = {
        "source_id": SOURCE_ID,
        "country_iso3": ISO3,
        "facility_type": "EV",
        "status": "partial",
        "retrieved_at_utc": utc_now(),
        "entry_url": SOURCE_URL,
        "auth_mode": "none",
        "http_statuses": [status],
        "content_type": content_type,
        "raw_files": [rel(raw_path)],
        "raw_sha256": {rel(raw_path): sha256_file(raw_path)},
        "record_count_raw": 22,
        "record_count_parsed": 22,
        "accepted_coordinate_rows": 0,
        "address_only_rows": 22,
        "rejected_coordinate_rows": 0,
        "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
        "license_or_permission": "Official public tourism page; redistribution license not stated.",
        "partial_network_only": False,
        "source_date_unknown": True,
        "output_files": [rel(parsed_path), rel(pending)],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(source_dir / "source_manifest.json", manifest)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_acquisition",
        "country_code": ISO3,
        "region_group": REGION,
        "station_type": "EV",
        "created_at_utc": utc_now(),
        "input_files": manifest["raw_files"],
        "output_files": manifest["output_files"],
        "input_row_count": 22,
        "output_row_count": 22,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 1,
        "error_count": 0,
        "accepted_coordinate_rows": 0,
        "address_only_pending_rows": 22,
        "notes": ["Official 22-site car-charger list; bicycle charger excluded."],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(source_dir / "qa_summary.json", qa)
    atomic_write_json(run_dir / "acquisition.qa.json", qa)
    progress.update(
        status="completed",
        updated_at_utc=utc_now(),
        processed_items=22,
        success_count=22,
        output_files=manifest["output_files"],
        message="San Marino E-Way address preparation completed.",
    )
    atomic_write_json(progress_path, progress)


if __name__ == "__main__":
    main()
