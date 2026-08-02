"""Import a network-near Overture extraction into the canonical acquisition run."""

from __future__ import annotations

import argparse
import csv
import json
import shutil
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict

from pipeline_shared.station_acquisition.adapters import OvertureAdapter
from pipeline_shared.station_acquisition.config import load_config, validate_config
from pipeline_shared.station_acquisition.normalizers import normalize_overture_rows
from pipeline_shared.station_acquisition.io_utils import normalize_text, write_csv
from pipeline_shared.station_acquisition.runner import AcquisitionRunner


REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = REPO_ROOT / "Southwest_Pacific" / "StationAcquisition" / "config"


def copy_evidence(source: Path, destination: Path) -> list[Path]:
    destination.mkdir(parents=True, exist_ok=True)
    copied = []
    for path in sorted(source.iterdir()):
        if path.is_file():
            target = destination / path.name
            shutil.copy2(path, target)
            copied.append(target)
    return copied


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--country", required=True)
    parser.add_argument("--stac-evidence-dir", type=Path, required=True)
    parser.add_argument("--remote-output-dir", type=Path, required=True)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()

    iso3 = args.country.upper()
    config = load_config(CONFIG_DIR)
    errors = validate_config(config)
    if errors:
        raise ValueError("Invalid acquisition config: {}".format(errors))
    runner = AcquisitionRunner(
        config,
        args.run_id,
        overwrite=args.overwrite,
        source_filter=["overture_places"],
        country_filter=[iso3],
    )
    groups = runner._source_groups
    if len(groups) != 1:
        raise ValueError("Expected one Overture source group for {}, found {}.".format(iso3, len(groups)))
    country, source, facilities = groups[0]

    remote_qa_path = args.remote_output_dir / "qa.json"
    remote_qa = json.loads(remote_qa_path.read_text(encoding="utf-8"))
    if remote_qa.get("status") != "completed" or not remote_qa.get("antimeridian_safe"):
        raise ValueError("Remote extraction QA is not completed and antimeridian-safe.")
    if sorted(remote_qa.get("allowlist") or []) != sorted(
        category
        for categories in OvertureAdapter.ALLOWLIST.values()
        for category in categories
    ):
        raise ValueError("Remote category allowlist does not match the canonical adapter.")

    run_raw = runner.run_dir / "_shared" / source.source_id / iso3 / "raw"
    stac_files = copy_evidence(args.stac_evidence_dir.resolve(), run_raw)
    remote_files = copy_evidence(
        args.remote_output_dir.resolve(),
        run_raw / "network_near_extract",
    )
    candidate_path = run_raw / "network_near_extract" / "candidate_categories.csv"
    with candidate_path.open("r", encoding="utf-8", newline="") as handle:
        candidate_rows = [dict(row) for row in csv.DictReader(handle)]
    if len(candidate_rows) != int(remote_qa.get("candidate_row_count", -1)):
        raise ValueError("Remote candidate CSV row count does not match remote QA.")

    selected_items = json.loads((run_raw / "stac_selected_items.json").read_text(encoding="utf-8"))
    release_id = ""
    if selected_items:
        href = str(selected_items[0].get("href", ""))
        marker = "/release/"
        if marker in href:
            release_id = href.split(marker, 1)[1].split("/", 1)[0]
    bbox_payload = json.loads((run_raw / "query_bboxes.json").read_text(encoding="utf-8"))
    country_bboxes = (bbox_payload.get("country_bboxes") or {}).get(iso3) or []
    if not country_bboxes or any(float(bbox[2]) - float(bbox[0]) > 180 for bbox in country_bboxes):
        raise ValueError("Imported query bboxes are missing or not antimeridian-safe.")

    category_counts: Dict[str, int] = defaultdict(int)
    for row in candidate_rows:
        category = normalize_text(
            row.get("taxonomy_primary") or row.get("category_primary") or row.get("basic_category")
        )
        category_counts[category] += 1
    write_csv(
        runner.run_dir / "_shared" / source.source_id / iso3 / "qa" / "candidate_category_counts.csv",
        ["category", "row_count", "allowlisted_ptr", "allowlisted_ev"],
        [
            {
                "category": category,
                "row_count": count,
                "allowlisted_ptr": category.lower() in OvertureAdapter.ALLOWLIST["PTR"],
                "allowlisted_ev": category.lower() in OvertureAdapter.ALLOWLIST["EV"],
            }
            for category, count in sorted(category_counts.items())
        ],
    )

    all_raw_files = stac_files + remote_files
    for facility_type in facilities:
        source_dir = runner.run_dir / iso3 / facility_type / source.source_id
        normalized = normalize_overture_rows(
            candidate_rows,
            run_id=args.run_id,
            country_name=country.name,
            iso3=iso3,
            facility_type=facility_type,
            source_table=str(
                (source_dir / "parsed" / "records_standardized.csv").relative_to(config.repo_root)
            ).replace("\\", "/"),
            release_id=release_id,
        )
        result = runner._write_standardized(
            country,
            source,
            facility_type,
            normalized,
            len(candidate_rows),
            raw_files=all_raw_files,
        )
        result.manifest["overture_release_id"] = release_id
        result.manifest["overture_query_bboxes"] = country_bboxes
        result.manifest["candidate_category_counts"] = dict(category_counts)
        result.manifest["network_near_extract"] = {
            "used": True,
            "remote_task_id": remote_qa.get("task_id"),
            "asset_count": remote_qa.get("asset_count"),
            "candidate_row_count": remote_qa.get("candidate_row_count"),
            "remote_host_role": "network-near public-data extraction worker",
        }
        runner._finalize_result(result, entry_url=source.entry_url, auth_mode=source.auth_mode)
        runner.results.append(result)

    runner.progress.advance(
        "{}_{}".format(iso3, source.source_id),
        "completed",
        "{} Overture remote extraction imported".format(iso3),
    )
    runner._write_pending_tables()
    runner._write_reports()
    runner.progress.finish(runner._report_paths())
    print(
        json.dumps(
            {
                "run_id": args.run_id,
                "country_iso3": iso3,
                "candidate_rows": len(candidate_rows),
                "facility_types": list(facilities),
                "accepted_coordinate_rows": sum(row.accepted_coordinate_rows for row in runner.results),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
