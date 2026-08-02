"""Re-read and hash-validate station-acquisition delivery folders."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from typing import Any, Dict, List

from pipeline_shared.geospatial_asset_utils import write_json_resilient
from pipeline_shared.prepare_station_acquisition_delivery import (
    FORBIDDEN_NAMES,
    secret_pattern_indexes,
    sha256_file,
    utc_now,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
CONTROL_FILES = {
    "DeliveryInventory/delivery_manifest.csv",
    "DeliveryInventory/delivery_qa.json",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region-group", action="append", required=True)
    parser.add_argument("--delivery-name", default="station_acquisition_20260729")
    parser.add_argument("--exec-plan-path", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    for region_group in args.region_group:
        region_root = REPO_ROOT / region_group
        delivery_root = region_root / "Delivery" / args.delivery_name
        manifest_path = (
            delivery_root / "DeliveryInventory" / "delivery_manifest.csv"
        )
        with manifest_path.open("r", encoding="utf-8-sig", newline="") as handle:
            manifest_rows = list(csv.DictReader(handle))
        progress_path = (
            region_root
            / "Results"
            / "station_acquisition_delivery_validation.progress.json"
        )
        qa_root_path = (
            region_root
            / "Results"
            / "station_acquisition_delivery_validation.qa.json"
        )
        base: Dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": "{}_station_acquisition_delivery_validation".format(
                region_group.lower()
            ),
            "stage": "station_acquisition_delivery_validation",
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MULTI",
            "status": "running",
            "started_at_utc": utc_now(),
            "updated_at_utc": utc_now(),
            "input_files": [
                manifest_path.relative_to(REPO_ROOT).as_posix()
            ],
            "output_files": [qa_root_path.relative_to(REPO_ROOT).as_posix()],
            "total_items": len(manifest_rows),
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
            "message": "Re-reading delivered payload hashes.",
            "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
        }
        write_json_resilient(progress_path, base)
        mismatches: List[str] = []
        for index, row in enumerate(manifest_rows, start=1):
            path = delivery_root / row["delivery_path"]
            if not path.is_file():
                mismatches.append(row["delivery_path"] + ":missing")
            elif path.stat().st_size != int(row["size_bytes"]):
                mismatches.append(row["delivery_path"] + ":size")
            elif sha256_file(path) != row["sha256"]:
                mismatches.append(row["delivery_path"] + ":sha256")
            base.update(
                {
                    "updated_at_utc": utc_now(),
                    "processed_items": index,
                    "success_count": index - len(mismatches),
                    "failure_count": len(mismatches),
                    "last_processed_id": row["delivery_path"],
                    "errors_tail": mismatches[-5:],
                }
            )
            write_json_resilient(progress_path, base)

        actual_files = {
            path.relative_to(delivery_root).as_posix()
            for path in delivery_root.rglob("*")
            if path.is_file()
        }
        manifested_files = {row["delivery_path"] for row in manifest_rows}
        unexpected = sorted(actual_files - manifested_files - CONTROL_FILES)
        missing_controls = sorted(CONTROL_FILES - actual_files)
        forbidden = sorted(
            relative
            for relative in actual_files
            if (
                Path(relative).name in FORBIDDEN_NAMES
                or Path(relative).name.startswith(".env")
                or "__pycache__" in Path(relative).parts
                or Path(relative).suffix.lower()
                in {".pbf", ".parquet", ".part", ".zip", ".7z"}
            )
        )
        secret_hits = sorted(
            relative
            for relative in actual_files
            if secret_pattern_indexes(delivery_root / relative)
        )
        regional_source = region_root / "Sources" / "位置信息及来源.md"
        latin_legacy_source = (
            region_root / "Sources" / "位置信息及来源1.md"
        )
        if (
            region_group == "Latin_America"
            and latin_legacy_source.exists()
        ):
            regional_source = latin_legacy_source
        delivered_source = delivery_root / "Sources" / regional_source.name
        source_match = (
            regional_source.is_file()
            and delivered_source.is_file()
            and regional_source.read_bytes() == delivered_source.read_bytes()
        )
        error_count = (
            len(mismatches)
            + len(unexpected)
            + len(missing_controls)
            + len(forbidden)
            + len(secret_hits)
            + (0 if source_match else 1)
        )
        qa: Dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": base["task_id"],
            "stage": base["stage"],
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MULTI",
            "status": "completed" if error_count == 0 else "failed",
            "created_at_utc": utc_now(),
            "input_files": base["input_files"],
            "output_files": [
                qa_root_path.relative_to(REPO_ROOT).as_posix(),
                (
                    delivery_root / "DeliveryInventory" / "delivery_qa.json"
                ).relative_to(REPO_ROOT).as_posix(),
            ],
            "input_row_count": len(manifest_rows),
            "output_row_count": len(actual_files),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": error_count,
            "delivery_mode": "folder",
            "delivery_file_count": len(actual_files),
            "manifested_payload_file_count": len(manifested_files),
            "delivery_control_file_count": len(CONTROL_FILES),
            "hash_mismatch_count": len(mismatches),
            "unexpected_file_count": len(unexpected),
            "missing_control_file_count": len(missing_controls),
            "forbidden_file_count": len(forbidden),
            "secret_scan_hit_count": len(secret_hits),
            "regional_source_table_matches_current": source_match,
            "compressed_archive_created": False,
            "mismatches": mismatches,
            "unexpected_files": unexpected,
            "missing_control_files": missing_controls,
            "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
        }
        write_json_resilient(qa_root_path, qa)
        write_json_resilient(
            delivery_root / "DeliveryInventory" / "delivery_qa.json", qa
        )
        base.update(
            {
                "status": qa["status"],
                "updated_at_utc": utc_now(),
                "processed_items": len(manifest_rows),
                "success_count": len(manifest_rows) - len(mismatches),
                "failure_count": error_count,
                "output_files": qa["output_files"],
                "errors_tail": (
                    mismatches + unexpected + missing_controls + forbidden + secret_hits
                )[-5:],
                "message": "Delivery validation finished.",
            }
        )
        write_json_resilient(progress_path, base)
        print(
            "{}: status={} files={} payload={} errors={}".format(
                region_group,
                qa["status"],
                qa["delivery_file_count"],
                qa["manifested_payload_file_count"],
                error_count,
            )
        )
        if error_count:
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
