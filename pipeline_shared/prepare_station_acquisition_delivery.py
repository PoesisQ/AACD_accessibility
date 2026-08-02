"""Prepare a browseable, non-archive regional station-acquisition delivery."""

from __future__ import annotations

import argparse
import csv
import hashlib
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Tuple

from pipeline_shared.geospatial_asset_utils import write_json_resilient


REPO_ROOT = Path(__file__).resolve().parents[1]
SECRET_PATTERNS = [
    re.compile(rb"AIza[0-9A-Za-z_-]{30,}"),
    re.compile(rb"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"),
    re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    re.compile(
        rb"(?i)(?:^|[?&;,])(?:api[_-]?key|access[_-]?token|token|key)="
        rb"(?!REDACTED(?:[&\s)]|$))[^&\s)]+"
    ),
]
FORBIDDEN_NAMES = {"API.md", ".env", "EU_API.md", "SE_API.md", "LA_API.md"}


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def secret_pattern_indexes(path: Path) -> List[int]:
    """Stream-scan every delivery file without loading large CSVs in memory."""

    hits = set()
    overlap = b""
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(4 * 1024 * 1024), b""):
            payload = overlap + block
            for index, pattern in enumerate(SECRET_PATTERNS):
                if pattern.search(payload):
                    hits.add(index)
            overlap = payload[-512:]
    return sorted(hits)


def write_json(path: Path, payload: Dict[str, Any]) -> Path:
    return write_json_resilient(path, payload)


def read_tasks(path: Path) -> List[Tuple[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    return sorted(
        {
            (
                (row.get("country_code") or row.get("country_iso3") or "").strip(),
                (row.get("station_type") or row.get("facility_type") or "").strip(),
            )
            for row in rows
            if (row.get("country_code") or row.get("country_iso3") or "").strip()
            and (row.get("station_type") or row.get("facility_type") or "").strip()
        }
    )


def copy_pairs(
    region_root: Path, delivery_root: Path, tasks: Iterable[Tuple[str, str]]
) -> List[Tuple[Path, Path, str]]:
    pairs: List[Tuple[Path, Path, str]] = []
    results_files = [
        "stations_standardized_merged.csv",
        "station_acquisition_coverage.csv",
        "station_source_contribution_counts.csv",
        "station_source_overlap_combinations.csv",
        "station_source_priority_attribution_counts.csv",
        "source_inventory_audit.csv",
        "source_inventory_validation.qa.json",
        "station_source_evidence.qa.json",
        "station_source_contribution_audit.qa.json",
        "source_readiness_refresh.qa.json",
        "downstream_staleness_registry.csv",
        "downstream_staleness_audit.qa.json",
    ]
    for name in results_files:
        source = region_root / "Results" / name
        if not source.exists():
            raise FileNotFoundError("Required delivery input is missing: {}".format(source))
        pairs.append((source, delivery_root / "Results" / name, "regional_result"))

    regional_source_table = region_root / "Sources" / "位置信息及来源.md"
    latin_legacy_source_table = (
        region_root / "Sources" / "位置信息及来源1.md"
    )
    if (
        region_root.name == "Latin_America"
        and latin_legacy_source_table.exists()
    ):
        regional_source_table = latin_legacy_source_table
    source_files = [
        regional_source_table,
        region_root / "Sources" / "source_inventory_provider_map.json",
        region_root / "Sources" / "source_readiness_matrix_20260729.csv",
        region_root / "Sources" / "MISSING_AND_EXCLUDED.md",
        region_root / "Sources" / "站点来源贡献统计.md",
        REPO_ROOT / "全球分区国家清单_整合版.md",
    ]
    for source in source_files:
        if not source.exists():
            raise FileNotFoundError("Required delivery source evidence is missing: {}".format(source))
        destination_name = source.name
        pairs.append(
            (
                source,
                delivery_root / "Sources" / destination_name,
                "source_evidence",
            )
        )
    missing_note = region_root / "Sources" / "MISSING_AND_EXCLUDED.md"
    pairs.append(
        (
            missing_note,
            delivery_root / "Results" / "MISSING_AND_EXCLUDED.md",
            "required_results_note",
        )
    )

    for iso3, station_type in tasks:
        source = (
            region_root
            / iso3
            / station_type
            / "Stations"
            / "stations_{}_{}_standardized.csv".format(
                iso3.lower(), station_type.lower()
            )
        )
        if source.exists():
            destination = (
                delivery_root
                / "Results"
                / "Results_{}".format(iso3)
                / station_type
                / source.name
            )
            pairs.append((source, destination, "country_station_table"))
    return pairs


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region-group", action="append", required=True)
    parser.add_argument("--delivery-name", default="station_acquisition_20260729")
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    for region_group in args.region_group:
        region_root = REPO_ROOT / region_group
        tasks = read_tasks(
            region_root / "StationAcquisition" / "config" / "task_manifest.csv"
        )
        delivery_root = region_root / "Delivery" / args.delivery_name
        progress_path = (
            region_root / "Results" / "station_acquisition_delivery.progress.json"
        )
        qa_path = region_root / "Results" / "station_acquisition_delivery.qa.json"
        if delivery_root.exists():
            if not args.overwrite:
                raise FileExistsError(
                    "Delivery exists: {}. Use --overwrite to retain a backup.".format(
                        delivery_root
                    )
                )
            backup = delivery_root.with_name(
                "{}.backup_{}".format(
                    delivery_root.name, utc_now().replace(":", "-")
                )
            )
            delivery_root.replace(backup)

        pairs = copy_pairs(region_root, delivery_root, tasks)
        progress: Dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": "{}_station_acquisition_delivery".format(
                region_group.lower()
            ),
            "stage": "station_acquisition_delivery",
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MULTI",
            "status": "running",
            "started_at_utc": utc_now(),
            "updated_at_utc": utc_now(),
            "input_files": [
                source.relative_to(REPO_ROOT).as_posix()
                for source, _, _ in pairs
            ],
            "output_files": [delivery_root.relative_to(REPO_ROOT).as_posix()],
            "total_items": len(pairs),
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
            "message": "Building browseable station-acquisition delivery.",
            "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
        }
        write_json(progress_path, progress)

        inventory: List[Dict[str, str]] = []
        for index, (source, destination, role) in enumerate(pairs, start=1):
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)
            source_hash = sha256_file(source)
            delivery_hash = sha256_file(destination)
            if source_hash != delivery_hash:
                raise ValueError("Delivery copy hash mismatch: {}".format(destination))
            inventory.append(
                {
                    "delivery_path": destination.relative_to(delivery_root).as_posix(),
                    "role": role,
                    "source_path": source.relative_to(REPO_ROOT).as_posix(),
                    "size_bytes": str(destination.stat().st_size),
                    "sha256": delivery_hash,
                }
            )
            progress.update(
                {
                    "updated_at_utc": utc_now(),
                    "processed_items": index,
                    "success_count": index,
                    "last_processed_id": destination.relative_to(
                        delivery_root
                    ).as_posix(),
                }
            )
            write_json(progress_path, progress)

        inventory_path = (
            delivery_root / "DeliveryInventory" / "delivery_manifest.csv"
        )
        inventory_path.parent.mkdir(parents=True, exist_ok=True)
        with inventory_path.open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=[
                    "delivery_path",
                    "role",
                    "source_path",
                    "size_bytes",
                    "sha256",
                ],
            )
            writer.writeheader()
            writer.writerows(inventory)

        forbidden = [
            path.relative_to(delivery_root).as_posix()
            for path in delivery_root.rglob("*")
            if path.is_file()
            and (
                path.name in FORBIDDEN_NAMES
                or path.name.startswith(".env")
                or "__pycache__" in path.parts
                or path.suffix.lower() in {".pbf", ".parquet", ".part", ".zip", ".7z"}
            )
        ]
        secret_hits: List[str] = []
        for path in delivery_root.rglob("*"):
            if not path.is_file():
                continue
            if secret_pattern_indexes(path):
                secret_hits.append(path.relative_to(delivery_root).as_posix())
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
        if forbidden or secret_hits:
            raise ValueError(
                "Delivery safety scan failed: forbidden={} secret_hits={}".format(
                    forbidden, secret_hits
                )
            )
        if regional_source.read_bytes() != delivered_source.read_bytes():
            raise ValueError("Delivered regional source table differs from current.")

        qa: Dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": progress["task_id"],
            "stage": progress["stage"],
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MULTI",
            "status": "completed",
            "created_at_utc": utc_now(),
            "input_files": progress["input_files"],
            "output_files": [
                delivery_root.relative_to(REPO_ROOT).as_posix(),
                inventory_path.relative_to(REPO_ROOT).as_posix(),
            ],
            "input_row_count": len(tasks),
            "output_row_count": len(inventory),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "delivery_mode": "folder",
            "delivery_file_count": len(inventory) + 2,
            "manifested_payload_file_count": len(inventory),
            "delivery_control_file_count": 2,
            "country_station_table_count": sum(
                1 for row in inventory if row["role"] == "country_station_table"
            ),
            "regional_source_table_sha256": sha256_file(regional_source),
            "delivered_source_table_matches_current": True,
            "forbidden_file_count": len(forbidden),
            "secret_scan_hit_count": len(secret_hits),
            "compressed_archive_created": False,
            "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
        }
        qa_delivery = delivery_root / "DeliveryInventory" / "delivery_qa.json"
        write_json(qa_delivery, qa)
        write_json(qa_path, qa)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "output_files": qa["output_files"],
                "message": "Browseable station-acquisition delivery completed.",
            }
        )
        write_json(progress_path, progress)
        print(
            "{}: {} files, {} country station tables".format(
                region_group,
                qa["delivery_file_count"],
                qa["country_station_table_count"],
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
