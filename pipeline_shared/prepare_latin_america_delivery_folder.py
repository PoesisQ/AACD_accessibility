"""Assemble the current Latin America handoff as a browseable folder."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import shutil
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Latin_America"
RESULTS_ROOT = REGION_ROOT / "Results"
DELIVERY_ROOT = REGION_ROOT / "Delivery"
DEFAULT_DELIVERY_DIR = DELIVERY_ROOT / "latin_america_results_with_ev_20260725"
DEFAULT_PROGRESS = DELIVERY_ROOT / "latin_america_results_with_ev_20260725_folder.progress.json"
DEFAULT_QA = DELIVERY_ROOT / "latin_america_results_with_ev_20260725_folder.qa.json"
SOURCE_TABLE = REGION_ROOT / "Sources" / "位置信息及来源1.md"
SOURCE_MAP = REGION_ROOT / "Sources" / "source_inventory_provider_map.json"
SOURCE_READINESS = (
    REGION_ROOT / "StationAcquisition" / "source_readiness_matrix_20260726.csv"
)
GLOBAL_MASTER = REPO_ROOT / "全球分区国家清单_整合版.md"
SOURCE_QA = RESULTS_ROOT / "source_inventory_validation.qa.json"
DELIVERY_VALIDATION = RESULTS_ROOT / "current_delivery_validation.qa.json"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-26_repository-source-inventory-guidance-retrospective.md"

SECRET_PATTERNS = (
    re.compile(rb"AIza[0-9A-Za-z_-]{20,}"),
    re.compile(rb"(?i)(?:api[_-]?key|apikey|access[_-]?token|token|key)=[0-9A-Za-z_-]{16,}"),
)
TEXT_SUFFIXES = {".csv", ".json", ".md", ".txt", ".log", ".py", ".toml", ".yaml", ".yml"}


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def stamp_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(path)


def write_inventory(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["delivery_path", "repo_source_path", "size_bytes", "sha256"],
        )
        writer.writeheader()
        writer.writerows(rows)


def require_safe_child(path: Path, parent: Path) -> None:
    resolved = path.resolve()
    parent_resolved = parent.resolve()
    if resolved == parent_resolved or parent_resolved not in resolved.parents:
        raise RuntimeError(f"Unsafe delivery path outside intended parent: {path}")


def copy_payload(
    staging: Path,
    delivery_path: str,
    source: Path,
    inventory: list[dict[str, Any]],
) -> None:
    target = staging / Path(delivery_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, target)
    inventory.append(
        {
            "delivery_path": delivery_path,
            "repo_source_path": rel(source),
            "size_bytes": source.stat().st_size,
            "sha256": sha256(source),
        }
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Prepare a validated browseable Latin America delivery folder.")
    parser.add_argument("--delivery-dir", type=Path, default=DEFAULT_DELIVERY_DIR)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started = time.time()
    require_safe_child(args.delivery_dir, DELIVERY_ROOT)
    source_qa = json.loads(SOURCE_QA.read_text(encoding="utf-8-sig"))
    delivery_validation = json.loads(DELIVERY_VALIDATION.read_text(encoding="utf-8-sig"))
    if source_qa.get("status") != "completed" or int(source_qa.get("error_count", 0)) != 0:
        raise RuntimeError("Source inventory QA must be completed with zero errors")
    if not source_qa.get("global_master_matches_region"):
        raise RuntimeError("Regional source inventory does not match the global master")
    if delivery_validation.get("status") != "completed" or int(delivery_validation.get("error_count", 0)) != 0:
        raise RuntimeError("Current delivery validation must be completed with zero errors")
    if sha256(SOURCE_TABLE) != source_qa.get("regional_table_sha256"):
        raise RuntimeError("Regional source table changed after source-inventory validation")
    for required in (SOURCE_TABLE, SOURCE_MAP, SOURCE_READINESS, GLOBAL_MASTER):
        if not required.exists() or required.stat().st_size == 0:
            raise FileNotFoundError(required)
    if args.delivery_dir.exists() and not args.overwrite:
        raise FileExistsError(
            f"Delivery folder exists; use --overwrite for recoverable replacement: {args.delivery_dir}"
        )

    staging = DELIVERY_ROOT / f".{args.delivery_dir.name}.staging-{uuid.uuid4().hex}"
    require_safe_child(staging, DELIVERY_ROOT)
    staging.mkdir(parents=True, exist_ok=False)
    result_files = sorted(
        path
        for path in RESULTS_ROOT.rglob("*")
        if path.is_file() and path.suffix.lower() not in {".zip", ".7z", ".tar", ".gz"}
    )
    payload_sources = [
        *(("Results/" + path.relative_to(RESULTS_ROOT).as_posix(), path) for path in result_files),
        (f"Sources/{SOURCE_TABLE.name}", SOURCE_TABLE),
        (f"Sources/{SOURCE_MAP.name}", SOURCE_MAP),
        (f"Sources/{SOURCE_READINESS.name}", SOURCE_READINESS),
        (f"Sources/{GLOBAL_MASTER.name}", GLOBAL_MASTER),
    ]
    base: dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": f"latin_america_delivery_folder_{utc_now().replace(':', '-')}",
        "stage": "delivery_folder_preparation",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            rel(RESULTS_ROOT),
            rel(SOURCE_TABLE),
            rel(SOURCE_MAP),
            rel(SOURCE_READINESS),
            rel(GLOBAL_MASTER),
            rel(SOURCE_QA),
            rel(DELIVERY_VALIDATION),
        ],
        "output_files": [rel(args.delivery_dir), rel(args.qa_json)],
        "total_items": len(payload_sources),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Copying delivery payload into a staging folder.",
        "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
    }
    write_json(args.progress_json, base)
    inventory_rows: list[dict[str, Any]] = []
    backup_path: Path | None = None
    try:
        for index, (delivery_path, source) in enumerate(payload_sources, start=1):
            copy_payload(staging, delivery_path, source, inventory_rows)
            if index % 100 == 0:
                write_json(
                    args.progress_json,
                    {
                        **base,
                        "updated_at_utc": utc_now(),
                        "processed_items": index,
                        "success_count": index,
                        "last_processed_id": delivery_path,
                        "elapsed_sec": round(time.time() - started, 2),
                        "message": f"Copied {index}/{len(payload_sources)} delivery files.",
                    },
                )

        inventory_name = f"{args.delivery_dir.name}_inventory.csv"
        inventory_path = staging / "DeliveryInventory" / inventory_name
        write_inventory(inventory_path, inventory_rows)
        hash_mismatches: list[str] = []
        forbidden_files: list[str] = []
        secret_hits: list[str] = []
        for row in inventory_rows:
            delivered = staging / Path(str(row["delivery_path"]))
            if delivered.stat().st_size != int(row["size_bytes"]) or sha256(delivered) != row["sha256"]:
                hash_mismatches.append(str(row["delivery_path"]))
            lower_name = delivered.name.lower()
            if lower_name in {"api.md", "la_api.md", ".env"} or "private" in {
                part.lower() for part in delivered.parts
            }:
                forbidden_files.append(str(row["delivery_path"]))
            if delivered.suffix.lower() in TEXT_SUFFIXES:
                payload = delivered.read_bytes()
                if any(pattern.search(payload) for pattern in SECRET_PATTERNS):
                    secret_hits.append(str(row["delivery_path"]))
        delivered_source = staging / "Sources" / SOURCE_TABLE.name
        source_match = delivered_source.read_bytes() == SOURCE_TABLE.read_bytes()
        if hash_mismatches or forbidden_files or secret_hits or not source_match:
            raise RuntimeError(
                "Delivery staging validation failed: "
                f"hash_mismatches={hash_mismatches}, forbidden={forbidden_files}, "
                f"secret_hits={secret_hits}, source_match={source_match}"
            )

        inventory_sha256 = sha256(inventory_path)
        qa_inside_name = f"{args.delivery_dir.name}_folder.qa.json"
        qa_inside_path = staging / "DeliveryInventory" / qa_inside_name
        qa: dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": base["task_id"],
            "stage": "delivery_folder_preparation",
            "country_code": "MULTI",
            "region_group": "Latin_America",
            "station_type": "MULTI",
            "status": "completed",
            "created_at_utc": utc_now(),
            "delivery_mode": "folder",
            "delivery_dir": rel(args.delivery_dir),
            "input_files": base["input_files"],
            "output_files": [
                rel(args.delivery_dir),
                rel(args.delivery_dir / "DeliveryInventory" / inventory_name),
                rel(args.delivery_dir / "DeliveryInventory" / qa_inside_name),
                rel(args.qa_json),
            ],
            "input_row_count": len(payload_sources),
            "output_row_count": len(payload_sources) + 2,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": int(delivery_validation.get("warning_count", 0)),
            "error_count": 0,
            "delivery_payload_file_count": len(payload_sources),
            "delivery_total_file_count": len(payload_sources) + 2,
            "inventory_sha256": inventory_sha256,
            "per_file_hash_mismatch_count": 0,
            "forbidden_file_count": 0,
            "secret_scan_hit_count": 0,
            "source_table_delivery_path": f"Sources/{SOURCE_TABLE.name}",
            "source_table_sha256": sha256(SOURCE_TABLE),
            "source_table_matches_current": True,
            "source_table_country_count": source_qa.get("regional_country_count"),
            "source_table_validated_link_count": source_qa.get("validated_source_link_count"),
            "source_table_positive_cell_count": source_qa.get("validated_positive_cell_count"),
            "source_table_ocm_link_count": source_qa.get("open_charge_map_link_count"),
            "global_master_matches_region": source_qa.get("global_master_matches_region"),
            "source_inventory_audit": source_qa.get("audit_csv"),
            "source_readiness_matrix": rel(SOURCE_READINESS),
            "compressed_archive_created": False,
            "replaced_delivery_backup": "",
            "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
            "notes": [
                "The browseable folder is the current user handoff; no compressed archive was created.",
                "Every payload file was re-read and matched against the SHA-256 inventory.",
            ],
        }
        write_json(qa_inside_path, qa)

        if args.delivery_dir.exists():
            legacy_root = DELIVERY_ROOT / "Legacy" / "FolderBackups"
            legacy_root.mkdir(parents=True, exist_ok=True)
            backup_path = legacy_root / f"{args.delivery_dir.name}_backup_{stamp_now()}"
            require_safe_child(backup_path, DELIVERY_ROOT)
            if backup_path.exists():
                raise FileExistsError(backup_path)
            shutil.move(str(args.delivery_dir), str(backup_path))
            qa["replaced_delivery_backup"] = rel(backup_path)
            write_json(qa_inside_path, qa)
        staging.replace(args.delivery_dir)
        qa_inside_final = args.delivery_dir / "DeliveryInventory" / qa_inside_name
        write_json(qa_inside_final, qa)
        write_json(args.qa_json, qa)
        final_file_count = sum(path.is_file() for path in args.delivery_dir.rglob("*"))
        if final_file_count != int(qa["delivery_total_file_count"]):
            raise RuntimeError(
                f"Final delivery file count {final_file_count} differs from QA "
                f"{qa['delivery_total_file_count']}"
            )
        write_json(
            args.progress_json,
            {
                **base,
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": len(payload_sources),
                "success_count": len(payload_sources),
                "last_processed_id": inventory_rows[-1]["delivery_path"],
                "elapsed_sec": round(time.time() - started, 2),
                "checkpoint_files": [
                    rel(args.delivery_dir / "DeliveryInventory" / inventory_name),
                    rel(qa_inside_final),
                ],
                "message": f"Prepared and hash-validated {final_file_count} browseable delivery files.",
            },
        )
        print(
            f"Prepared browseable delivery folder with {final_file_count} files: "
            f"{args.delivery_dir}"
        )
        return 0
    except Exception as exc:
        if staging.exists():
            failed_staging = DELIVERY_ROOT / "Legacy" / "FailedStaging" / (
                f"{staging.name}_{stamp_now()}"
            )
            failed_staging.parent.mkdir(parents=True, exist_ok=True)
            require_safe_child(failed_staging, DELIVERY_ROOT)
            shutil.move(str(staging), str(failed_staging))
        write_json(
            args.progress_json,
            {
                **base,
                "status": "failed",
                "updated_at_utc": utc_now(),
                "failure_count": 1,
                "elapsed_sec": round(time.time() - started, 2),
                "errors_tail": [str(exc)],
                "message": f"Delivery folder preparation failed: {exc}",
            },
        )
        raise


if __name__ == "__main__":
    sys.exit(main())
