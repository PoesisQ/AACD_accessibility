from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_ROOT = REPO_ROOT / "Latin_America" / "Results"
DELIVERY_ROOT = REPO_ROOT / "Latin_America" / "Delivery"
DEFAULT_ARCHIVE = DELIVERY_ROOT / "latin_america_results_with_ev_20260725.zip"
DEFAULT_INVENTORY = DELIVERY_ROOT / "latin_america_results_with_ev_20260725_inventory.csv"
DEFAULT_PROGRESS = DELIVERY_ROOT / "latin_america_results_with_ev_20260725.progress.json"
DEFAULT_QA = DELIVERY_ROOT / "latin_america_results_with_ev_20260725.qa.json"
DEFAULT_SOURCE_MD = REPO_ROOT / "Latin_America" / "Sources" / "位置信息及来源1.md"
DEFAULT_SOURCE_QA = RESULTS_ROOT / "source_inventory_validation.qa.json"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-26_repository-source-inventory-guidance-retrospective.md"


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def sha256(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    for attempt in range(5):
        try:
            temp.replace(path)
            return
        except PermissionError:
            if attempt == 4:
                raise
            time.sleep(0.5)


def write_inventory(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["archive_path", "repo_path", "size_bytes", "sha256"])
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(path)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Create an explicitly requested legacy ZIP of the validated Latin America delivery."
    )
    parser.add_argument(
        "--create-zip",
        action="store_true",
        help="Required acknowledgement that compressed output was explicitly requested.",
    )
    parser.add_argument("--archive", type=Path, default=DEFAULT_ARCHIVE)
    parser.add_argument("--inventory", type=Path, default=DEFAULT_INVENTORY)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--source-md", type=Path, default=DEFAULT_SOURCE_MD)
    parser.add_argument("--source-inventory-qa", type=Path, default=DEFAULT_SOURCE_QA)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    if not args.create_zip:
        raise RuntimeError(
            "ZIP creation is not the default handoff. Use "
            "prepare_latin_america_delivery_folder.py, or pass --create-zip only "
            "when the user explicitly requests compression."
        )
    validation_path = RESULTS_ROOT / "current_delivery_validation.qa.json"
    validation = json.loads(validation_path.read_text(encoding="utf-8-sig"))
    if validation.get("status") != "completed" or validation.get("error_count") != 0:
        raise RuntimeError("Current delivery validation must be completed before packaging")
    if int(validation.get("ev_task_count", 0)) != 18 or int(validation.get("ev_row_count", 0)) <= 0:
        raise RuntimeError("Refusing to package until the refreshed 18-task EV scope is present")
    if not args.source_md.exists() or args.source_md.stat().st_size == 0:
        raise FileNotFoundError(f"Missing station-source inventory Markdown: {args.source_md}")
    source_qa = json.loads(args.source_inventory_qa.read_text(encoding="utf-8-sig"))
    if source_qa.get("status") != "completed" or int(source_qa.get("error_count", 0)) != 0:
        raise RuntimeError("Source inventory validation must be completed before packaging")
    if not source_qa.get("global_master_matches_region"):
        raise RuntimeError("Regional source table does not match the global source master")
    source_md_sha256 = sha256(args.source_md)
    if source_md_sha256 != source_qa.get("regional_table_sha256"):
        raise RuntimeError("Regional source table changed after source inventory validation")
    if args.archive.exists() and not args.overwrite:
        raise FileExistsError(f"Refusing to overwrite existing archive without --overwrite: {args.archive}")
    result_files = sorted(
        path for path in RESULTS_ROOT.rglob("*")
        if path.is_file() and path.suffix.lower() not in {".zip", ".7z"}
    )
    if not result_files:
        raise RuntimeError("Results delivery is empty")
    package_files = [
        *(("Results/" + path.relative_to(RESULTS_ROOT).as_posix(), path) for path in result_files),
        (f"Sources/{args.source_md.name}", args.source_md),
    ]
    task_id = f"latin_america_current_delivery_package_{utc_now().replace(':', '-')}"
    started = time.time()
    base = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "delivery_packaging",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "MULTI",
        "started_at_utc": utc_now(),
        "input_files": [
            rel(validation_path),
            rel(RESULTS_ROOT),
            rel(args.source_md),
            rel(args.source_inventory_qa),
        ],
        "output_files": [rel(args.archive), rel(args.inventory), rel(args.qa_json)],
        "total_items": len(package_files),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "checkpoint_files": [],
        "errors_tail": [],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    write_json(args.progress_json, {**base, "status": "running", "message": "Hashing delivery files."})
    inventory: list[dict[str, Any]] = []
    for index, (archive_path, path) in enumerate(package_files, start=1):
        inventory.append(
            {
                "archive_path": archive_path,
                "repo_path": rel(path),
                "size_bytes": path.stat().st_size,
                "sha256": sha256(path),
            }
        )
        if index % 100 == 0:
            write_json(
                args.progress_json,
                {
                    **base,
                    "status": "running",
                    "processed_items": index,
                    "success_count": index,
                    "last_processed_id": archive_path,
                    "elapsed_sec": round(time.time() - started, 2),
                    "message": f"Hashed {index}/{len(package_files)} delivery files.",
                },
            )
    write_inventory(args.inventory, inventory)
    args.archive.parent.mkdir(parents=True, exist_ok=True)
    temp_archive = args.archive.with_suffix(args.archive.suffix + ".tmp")
    with zipfile.ZipFile(temp_archive, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for row, (_, path) in zip(inventory, package_files):
            archive.write(path, row["archive_path"])
        archive.write(args.inventory, f"DeliveryInventory/{args.inventory.name}")
    temp_archive.replace(args.archive)
    with zipfile.ZipFile(args.archive, "r") as archive:
        bad_member = archive.testzip()
        names = archive.namelist()
        packaged_source_bytes = archive.read(f"Sources/{args.source_md.name}")
    if bad_member:
        raise RuntimeError(f"ZIP CRC validation failed at {bad_member}")
    if len(names) != len(package_files) + 1:
        raise RuntimeError("ZIP member count differs from explicit inventory")
    if packaged_source_bytes != args.source_md.read_bytes():
        raise RuntimeError("Packaged source inventory differs from the current regional source table")
    forbidden_names = [
        name
        for name in names
        if Path(name).name.lower() in {"api.md", "la_api.md", ".env"}
        or "/private/" in f"/{name.lower()}/"
    ]
    secret_patterns = (
        re.compile(rb"AIza[0-9A-Za-z_-]{20,}"),
        re.compile(rb"(?i)(?:api[_-]?key|apikey|key)=[0-9A-Za-z_-]{16,}"),
    )
    secret_hits: list[str] = []
    text_suffixes = {".csv", ".json", ".md", ".txt", ".log", ".py", ".toml"}
    with zipfile.ZipFile(args.archive, "r") as archive:
        for name in names:
            if Path(name).suffix.lower() not in text_suffixes:
                continue
            payload = archive.read(name)
            if any(pattern.search(payload) for pattern in secret_patterns):
                secret_hits.append(name)
    if forbidden_names or secret_hits:
        raise RuntimeError(
            f"Secret-safety scan failed: forbidden_names={forbidden_names}, secret_hits={secret_hits}"
        )
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "delivery_packaging",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": utc_now(),
        "input_files": [
            rel(validation_path),
            rel(RESULTS_ROOT),
            rel(args.source_md),
            rel(args.source_inventory_qa),
        ],
        "output_files": [rel(args.archive), rel(args.inventory)],
        "input_row_count": len(package_files),
        "output_row_count": len(names),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": int(validation.get("warning_count", 0)),
        "error_count": 0,
        "archive_size_bytes": args.archive.stat().st_size,
        "archive_sha256": sha256(args.archive),
        "archive_member_count": len(names),
        "inventory_file_count": len(package_files),
        "zip_crc_error_count": 0,
        "validated_task_count": validation.get("task_count"),
        "ev_row_count": validation.get("ev_row_count"),
        "ev_task_count": validation.get("ev_task_count"),
        "source_md_archive_path": f"Sources/{args.source_md.name}",
        "source_md_sha256": source_md_sha256,
        "source_md_country_count": source_qa.get("regional_country_count"),
        "source_md_validated_link_count": source_qa.get("validated_source_link_count"),
        "source_md_positive_cell_count": source_qa.get("validated_positive_cell_count"),
        "source_md_ocm_link_count": source_qa.get("open_charge_map_link_count"),
        "source_inventory_qa": rel(args.source_inventory_qa),
        "source_inventory_audit": source_qa.get("audit_csv"),
        "global_master_matches_region": source_qa.get("global_master_matches_region"),
        "package_source_table_matches_current": True,
        "secret_scan_hit_count": 0,
        "forbidden_member_count": 0,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "The archive contains the complete validated Latin_America/Results tree, the station-source inventory Markdown, and a SHA-256 inventory.",
            "Source link counts are derived from positive accepted-row provenance rather than hard-coded country coverage.",
            "The current refreshed OCM EV results are included; six historical pre-OCM EV tasks are excluded.",
        ],
    }
    write_json(args.qa_json, qa)
    write_json(
        args.progress_json,
        {
            **base,
            "status": "completed",
            "processed_items": len(package_files),
            "success_count": len(package_files),
            "last_processed_id": inventory[-1]["archive_path"],
            "checkpoint_files": [rel(args.inventory), rel(args.qa_json)],
            "elapsed_sec": round(time.time() - started, 2),
            "message": f"Packaged and CRC-validated {len(names)} ZIP members.",
        },
    )


if __name__ == "__main__":
    main()
