from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, MutableMapping, Optional, Sequence, Tuple

from pipeline_shared.station_acquisition.io_utils import atomic_write_json


DEFAULT_REGIONS = (
    "USA_Canada",
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
    "USSR_Mongolia",
    "Non_EU_European_countries",
    "Latin_America",
    "Sub-Saharan",
    "EU",
)
DELIVERY_NAME = "route_results_final_20260802"
MANIFEST_FIELDS = (
    "source_path",
    "delivery_path",
    "size_bytes",
    "sha256",
    "copy_status",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )


def hash_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def copy_and_hash(source: Path, destination: Path) -> str:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".copying")
    digest = hashlib.sha256()
    with source.open("rb") as reader, temporary.open("wb") as writer:
        for chunk in iter(lambda: reader.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
            writer.write(chunk)
        writer.flush()
        os.fsync(writer.fileno())
    shutil.copystat(source, temporary)
    temporary.replace(destination)
    return digest.hexdigest()


def write_manifest(path: Path, rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(MANIFEST_FIELDS))
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def collect_files(
    repo_root: Path, regions: Sequence[str]
) -> List[Tuple[Path, Path]]:
    files: List[Tuple[Path, Path]] = []
    for region in regions:
        source_root = repo_root / region / "Delivery" / DELIVERY_NAME
        if not source_root.is_dir():
            raise FileNotFoundError(source_root)
        for source in sorted(path for path in source_root.rglob("*") if path.is_file()):
            relative = source.relative_to(source_root)
            files.append(
                (
                    source,
                    Path("Regions") / region / DELIVERY_NAME / relative,
                )
            )
    global_files = (
        repo_root / "README.md",
        repo_root / "全球各国各类站点来源占比总表.md",
        repo_root / "全球各国各类站点来源占比总表.csv",
        repo_root / "全球分区国家清单_整合版.md",
        repo_root / "Korea_Japan" / "Sources" / "位置信息及来源.md",
        repo_root / "DeliveryInventory" / "global_source_attribution_scope.csv",
    )
    for source in global_files:
        if not source.is_file():
            raise FileNotFoundError(source)
        if source.name == "README.md":
            relative = Path("README.md")
        elif source.parent.name == "Sources":
            relative = Path("GlobalFiles") / "Korea_Japan" / source.name
        elif source.parent.name == "DeliveryInventory":
            relative = Path("DeliveryInventory") / source.name
        else:
            relative = Path("GlobalFiles") / source.name
        files.append((source, relative))
    return files


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    destination_root = repo_root / args.output_dir
    inventory_dir = destination_root / "DeliveryInventory"
    progress_path = inventory_dir / "global_review_delivery.progress.json"
    qa_path = inventory_dir / "global_review_delivery.qa.json"
    manifest_path = inventory_dir / "global_review_delivery_manifest.csv"
    files = collect_files(repo_root, tuple(dict.fromkeys(args.regions)))
    total_bytes = sum(source.stat().st_size for source, _ in files)
    started = time.monotonic()
    progress: MutableMapping[str, Any] = {
        "schema_version": "1.0",
        "task_id": "global_accessibility_review_delivery_20260802",
        "stage": "delivery_packaging",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [source.relative_to(repo_root).as_posix() for source, _ in files],
        "output_files": [],
        "total_items": len(files),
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
        "checkpoint_files": [manifest_path.relative_to(repo_root).as_posix()],
        "errors_tail": [],
        "message": "Copying browseable regional deliveries.",
        "exec_plan_path": args.exec_plan_path,
        "total_bytes": total_bytes,
        "processed_bytes": 0,
    }
    atomic_write_json(progress_path, progress)
    rows: List[Dict[str, Any]] = []
    copied = 0
    resumed = 0
    processed_bytes = 0
    last_update = time.monotonic()
    for index, (source, relative) in enumerate(files, start=1):
        destination = destination_root / relative
        source_size = source.stat().st_size
        status = "copied"
        if destination.is_file() and destination.stat().st_size == source_size:
            source_hash = hash_file(source)
            if hash_file(destination) == source_hash:
                status = "resumed_verified"
                resumed += 1
            elif args.overwrite:
                source_hash = copy_and_hash(source, destination)
                copied += 1
            else:
                raise FileExistsError(
                    "Destination differs; rerun with --overwrite: {}".format(destination)
                )
        elif destination.exists() and not args.overwrite:
            raise FileExistsError(
                "Destination exists with a different size; rerun with --overwrite: {}".format(
                    destination
                )
            )
        else:
            source_hash = copy_and_hash(source, destination)
            copied += 1
        processed_bytes += source_size
        rows.append(
            {
                "source_path": source.relative_to(repo_root).as_posix(),
                "delivery_path": relative.as_posix(),
                "size_bytes": source_size,
                "sha256": source_hash,
                "copy_status": status,
            }
        )
        now = time.monotonic()
        if index % 100 == 0 or now - last_update >= 30 or index == len(files):
            write_manifest(manifest_path, rows)
            elapsed = max(now - started, 0.001)
            byte_rate = processed_bytes / elapsed
            progress.update(
                {
                    "updated_at_utc": utc_now(),
                    "processed_items": index,
                    "success_count": index,
                    "skipped_count": resumed,
                    "last_processed_id": relative.as_posix(),
                    "elapsed_sec": round(elapsed, 3),
                    "rate_per_min": round(index / elapsed * 60, 3),
                    "estimated_remaining_sec": round(
                        (total_bytes - processed_bytes) / byte_rate, 3
                    )
                    if byte_rate
                    else None,
                    "processed_bytes": processed_bytes,
                }
            )
            atomic_write_json(progress_path, progress)
            last_update = now

    manifest_rows = list(csv.DictReader(manifest_path.open("r", encoding="utf-8-sig", newline="")))
    missing = [row["delivery_path"] for row in manifest_rows if not (destination_root / row["delivery_path"]).is_file()]
    size_errors = [
        row["delivery_path"]
        for row in manifest_rows
        if (destination_root / row["delivery_path"]).is_file()
        and (destination_root / row["delivery_path"]).stat().st_size != int(row["size_bytes"])
    ]
    suspicious_names = [
        row["delivery_path"]
        for row in manifest_rows
        if Path(row["delivery_path"]).name.lower() in {"api.md", ".env"}
        or Path(row["delivery_path"]).name.lower().startswith(".env.")
    ]
    errors = missing + size_errors + suspicious_names
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": [
            manifest_path.relative_to(repo_root).as_posix(),
            progress_path.relative_to(repo_root).as_posix(),
        ],
        "input_row_count": len(files),
        "output_row_count": len(manifest_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": len(errors),
        "delivery_file_count": len(manifest_rows),
        "delivery_total_bytes": sum(int(row["size_bytes"]) for row in manifest_rows),
        "copied_file_count": copied,
        "resumed_verified_file_count": resumed,
        "missing_delivery_files": missing,
        "size_mismatches": size_errors,
        "suspicious_secret_filenames": suspicious_names,
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "This is a browseable folder; no compressed archive was created.",
            "SHA-256 values were computed while copying or verified against resumed destination files.",
        ],
    }
    atomic_write_json(qa_path, qa)
    elapsed = max(time.monotonic() - started, 0.001)
    progress.update(
        {
            "status": "failed" if errors else "completed",
            "updated_at_utc": utc_now(),
            "processed_items": len(files),
            "success_count": len(files) if not errors else len(files) - len(errors),
            "failure_count": len(errors),
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": round(len(files) / elapsed * 60, 3),
            "estimated_remaining_sec": 0,
            "output_files": qa["output_files"] + [qa_path.relative_to(repo_root).as_posix()],
            "errors_tail": errors[-10:],
            "message": "Global review delivery completed." if not errors else "Global review delivery failed validation.",
            "processed_bytes": processed_bytes,
        }
    )
    atomic_write_json(progress_path, progress)
    return 1 if errors else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--regions", nargs="+", default=list(DEFAULT_REGIONS))
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("Global_Delivery/global_accessibility_review_20260802"),
    )
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
