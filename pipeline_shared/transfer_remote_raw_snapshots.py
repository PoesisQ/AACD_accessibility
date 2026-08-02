"""Transfer remote raw artifacts without overwriting older local snapshots.

The input inventory is produced on the remote host and copied locally with the
small run artifacts.  Conflicting local raw paths are preserved; the incoming
file is stored under a transfer-specific snapshot directory, and only the
generated metadata/standardized tables listed in the inventory are remapped.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)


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
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT).as_posix()


def safe_remote_path(path: str) -> str:
    candidate = Path(path)
    if candidate.is_absolute() or ".." in candidate.parts:
        raise ValueError("Unsafe remote inventory path: {}".format(path))
    return candidate.as_posix()


def choose_destinations(
    raw_files: Sequence[Mapping[str, Any]], transfer_id: str
) -> Tuple[List[Dict[str, Any]], Dict[str, str]]:
    rows: List[Dict[str, Any]] = []
    replacements: Dict[str, str] = {}
    for item in raw_files:
        source_rel = safe_remote_path(str(item["path"]))
        expected_size = int(item["size"])
        expected_hash = str(item["sha256"]).lower()
        canonical = (REPO_ROOT / source_rel).resolve()
        canonical_part = canonical.with_suffix(canonical.suffix + ".part")
        if canonical.is_file():
            if (
                canonical.stat().st_size == expected_size
                and sha256_file(canonical) == expected_hash
            ):
                destination = canonical
                action = "reuse_hash_match"
            else:
                destination = (
                    canonical.parent
                    / "snapshots"
                    / transfer_id
                    / canonical.name
                ).resolve()
                action = "transfer_versioned_preserve_existing"
                replacements[source_rel] = repo_rel(destination)
        elif canonical_part.exists():
            destination = (
                canonical.parent
                / "snapshots"
                / transfer_id
                / canonical.name
            ).resolve()
            action = "transfer_versioned_preserve_checkpoint"
            replacements[source_rel] = repo_rel(destination)
        else:
            destination = canonical
            action = "transfer_canonical_missing"
        rows.append(
            {
                "source_path": source_rel,
                "destination_path": repo_rel(destination),
                "expected_size": expected_size,
                "expected_sha256": expected_hash,
                "action": action,
            }
        )
    return rows, replacements


def replace_strings(value: Any, replacements: Mapping[str, str]) -> Any:
    if isinstance(value, str):
        result = value
        for old, new in replacements.items():
            result = result.replace(old, new)
        return result
    if isinstance(value, list):
        return [replace_strings(item, replacements) for item in value]
    if isinstance(value, dict):
        return {
            replace_strings(key, replacements): replace_strings(item, replacements)
            for key, item in value.items()
        }
    return value


def remap_json(path: Path, replacements: Mapping[str, str]) -> None:
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    remapped = replace_strings(payload, replacements)
    atomic_write_json(path, remapped)


def remap_csv(path: Path, replacements: Mapping[str, str]) -> None:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError("CSV has no header: {}".format(path))
        fieldnames = list(reader.fieldnames)
        rows = [
            {
                key: replace_strings(value, replacements)
                for key, value in row.items()
            }
            for row in reader
        ]
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)


def apply_metadata_remap(
    small_files: Sequence[Mapping[str, Any]],
    replacements: Mapping[str, str],
) -> List[Dict[str, Any]]:
    audit: List[Dict[str, Any]] = []
    if not replacements:
        return audit
    for item in small_files:
        path = (REPO_ROOT / safe_remote_path(str(item["path"]))).resolve()
        if not path.is_file() or path.suffix.lower() not in {".json", ".csv"}:
            continue
        before_hash = sha256_file(path)
        before_text = path.read_text(encoding="utf-8-sig")
        if not any(old in before_text for old in replacements):
            continue
        if path.suffix.lower() == ".json":
            remap_json(path, replacements)
        else:
            remap_csv(path, replacements)
        after_hash = sha256_file(path)
        audit.append(
            {
                "path": repo_rel(path),
                "before_sha256": before_hash,
                "after_sha256": after_hash,
                "changed": before_hash != after_hash,
            }
        )
    return audit


def write_audit_csv(path: Path, rows: Sequence[Mapping[str, Any]]) -> None:
    fieldnames = [
        "path",
        "before_sha256",
        "after_sha256",
        "changed",
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--transfer-id", required=True)
    parser.add_argument("--remote-host", required=True)
    parser.add_argument("--remote-repo-root", default="/root/AAACDEIM")
    parser.add_argument("--identity-file", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--apply-metadata-remap", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    inventory_path = (REPO_ROOT / args.inventory).resolve()
    run_dir = (REPO_ROOT / args.run_dir).resolve()
    progress_path = run_dir / "transfer.progress.json"
    qa_path = run_dir / "transfer.qa.json"
    mapping_path = run_dir / "transfer_path_mapping.json"
    remap_audit_path = run_dir / "metadata_remap_audit.csv"
    identity_file = args.identity_file.resolve()
    if not inventory_path.is_file():
        raise FileNotFoundError(inventory_path)
    if not identity_file.is_file():
        raise FileNotFoundError(identity_file)
    if run_dir.exists() and any(run_dir.iterdir()):
        raise FileExistsError("Transfer run directory is not empty: {}".format(run_dir))
    run_dir.mkdir(parents=True, exist_ok=True)
    inventory = json.loads(inventory_path.read_text(encoding="utf-8"))
    raw_files = inventory.get("raw_files") or []
    small_files = inventory.get("small_files") or []
    mappings, replacements = choose_destinations(raw_files, args.transfer_id)
    mapping_payload = {
        "schema_version": "1.0",
        "transfer_id": args.transfer_id,
        "created_at_utc": utc_now(),
        "inventory_path": repo_rel(inventory_path),
        "mappings": mappings,
        "path_replacements": replacements,
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(mapping_path, mapping_payload)
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.transfer_id,
        "stage": "remote_raw_snapshot_transfer",
        "country_code": "MULTI",
        "region_group": "Non_EU_European_countries",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [repo_rel(inventory_path)],
        "output_files": [repo_rel(mapping_path)],
        "total_items": len(mappings),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Remote raw snapshot transfer started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    try:
        for index, item in enumerate(mappings, start=1):
            destination = (REPO_ROOT / item["destination_path"]).resolve()
            expected_size = int(item["expected_size"])
            expected_hash = str(item["expected_sha256"])
            if destination.is_file():
                if (
                    destination.stat().st_size != expected_size
                    or sha256_file(destination) != expected_hash
                ):
                    raise ValueError(
                        "Destination exists with unexpected content: {}".format(
                            destination
                        )
                    )
                progress["skipped_count"] += 1
            else:
                destination.parent.mkdir(parents=True, exist_ok=True)
                part = destination.with_suffix(destination.suffix + ".part")
                if part.exists():
                    raise FileExistsError(
                        "Transfer checkpoint already exists: {}".format(part)
                    )
                remote = "{}:{}/{}".format(
                    args.remote_host,
                    args.remote_repo_root.rstrip("/"),
                    item["source_path"],
                )
                command = [
                    "scp",
                    "-q",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=30",
                    "-i",
                    str(identity_file),
                    remote,
                    str(part),
                ]
                process = subprocess.Popen(
                    command,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                while process.poll() is None:
                    progress["updated_at_utc"] = utc_now()
                    progress["last_processed_id"] = item["source_path"]
                    progress["checkpoint_files"] = (
                        [repo_rel(part)] if part.exists() else []
                    )
                    progress["message"] = "Transferring raw file {}/{} ({} bytes).".format(
                        index,
                        len(mappings),
                        part.stat().st_size if part.exists() else 0,
                    )
                    atomic_write_json(progress_path, progress)
                    time.sleep(10)
                if process.returncode != 0:
                    raise RuntimeError(
                        "scp failed for {} with exit code {}".format(
                            item["source_path"], process.returncode
                        )
                    )
                if part.stat().st_size != expected_size:
                    raise ValueError(
                        "Transferred size mismatch for {}".format(item["source_path"])
                    )
                if sha256_file(part) != expected_hash:
                    raise ValueError(
                        "Transferred SHA-256 mismatch for {}".format(
                            item["source_path"]
                        )
                    )
                part.replace(destination)
                progress["success_count"] += 1
            progress["processed_items"] = index
            progress["last_processed_id"] = item["source_path"]
            progress["checkpoint_files"] = []
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(time.monotonic() - started, 3)
            progress["rate_per_min"] = round(
                index * 60 / max(progress["elapsed_sec"], 0.001), 3
            )
            atomic_write_json(progress_path, progress)

        if replacements and not args.apply_metadata_remap:
            raise ValueError(
                "Conflicting raw paths require --apply-metadata-remap after transfer"
            )
        remap_rows = apply_metadata_remap(small_files, replacements)
        write_audit_csv(remap_audit_path, remap_rows)
        missing_or_bad = []
        for item in mappings:
            destination = (REPO_ROOT / item["destination_path"]).resolve()
            if (
                not destination.is_file()
                or destination.stat().st_size != int(item["expected_size"])
                or sha256_file(destination) != item["expected_sha256"]
            ):
                missing_or_bad.append(item["destination_path"])
        if missing_or_bad:
            raise ValueError(
                "Final raw validation failed: {}".format(missing_or_bad[:20])
            )
        qa = {
            "schema_version": "1.0",
            "task_id": args.transfer_id,
            "stage": "remote_raw_snapshot_transfer",
            "country_code": "MULTI",
            "region_group": "Non_EU_European_countries",
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": [repo_rel(inventory_path)],
            "output_files": [
                item["destination_path"] for item in mappings
            ]
            + [repo_rel(mapping_path), repo_rel(remap_audit_path)],
            "input_row_count": len(mappings),
            "output_row_count": len(mappings),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "raw_file_count": len(mappings),
            "raw_total_bytes": sum(int(item["expected_size"]) for item in mappings),
            "reused_hash_match_count": sum(
                item["action"] == "reuse_hash_match" for item in mappings
            ),
            "canonical_missing_transfer_count": sum(
                item["action"] == "transfer_canonical_missing" for item in mappings
            ),
            "versioned_conflict_transfer_count": sum(
                item["action"]
                in {
                    "transfer_versioned_preserve_existing",
                    "transfer_versioned_preserve_checkpoint",
                }
                for item in mappings
            ),
            "metadata_remap_file_count": len(remap_rows),
            "raw_validation_error_count": len(missing_or_bad),
            "exec_plan_path": EXEC_PLAN_PATH,
        }
        qa_written = atomic_write_json(qa_path, qa)
        elapsed = time.monotonic() - started
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "output_files": qa["output_files"] + [repo_rel(qa_written)],
                "elapsed_sec": round(elapsed, 3),
                "estimated_remaining_sec": 0,
                "checkpoint_files": [],
                "message": "Remote raw snapshot transfer and metadata remap completed.",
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
                "failure_count": progress.get("failure_count", 0) + 1,
                "elapsed_sec": round(time.monotonic() - started, 3),
                "errors_tail": [{"error": str(exc)[:1000]}],
                "message": "Remote raw snapshot transfer failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
