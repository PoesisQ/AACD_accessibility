from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shutil
import sys
import time
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Copy every existing file in a station-reconcile snapshot to an exact browseable backup tree."
    )
    parser.add_argument("--snapshot-csv", type=Path, required=True)
    parser.add_argument("--backup-root", type=Path, required=True)
    parser.add_argument("--progress-json", type=Path, required=True)
    parser.add_argument("--qa-json", type=Path, required=True)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_rows(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [
            dict(row)
            for row in csv.DictReader(handle)
            if str(row.get("exists", "")).strip().lower() == "true"
        ]


def progress_payload(
    *,
    started_at_utc: str,
    started_monotonic: float,
    total: int,
    processed: int,
    copied_bytes: int,
    status: str,
    last_path: str,
    message: str,
    snapshot_csv: Path,
    backup_root: Path,
    qa_json: Path,
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    rate = processed / elapsed * 60.0 if elapsed else 0.0
    remaining = max(total - processed, 0)
    eta = int(remaining / (processed / elapsed)) if processed and elapsed else None
    return {
        "schema_version": "1.0",
        "task_id": f"copy_station_reconcile_snapshot_{started_at_utc.replace(':', '-')}",
        "stage": "station_reconcile_pre_overwrite_backup",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(snapshot_csv)],
        "output_files": [repo_rel(backup_root), repo_rel(qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": processed,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": last_path,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(rate, 3),
        "estimated_remaining_sec": eta,
        "checkpoint_files": [repo_rel(backup_root)],
        "errors_tail": [],
        "message": message,
        "copied_bytes": copied_bytes,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def main() -> None:
    args = parse_args()
    snapshot_csv = args.snapshot_csv.resolve()
    backup_root = args.backup_root.resolve()
    progress_json = args.progress_json.resolve()
    qa_json = args.qa_json.resolve()
    for path in (snapshot_csv, backup_root, progress_json, qa_json):
        path.relative_to(REPO_ROOT.resolve())
    if backup_root.exists() and any(backup_root.iterdir()):
        raise FileExistsError(f"Backup root is not empty: {backup_root}")
    rows = read_rows(snapshot_csv)
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    copied_bytes = 0
    atomic_write_json(
        progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(rows),
            processed=0,
            copied_bytes=0,
            status="running",
            last_path="",
            message=f"Copying {len(rows)} hash-frozen generated files.",
            snapshot_csv=snapshot_csv,
            backup_root=backup_root,
            qa_json=qa_json,
        ),
    )
    backup_root.mkdir(parents=True, exist_ok=True)
    last_progress = time.time()
    for index, row in enumerate(rows, start=1):
        relative = Path(str(row["path"]))
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError(f"Unsafe snapshot path: {relative}")
        source = (REPO_ROOT / relative).resolve()
        source.relative_to(REPO_ROOT.resolve())
        if sha256_file(source) != str(row["sha256"]):
            raise ValueError(f"Source changed after snapshot: {relative.as_posix()}")
        destination = (backup_root / relative).resolve()
        destination.relative_to(backup_root)
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        if sha256_file(destination) != str(row["sha256"]):
            raise RuntimeError(f"Backup hash mismatch: {relative.as_posix()}")
        copied_bytes += destination.stat().st_size
        now = time.time()
        if index % 20 == 0 or now - last_progress >= 30 or index == len(rows):
            atomic_write_json(
                progress_json,
                progress_payload(
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    total=len(rows),
                    processed=index,
                    copied_bytes=copied_bytes,
                    status="running",
                    last_path=relative.as_posix(),
                    message=f"Copied and verified {index}/{len(rows)} files.",
                    snapshot_csv=snapshot_csv,
                    backup_root=backup_root,
                    qa_json=qa_json,
                ),
            )
            last_progress = now
    qa = {
        "schema_version": "1.0",
        "task_id": f"copy_station_reconcile_snapshot_{started_at_utc.replace(':', '-')}",
        "stage": "station_reconcile_pre_overwrite_backup",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(snapshot_csv)],
        "output_files": [repo_rel(backup_root)],
        "input_row_count": len(rows),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "copied_file_count": len(rows),
        "copied_bytes": copied_bytes,
        "per_file_hash_mismatch_count": 0,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Every source hash was rechecked against the immutable snapshot before copy.",
            "Every browseable backup copy was SHA-256 verified after copy.",
        ],
    }
    atomic_write_json(qa_json, qa)
    atomic_write_json(
        progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(rows),
            processed=len(rows),
            copied_bytes=copied_bytes,
            status="completed",
            last_path=str(rows[-1]["path"]) if rows else "",
            message=f"Copied and verified all {len(rows)} files.",
            snapshot_csv=snapshot_csv,
            backup_root=backup_root,
            qa_json=qa_json,
        ),
    )


if __name__ == "__main__":
    main()
