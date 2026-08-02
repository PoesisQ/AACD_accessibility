"""Run road-origin recovery one country per process so Windows releases file indexes."""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
DEFAULT_MANIFEST = AUTOMATION_ROOT / "multi_region_simpoint_road_recovery_manifest.csv"
DEFAULT_INDEX_PARENT = AUTOMATION_ROOT / "osmium_indexes_sequential"
RECOVERY_SCRIPT = REPO_ROOT / "pipeline_shared/recover_multi_region_road_simpoints.py"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
FIELDS = [
    "region_group",
    "country_code",
    "status",
    "return_code",
    "child_execution_csv",
    "child_progress_json",
    "child_qa_json",
    "child_log",
    "cleaned_index_files",
    "cleaned_index_bytes",
    "error",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Recover one country per child process and clean its temp indexes after exit."
    )
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--region-group", required=True)
    parser.add_argument("--run-tag", required=True)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--index-parent", type=Path, default=DEFAULT_INDEX_PARENT)
    parser.add_argument("--index-type", default="sparse_file_array")
    parser.add_argument("--poll-sec", type=float, default=15.0)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def safe_slug(value: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", value.strip()).strip("._")
    if not slug:
        raise ValueError(f"Unsafe empty slug derived from {value!r}")
    return slug


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT).as_posix()
    except ValueError:
        return str(path.resolve())


def load_json(path: Path) -> Dict[str, object]:
    if not path.is_file():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError):
        return {}


def progress_payload(
    *,
    args: argparse.Namespace,
    task_id: str,
    started_at: str,
    total: int,
    processed: int,
    success: int,
    failed: int,
    status: str,
    message: str,
    last_id: str = "",
    current_child_progress: Dict[str, object] | None = None,
    errors: List[str] | None = None,
) -> Dict[str, object]:
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simulated_points_road_recovery_sequential",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "ALL",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.manifest)],
        "output_files": [repo_rel(args.output_dir / "execution.csv")],
        "total_items": total,
        "processed_items": processed,
        "success_count": success,
        "failure_count": failed,
        "skipped_count": 0,
        "last_processed_id": last_id,
        "last_origin_index": None,
        "last_station_id": "",
        "checkpoint_files": [repo_rel(args.output_dir / "execution.csv")],
        "errors_tail": list(errors or [])[-5:],
        "message": message,
        "current_child_progress": current_child_progress or {},
        "index_root": repo_rel(args.index_parent / safe_slug(args.run_tag)),
        "one_country_per_process": True,
        "exec_plan_path": args.exec_plan_path,
    }


def clean_exclusive_index_root(index_root: Path) -> tuple[int, int]:
    allowed_parent = DEFAULT_INDEX_PARENT.resolve()
    resolved_root = index_root.resolve()
    if allowed_parent not in resolved_root.parents:
        raise ValueError(f"Unsafe sequential index root: {resolved_root}")
    count = 0
    size = 0
    for path in sorted(resolved_root.glob("*.idx")):
        resolved = path.resolve()
        if resolved.parent != resolved_root or resolved.suffix.lower() != ".idx":
            raise ValueError(f"Unsafe sequential index target: {resolved}")
        item_size = resolved.stat().st_size
        os.unlink(resolved)
        if resolved.exists():
            raise RuntimeError(f"Index still exists after cleanup: {resolved}")
        count += 1
        size += item_size
    return count, size


def main() -> None:
    args = parse_args()
    args.run_tag = safe_slug(args.run_tag)
    args.output_dir = (
        args.output_dir
        if args.output_dir
        else AUTOMATION_ROOT / f"simpoint_recovery_sequential_{args.run_tag}"
    )
    args.output_dir = args.output_dir.resolve()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    index_root = (args.index_parent / args.run_tag).resolve()
    index_root.mkdir(parents=True, exist_ok=True)

    lock_path = index_root / ".exclusive.lock"
    try:
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError as exc:
        raise RuntimeError(f"Sequential index root is already locked: {lock_path}") from exc
    os.write(lock_fd, f"{os.getpid()}\n".encode("ascii"))
    os.close(lock_fd)

    started_at = timestamp_utc()
    task_id = f"road_simpoint_recovery_sequential_{args.run_tag}_{started_at.replace(':', '-')}"
    progress_path = args.output_dir / "progress.json"
    qa_path = args.output_dir / "qa.json"
    execution_path = args.output_dir / "execution.csv"
    rows: List[Dict[str, object]] = []
    errors: List[str] = []

    try:
        with args.manifest.open("r", encoding="utf-8-sig", newline="") as handle:
            manifest_rows = list(csv.DictReader(handle))
        countries: List[str] = []
        for row in manifest_rows:
            if row.get("region_group") != args.region_group:
                continue
            iso3 = str(row.get("country_code") or "").strip().upper()
            if iso3 and iso3 not in countries:
                countries.append(iso3)
        if not countries:
            raise RuntimeError(f"No recovery countries found for {args.region_group}.")

        atomic_write_json(
            progress_path,
            progress_payload(
                args=args,
                task_id=task_id,
                started_at=started_at,
                total=len(countries),
                processed=0,
                success=0,
                failed=0,
                status="running",
                message="Sequential recovery initialized.",
            ),
        )
        if args.dry_run:
            for iso3 in countries:
                rows.append(
                    {
                        "region_group": args.region_group,
                        "country_code": iso3,
                        "status": "selected_dry_run",
                        "return_code": "",
                        "child_execution_csv": "",
                        "child_progress_json": "",
                        "child_qa_json": "",
                        "child_log": "",
                        "cleaned_index_files": 0,
                        "cleaned_index_bytes": 0,
                        "error": "",
                    }
                )
            write_csv(execution_path, FIELDS, rows)
            atomic_write_json(
                progress_path,
                progress_payload(
                    args=args,
                    task_id=task_id,
                    started_at=started_at,
                    total=len(countries),
                    processed=len(countries),
                    success=len(countries),
                    failed=0,
                    status="completed",
                    message="Sequential recovery dry run completed.",
                    last_id=f"{args.region_group}__{countries[-1]}",
                ),
            )
            atomic_write_json(
                qa_path,
                {
                    "schema_version": "1.0",
                    "task_id": task_id,
                    "stage": "simulated_points_road_recovery_sequential",
                    "country_code": "MULTI",
                    "region_group": args.region_group,
                    "station_type": "ALL",
                    "status": "completed",
                    "created_at_utc": timestamp_utc(),
                    "updated_at_utc": timestamp_utc(),
                    "input_files": [repo_rel(args.manifest)],
                    "output_files": [repo_rel(execution_path), repo_rel(progress_path)],
                    "selected_country_count": len(countries),
                    "success_count": len(countries),
                    "failure_count": 0,
                    "dry_run": True,
                    "one_country_per_process": True,
                    "exec_plan_path": args.exec_plan_path,
                },
            )
            return

        for iso3 in countries:
            child_stem = iso3.lower()
            child_execution = args.output_dir / f"{child_stem}.execution.csv"
            child_progress = args.output_dir / f"{child_stem}.progress.json"
            child_qa = args.output_dir / f"{child_stem}.qa.json"
            child_log = args.output_dir / f"{child_stem}.log"
            command = [
                sys.executable,
                str(RECOVERY_SCRIPT),
                "--manifest",
                str(args.manifest.resolve()),
                "--country",
                iso3,
                "--overwrite",
                "--index-type",
                args.index_type,
                "--index-root",
                str(index_root),
                "--execution-csv",
                str(child_execution),
                "--progress-json",
                str(child_progress),
                "--qa-json",
                str(child_qa),
                "--exec-plan-path",
                args.exec_plan_path,
            ]
            with child_log.open("w", encoding="utf-8") as log_handle:
                process = subprocess.Popen(
                    command,
                    cwd=REPO_ROOT,
                    stdout=log_handle,
                    stderr=subprocess.STDOUT,
                )
                while process.poll() is None:
                    child_state = load_json(child_progress)
                    atomic_write_json(
                        progress_path,
                        progress_payload(
                            args=args,
                            task_id=task_id,
                            started_at=started_at,
                            total=len(countries),
                            processed=len(rows),
                            success=sum(row["status"] == "completed" for row in rows),
                            failed=sum(row["status"] == "failed" for row in rows),
                            status="running",
                            message=f"Child recovery running for {args.region_group}__{iso3}.",
                            last_id=f"{args.region_group}__{iso3}",
                            current_child_progress=child_state,
                            errors=errors,
                        ),
                    )
                    time.sleep(max(1.0, min(args.poll_sec, 30.0)))
                return_code = int(process.returncode or 0)

            child_state = load_json(child_qa)
            child_ok = return_code == 0 and child_state.get("status") == "completed"
            cleaned_count = 0
            cleaned_bytes = 0
            cleanup_error = ""
            try:
                cleaned_count, cleaned_bytes = clean_exclusive_index_root(index_root)
            except Exception as exc:  # cleanup failure is a hard infrastructure failure
                cleanup_error = f"{type(exc).__name__}: {exc}"
                child_ok = False
            error = ""
            if not child_ok:
                error = cleanup_error or (
                    f"Child return_code={return_code}, qa_status={child_state.get('status')!r}."
                )
                errors.append(f"{args.region_group}__{iso3}: {error}")
            rows.append(
                {
                    "region_group": args.region_group,
                    "country_code": iso3,
                    "status": "completed" if child_ok else "failed",
                    "return_code": return_code,
                    "child_execution_csv": repo_rel(child_execution),
                    "child_progress_json": repo_rel(child_progress),
                    "child_qa_json": repo_rel(child_qa),
                    "child_log": repo_rel(child_log),
                    "cleaned_index_files": cleaned_count,
                    "cleaned_index_bytes": cleaned_bytes,
                    "error": error,
                }
            )
            write_csv(execution_path, FIELDS, rows)
            atomic_write_json(
                progress_path,
                progress_payload(
                    args=args,
                    task_id=task_id,
                    started_at=started_at,
                    total=len(countries),
                    processed=len(rows),
                    success=sum(row["status"] == "completed" for row in rows),
                    failed=sum(row["status"] == "failed" for row in rows),
                    status="failed" if not child_ok else "running",
                    message=(
                        f"Stopped after child failure for {args.region_group}__{iso3}."
                        if not child_ok
                        else f"Finished child recovery for {args.region_group}__{iso3}."
                    ),
                    last_id=f"{args.region_group}__{iso3}",
                    current_child_progress=load_json(child_progress),
                    errors=errors,
                ),
            )
            if not child_ok:
                break

        failures = sum(row["status"] == "failed" for row in rows)
        completed = sum(row["status"] == "completed" for row in rows)
        status = "completed" if failures == 0 and len(rows) == len(countries) else "failed"
        atomic_write_json(
            progress_path,
            progress_payload(
                args=args,
                task_id=task_id,
                started_at=started_at,
                total=len(countries),
                processed=len(rows),
                success=completed,
                failed=failures,
                status=status,
                message=(
                    "Sequential road-origin recovery completed."
                    if status == "completed"
                    else "Sequential road-origin recovery stopped on failure."
                ),
                last_id=f"{args.region_group}__{rows[-1]['country_code']}" if rows else "",
                errors=errors,
            ),
        )
        atomic_write_json(
            qa_path,
            {
                "schema_version": "1.0",
                "task_id": task_id,
                "stage": "simulated_points_road_recovery_sequential",
                "country_code": "MULTI",
                "region_group": args.region_group,
                "station_type": "ALL",
                "status": status,
                "created_at_utc": timestamp_utc(),
                "updated_at_utc": timestamp_utc(),
                "input_files": [repo_rel(args.manifest)],
                "output_files": [repo_rel(execution_path), repo_rel(progress_path)],
                "selected_country_count": len(countries),
                "processed_country_count": len(rows),
                "success_count": completed,
                "failure_count": failures,
                "cleaned_index_file_count": sum(int(row["cleaned_index_files"]) for row in rows),
                "cleaned_index_size_bytes": sum(int(row["cleaned_index_bytes"]) for row in rows),
                "dry_run": False,
                "one_country_per_process": True,
                "index_root_empty": not any(index_root.glob("*.idx")),
                "errors_tail": errors[-10:],
                "exec_plan_path": args.exec_plan_path,
            },
        )
        if status != "completed":
            raise SystemExit(1)
    finally:
        try:
            lock_path.unlink()
        except FileNotFoundError:
            pass


if __name__ == "__main__":
    main()
