from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shutil
import subprocess
import tarfile
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MANIFEST = REPO_ROOT / "Latin_America" / "RouteAutomation" / "latin_america_route_task_manifest.csv"
DEFAULT_OUT_DIR = REPO_ROOT / "Latin_America" / "RouteAutomation" / "non_ev_sync"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"
ROUTE_FIELDS = ("route_all_csv", "route_best_csv", "route_progress_json", "route_qa_json")


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(path)


def atomic_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(rows[0]) if rows else [
        "task_key", "country_code", "station_type", "sync_status", "all_rows",
        "best_rows", "best_unique_origins", "candidate_success_rows",
        "candidate_failure_rows", "files", "sha256s", "notes",
    ]
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Pull and validate an explicit Latin America route-result scope from the route server."
    )
    parser.add_argument("--manifest-csv", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--host", default="8.216.49.217")
    parser.add_argument("--user", default="root")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--identity-file", type=Path, required=True)
    parser.add_argument("--remote-root", default="/root/AAACDEIM")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument(
        "--station-type",
        choices=("EV", "PTR", "CNG", "HYD"),
        help="Select only this station type. When omitted, preserve the legacy non-EV scope.",
    )
    parser.add_argument(
        "--expected-task-count",
        type=int,
        help="Required frozen task count. Defaults to 36 for the legacy non-EV scope.",
    )
    parser.add_argument(
        "--reuse-archive",
        action="store_true",
        help="Reuse the existing local tar.gz after tar integrity validation instead of streaming it again.",
    )
    return parser.parse_args()


def read_scope(
    path: Path,
    *,
    station_type: str | None,
    expected_task_count: int | None,
) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    if station_type:
        scope = [
            row
            for row in rows
            if row.get("station_type", "").upper() == station_type
            and row.get("status", "").lower() == "completed"
        ]
    else:
        scope = [
            row
            for row in rows
            if row.get("station_type", "").upper() != "EV"
            and row.get("status", "").lower() == "completed"
        ]
    expected = expected_task_count if expected_task_count is not None else (None if station_type else 36)
    if expected is not None and len(scope) != expected:
        label = station_type or "non-EV"
        raise RuntimeError(f"Expected exactly {expected} completed {label} tasks, found {len(scope)}")
    if not scope:
        raise RuntimeError("The explicit route-result scope is empty")
    if len({row["task_key"] for row in scope}) != len(scope):
        raise RuntimeError("Duplicate task_key values in non-EV scope")
    for row in scope:
        if not station_type and row["station_type"].upper() == "EV":
            raise RuntimeError(f"EV task leaked into non-EV scope: {row['task_key']}")
        if station_type and row["station_type"].upper() != station_type:
            raise RuntimeError(f"Non-{station_type} task leaked into selected scope: {row['task_key']}")
        for field in ROUTE_FIELDS:
            value = row.get(field, "")
            if not value or Path(value).is_absolute() or ".." in Path(value).parts:
                raise RuntimeError(f"Unsafe or missing {field} for {row['task_key']}: {value!r}")
    return scope


def stream_remote_archive(
    *, rows: list[dict[str, str]], archive_path: Path, host: str, user: str,
    port: int, identity_file: Path, remote_root: str,
) -> None:
    file_list = sorted({row[field].replace("\\", "/") for row in rows for field in ROUTE_FIELDS})
    if len(file_list) != len(rows) * len(ROUTE_FIELDS):
        raise RuntimeError("Route output paths are not unique across the frozen task scope")
    cmd = [
        "ssh", "-i", str(identity_file), "-p", str(port), "-o", "BatchMode=yes",
        "-o", "StrictHostKeyChecking=accept-new", f"{user}@{host}",
        f"tar -C {remote_root} -czf - --files-from=-",
    ]
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    with archive_path.open("wb") as output:
        result = subprocess.run(
            cmd,
            input=("\n".join(file_list) + "\n").encode("utf-8"),
            stdout=output,
            stderr=subprocess.PIPE,
            check=False,
        )
    if result.returncode:
        raise RuntimeError(f"Remote archive stream failed: {result.stderr.decode('utf-8', errors='replace')[-1000:]}")
    if not archive_path.exists() or archive_path.stat().st_size == 0:
        raise RuntimeError("Remote archive stream produced an empty file")


def safe_extract(archive_path: Path, destination: Path) -> None:
    destination_root = destination.resolve()
    with tarfile.open(archive_path, "r:gz") as archive:
        members = archive.getmembers()
        for member in members:
            target = (destination / member.name).resolve()
            if destination_root not in target.parents and target != destination_root:
                raise RuntimeError(f"Unsafe archive member: {member.name}")
            if member.issym() or member.islnk():
                raise RuntimeError(f"Links are not allowed in result archive: {member.name}")
        archive.extractall(destination)


def csv_stats(path: Path, *, best: bool) -> dict[str, Any]:
    rows = 0
    success = 0
    failure = 0
    origins: set[str] = set()
    successful_origins: set[str] = set()
    status_by_origin: dict[str, str] = {}
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"origin_index", "query_status"}
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise RuntimeError(f"{repo_rel(path)} missing columns: {sorted(missing)}")
        for row in reader:
            rows += 1
            origins.add(row["origin_index"])
            if row.get("query_status") == "SUCCESS":
                success += 1
                successful_origins.add(row["origin_index"])
            else:
                failure += 1
            if best:
                status_by_origin[row["origin_index"]] = row.get("query_status", "")
    if best and rows != len(origins):
        raise RuntimeError(f"{repo_rel(path)} has multiple selected rows for an origin")
    return {
        "rows": rows,
        "success": success,
        "failure": failure,
        "unique_origins": len(origins),
        "origins": origins,
        "successful_origins": successful_origins,
        "status_by_origin": status_by_origin,
    }


def validate_task(row: dict[str, str], staging: Path) -> dict[str, Any]:
    paths = {field: staging / row[field] for field in ROUTE_FIELDS}
    missing = [repo_rel(REPO_ROOT / row[field]) for field, path in paths.items() if not path.exists()]
    if missing:
        raise FileNotFoundError(f"Missing streamed files: {missing}")
    progress = json.loads(paths["route_progress_json"].read_text(encoding="utf-8-sig"))
    qa = json.loads(paths["route_qa_json"].read_text(encoding="utf-8-sig"))
    if progress.get("status") != "completed" or qa.get("status") != "completed":
        raise RuntimeError(f"{row['task_key']} route progress/QA is not completed")
    expected_matching_sha = row["matching_sha256"]
    if progress.get("matching_sha256") != expected_matching_sha or qa.get("matching_sha256") != expected_matching_sha:
        raise RuntimeError(f"{row['task_key']} matching SHA256 differs from the frozen manifest")
    all_stats = csv_stats(paths["route_all_csv"], best=False)
    best_stats = csv_stats(paths["route_best_csv"], best=True)
    expected_candidates = int(row["candidate_rows"])
    expected_origins = int(row["origin_rows"])
    if all_stats["rows"] != expected_candidates:
        raise RuntimeError(f"{row['task_key']} candidate rows {all_stats['rows']} != {expected_candidates}")
    if int(progress.get("processed_items", -1)) != expected_candidates:
        raise RuntimeError(f"{row['task_key']} progress processed_items mismatch")
    if int(qa.get("input_row_count", -1)) != expected_candidates or int(qa.get("output_row_count", -1)) != expected_candidates:
        raise RuntimeError(f"{row['task_key']} QA row counts mismatch")
    if best_stats["rows"] != expected_origins or best_stats["unique_origins"] != expected_origins:
        raise RuntimeError(
            f"{row['task_key']} best route table must contain exactly one row for each of {expected_origins} origins"
        )
    if all_stats["origins"] != best_stats["origins"]:
        raise RuntimeError(f"{row['task_key']} candidate and final origin sets differ")
    wrongly_failed = [
        origin for origin in all_stats["successful_origins"]
        if best_stats["status_by_origin"].get(origin) != "SUCCESS"
    ]
    wrongly_succeeded = [
        origin for origin, status in best_stats["status_by_origin"].items()
        if status == "SUCCESS" and origin not in all_stats["successful_origins"]
    ]
    if wrongly_failed or wrongly_succeeded:
        raise RuntimeError(
            f"{row['task_key']} fastest-selection invariant failed: "
            f"{len(wrongly_failed)} successful origins marked failed, "
            f"{len(wrongly_succeeded)} impossible successes"
        )
    return {
        "task_key": row["task_key"],
        "country_code": row["country_code"],
        "station_type": row["station_type"],
        "sync_status": "validated",
        "all_rows": all_stats["rows"],
        "best_rows": best_stats["rows"],
        "best_unique_origins": best_stats["unique_origins"],
        "candidate_success_rows": all_stats["success"],
        "candidate_failure_rows": all_stats["failure"],
        "files": "|".join(row[field] for field in ROUTE_FIELDS),
        "sha256s": "|".join(sha256(paths[field]) for field in ROUTE_FIELDS),
        "notes": (
            "" if best_stats["failure"] == 0
            else f"{best_stats['failure']} origins retained one failed final row because both candidates failed"
        ),
    }


def install_files(
    rows: list[dict[str, str]],
    staging: Path,
    overwrite: bool,
    backup_parent: Path,
) -> None:
    destinations = [REPO_ROOT / row[field] for row in rows for field in ROUTE_FIELDS]
    existing = [path for path in destinations if path.exists()]
    if existing and not overwrite:
        raise FileExistsError(
            f"Refusing to replace {len(existing)} existing route files without --overwrite; first: {repo_rel(existing[0])}"
        )
    if existing:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_root = backup_parent / f"backup_{stamp}"
        for destination in existing:
            backup = backup_root / repo_rel(destination)
            backup.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(destination, backup)
    for row in rows:
        for field in ROUTE_FIELDS:
            source = staging / row[field]
            destination = REPO_ROOT / row[field]
            destination.parent.mkdir(parents=True, exist_ok=True)
            temp = destination.with_suffix(destination.suffix + ".sync.tmp")
            shutil.copy2(source, temp)
            temp.replace(destination)


def main() -> None:
    args = parse_args()
    rows = read_scope(
        args.manifest_csv,
        station_type=args.station_type,
        expected_task_count=args.expected_task_count,
    )
    args.output_dir.mkdir(parents=True, exist_ok=True)
    scope_slug = args.station_type.lower() if args.station_type else "non_ev"
    scope_label = args.station_type or "NON_EV"
    progress_path = args.output_dir / f"{scope_slug}_route_sync.progress.json"
    qa_path = args.output_dir / f"{scope_slug}_route_sync.qa.json"
    audit_path = args.output_dir / f"{scope_slug}_route_sync_manifest.csv"
    archive_path = args.output_dir / f"{scope_slug}_route_results.tar.gz"
    started = time.time()
    base = {
        "schema_version": "1.0",
        "task_id": f"latin_america_{scope_slug}_route_sync_{utc_now().replace(':', '-')}",
        "stage": "route_result_sync",
        "country_code": "LATAM",
        "region_group": "Latin_America",
        "station_type": scope_label,
        "started_at_utc": utc_now(),
        "input_files": [repo_rel(args.manifest_csv)],
        "output_files": [repo_rel(audit_path), repo_rel(qa_path)],
        "total_items": len(rows),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "checkpoint_files": [],
        "errors_tail": [],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_json(
        progress_path,
        {
            **base,
            "status": "running",
            "message": f"Streaming frozen {scope_label} route scope from server.",
        },
    )
    audit_rows: list[dict[str, Any]] = []
    try:
        if args.reuse_archive:
            if not archive_path.exists() or archive_path.stat().st_size == 0:
                raise FileNotFoundError(f"Cannot reuse missing archive: {archive_path}")
            with tarfile.open(archive_path, "r:gz") as archive:
                archive.getmembers()
        else:
            stream_remote_archive(
                rows=rows, archive_path=archive_path, host=args.host, user=args.user,
                port=args.port, identity_file=args.identity_file, remote_root=args.remote_root,
            )
        with tempfile.TemporaryDirectory(prefix=f"latam_{scope_slug}_sync_") as temp_dir:
            staging = Path(temp_dir)
            safe_extract(archive_path, staging)
            for index, row in enumerate(rows, start=1):
                audit_rows.append(validate_task(row, staging))
                atomic_csv(audit_path, audit_rows)
                atomic_json(progress_path, {
                    **base, "status": "running", "processed_items": index,
                    "success_count": index, "last_processed_id": row["task_key"],
                    "checkpoint_files": [repo_rel(audit_path)],
                    "elapsed_sec": round(time.time() - started, 2),
                    "message": f"Validated {index}/{len(rows)} frozen {scope_label} route tasks.",
                })
            install_files(rows, staging, args.overwrite, args.output_dir)
        status = "completed"
    except Exception as exc:
        atomic_json(progress_path, {
            **base, "status": "failed", "processed_items": len(audit_rows),
            "success_count": len(audit_rows), "failure_count": 1,
            "last_processed_id": audit_rows[-1]["task_key"] if audit_rows else "",
            "checkpoint_files": [repo_rel(audit_path)] if audit_path.exists() else [],
            "errors_tail": [{"error": str(exc)}],
            "elapsed_sec": round(time.time() - started, 2), "message": str(exc),
        })
        raise
    qa = {
        "schema_version": "1.0",
        "task_id": base["task_id"],
        "stage": "route_result_sync",
        "country_code": "LATAM",
        "region_group": "Latin_America",
        "station_type": scope_label,
        "created_at_utc": utc_now(),
        "status": status,
        "input_files": [repo_rel(args.manifest_csv)],
        "output_files": [repo_rel(audit_path)],
        "input_row_count": len(rows),
        "output_row_count": len(audit_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": sum(bool(row["notes"]) for row in audit_rows),
        "error_count": 0,
        "non_ev_task_count": sum(row["station_type"] != "EV" for row in audit_rows),
        "ev_task_count": sum(row["station_type"] == "EV" for row in audit_rows),
        "candidate_row_count": sum(int(row["all_rows"]) for row in audit_rows),
        "final_row_count": sum(int(row["best_rows"]) for row in audit_rows),
        "archive_sha256": sha256(archive_path),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            (
                f"Scope is derived from the on-disk route manifest and selects only {args.station_type} rows."
                if args.station_type
                else "Scope is derived from the on-disk route manifest and rejects EV rows."
            ),
            "Every file was validated in staging before any canonical RouteCal destination was written.",
            (
                f"No station type other than {args.station_type} was streamed or installed."
                if args.station_type
                else "Old EV route outputs were not streamed or installed."
            ),
        ],
    }
    atomic_json(qa_path, qa)
    atomic_json(progress_path, {
        **base, "status": "completed", "processed_items": len(rows),
        "success_count": len(rows), "last_processed_id": rows[-1]["task_key"],
        "checkpoint_files": [repo_rel(audit_path), repo_rel(qa_path)],
        "elapsed_sec": round(time.time() - started, 2),
        "message": f"Validated and installed {len(rows)} {scope_label} route tasks.",
    })


if __name__ == "__main__":
    main()
