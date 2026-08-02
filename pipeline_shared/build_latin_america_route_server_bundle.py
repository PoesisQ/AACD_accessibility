from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
import tarfile
import time
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


REGION_GROUP = "Latin_America"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"
AUTOMATION_ROOT = REPO_ROOT / REGION_GROUP / "RouteAutomation"
DEFAULT_TASK_MANIFEST = AUTOMATION_ROOT / "latin_america_route_task_manifest.csv"
DEFAULT_DEPLOY_ROOT = AUTOMATION_ROOT / "deploy"
DEFAULT_ARCHIVE = DEFAULT_DEPLOY_ROOT / "latin_america_route_server_bundle.tar.gz"
DEFAULT_INVENTORY = DEFAULT_DEPLOY_ROOT / "latin_america_route_server_bundle_inventory.csv"
DEFAULT_PROGRESS = DEFAULT_DEPLOY_ROOT / "latin_america_route_server_bundle.progress.json"
DEFAULT_QA = DEFAULT_DEPLOY_ROOT / "latin_america_route_server_bundle.qa.json"

INVENTORY_FIELDS = ["repo_path", "size_bytes", "sha256", "category"]
SECRET_PATTERNS = [
    re.compile(rb"AIza[0-9A-Za-z_-]{30,}"),
    re.compile(
        rb"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"
    ),
    re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build a secret-free explicit route server bundle.")
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_TASK_MANIFEST)
    parser.add_argument("--archive", type=Path, default=DEFAULT_ARCHIVE)
    parser.add_argument("--inventory-csv", type=Path, default=DEFAULT_INVENTORY)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--region-group", default=REGION_GROUP)
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    parser.add_argument(
        "--extra-runtime-file",
        action="append",
        type=Path,
        default=[],
        help="Additional audited non-secret runtime/evidence file to include.",
    )
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def repo_path(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else REPO_ROOT / path


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def secret_pattern_indexes(path: Path) -> List[int]:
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


def progress_payload(
    *,
    started_at_utc: str,
    started_monotonic: float,
    total: int,
    processed: int,
    status: str,
    message: str,
    archive: Path,
    inventory: Path,
    qa: Path,
    task_manifest: Path,
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": f"route_bundle_{started_at_utc.replace(':', '-')}",
        "stage": "route_server_bundle",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(task_manifest)],
        "output_files": [repo_rel(archive), repo_rel(inventory), repo_rel(qa)],
        "total_items": total,
        "processed_items": processed,
        "success_count": processed,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(processed / elapsed * 60.0, 3) if elapsed > 0 else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(inventory)],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def main() -> None:
    global REGION_GROUP, EXEC_PLAN_PATH
    args = parse_args()
    REGION_GROUP = str(args.region_group)
    EXEC_PLAN_PATH = str(args.exec_plan_path).replace("\\", "/")
    with args.task_manifest.open("r", encoding="utf-8-sig", newline="") as handle:
        task_rows = list(csv.DictReader(handle))
    if not task_rows:
        raise RuntimeError("Route task manifest is empty.")
    static_files = [
        REPO_ROOT / "pyproject.toml",
        REPO_ROOT / "uv.lock",
        REPO_ROOT / ".python-version",
        REPO_ROOT / "pipeline_shared" / "crawler_common.py",
        REPO_ROOT / "pipeline_shared" / "google_api_keys.py",
        REPO_ROOT / "pipeline_shared" / "mena_google_route_time.py",
        REPO_ROOT / "pipeline_shared" / "latin_america_google_route_time.py",
        REPO_ROOT / "pipeline_shared" / "latin_america_google_route_scheduler.py",
        REPO_ROOT / "pipeline_shared" / "probe_google_distance_pool.py",
        REPO_ROOT / "pipeline_shared" / "multi_region_route_watchdog.py",
        REPO_ROOT / "pipeline_shared" / "audit_multi_region_route_windows.py",
        REPO_ROOT / "pipeline_shared" / "server_templates" / "latin_america_google_route_scheduler.service",
        REPO_ROOT / EXEC_PLAN_PATH,
        args.task_manifest,
        *[
            path if path.is_absolute() else REPO_ROOT / path
            for path in args.extra_runtime_file
        ],
    ]
    matching_files = [repo_path(row["matching_csv"]) for row in task_rows]
    files = static_files + matching_files
    seen = set()
    unique_files: List[Path] = []
    for path in files:
        resolved = path.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        if not path.exists() or not path.is_file():
            raise FileNotFoundError(path)
        relative = repo_rel(path)
        lowered = relative.lower()
        if (
            Path(relative).name == "API.md"
            or ".env" in Path(relative).name
            or "google_distance_keys" in lowered
            or "private/" in lowered
        ):
            raise RuntimeError(f"Private file cannot enter the server bundle: {relative}")
        unique_files.append(path)
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(unique_files),
            processed=0,
            status="running",
            message=f"Hashing {len(unique_files)} explicit bundle files.",
            archive=args.archive,
            inventory=args.inventory_csv,
            qa=args.qa_json,
            task_manifest=args.task_manifest,
        ),
    )
    inventory_rows: List[Dict[str, object]] = []
    secret_content_hits: List[Dict[str, object]] = []
    for path in unique_files:
        relative = repo_rel(path)
        category = "matching" if "/Matching/" in f"/{relative}" else "runtime"
        pattern_indexes = secret_pattern_indexes(path)
        if pattern_indexes:
            secret_content_hits.append(
                {
                    "repo_path": relative,
                    "pattern_indexes": pattern_indexes,
                }
            )
        inventory_rows.append(
            {
                "repo_path": relative,
                "size_bytes": path.stat().st_size,
                "sha256": sha256_file(path),
                "category": category,
            }
        )
    if secret_content_hits:
        raise RuntimeError(
            "Secret-content audit failed for {} bundle files.".format(
                len(secret_content_hits)
            )
        )
    write_csv(args.inventory_csv, INVENTORY_FIELDS, inventory_rows)
    args.archive.parent.mkdir(parents=True, exist_ok=True)
    temp_archive = args.archive.with_suffix(args.archive.suffix + ".tmp")
    with tarfile.open(temp_archive, "w:gz") as archive:
        for path in unique_files:
            archive.add(path, arcname=repo_rel(path), recursive=False)
    temp_archive.replace(args.archive)
    archive_sha = sha256_file(args.archive)
    with tarfile.open(args.archive, "r:gz") as archive:
        archive_names = sorted(member.name for member in archive.getmembers() if member.isfile())
    expected_names = sorted(row["repo_path"] for row in inventory_rows)
    if archive_names != expected_names:
        raise RuntimeError("Archive member inventory differs from the explicit file inventory.")
    if any(
        Path(name).name == "API.md"
        or ".env" in Path(name).name
        or "google_distance_keys" in name.lower()
        or "private/" in name.lower()
        for name in archive_names
    ):
        raise RuntimeError("Secret-path audit failed for the generated archive.")
    qa_payload = {
        "schema_version": "1.0",
        "task_id": f"route_bundle_{started_at_utc.replace(':', '-')}",
        "stage": "route_server_bundle",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.archive), repo_rel(args.inventory_csv)],
        "input_row_count": len(task_rows),
        "output_row_count": len(inventory_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "task_count": len(task_rows),
        "file_count": len(inventory_rows),
        "matching_file_count": len(matching_files),
        "archive_size_bytes": args.archive.stat().st_size,
        "archive_sha256": archive_sha,
        "secret_path_count": 0,
        "secret_content_hit_count": 0,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            f"The archive contains only the explicit {len(task_rows)} matching inputs, task manifest, locked runtime metadata, scripts, service unit, and active ExecPlan.",
            "API.md, environment files, raw keys, route outputs, and unrelated country/source data are excluded.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(unique_files),
            processed=len(unique_files),
            status="completed",
            message=f"Built and audited {len(unique_files)} files; archive_sha256={archive_sha}.",
            archive=args.archive,
            inventory=args.inventory_csv,
            qa=args.qa_json,
            task_manifest=args.task_manifest,
        ),
    )


if __name__ == "__main__":
    main()
