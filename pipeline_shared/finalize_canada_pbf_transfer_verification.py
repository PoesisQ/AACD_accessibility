"""Finalize Canada PBF transfer evidence after remote/local SHA-256 comparison."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Dict


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


AUTOMATION_ROOT = (
    REPO_ROOT / "pipeline_shared" / "route_automation" / "multi_region_20260730"
)
DEFAULT_FILE = REPO_ROOT / "USA_Canada/MapData/OSM/canada-latest.osm.pbf"
DEFAULT_TRANSFER_QA = AUTOMATION_ROOT / "canada_pbf_transfer.qa.json"
DEFAULT_OUTPUT = AUTOMATION_ROOT / "canada_pbf_transfer_verified.qa.json"
EXPECTED_BYTES = 6_406_355_131
EXEC_PLAN_PATH = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-file", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--transfer-qa", type=Path, default=DEFAULT_TRANSFER_QA)
    parser.add_argument("--output-qa", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--remote-sha256", required=True)
    parser.add_argument("--expected-bytes", type=int, default=EXPECTED_BYTES)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def main() -> None:
    args = parse_args()
    if args.output_qa.exists() and not args.overwrite:
        raise FileExistsError(
            f"Refusing to replace {repo_rel(args.output_qa)} without --overwrite."
        )
    remote_hash = args.remote_sha256.strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", remote_hash):
        raise ValueError("Remote SHA-256 must be exactly 64 hexadecimal characters.")
    transfer_qa: Dict[str, object] = json.loads(
        args.transfer_qa.read_text(encoding="utf-8")
    )
    stat = args.local_file.stat()
    local_hash = str(transfer_qa.get("local_sha256") or "").strip().lower()
    checks = {
        "transfer_qa_completed": transfer_qa.get("status") == "completed",
        "transfer_qa_clean": int(transfer_qa.get("error_count") or 0) == 0,
        "expected_size_matches_file": stat.st_size == args.expected_bytes,
        "transfer_qa_size_matches_file": int(
            transfer_qa.get("actual_size_bytes") or -1
        )
        == stat.st_size,
        "local_hash_format_valid": bool(re.fullmatch(r"[0-9a-f]{64}", local_hash)),
        "remote_local_hash_equal": local_hash == remote_hash,
    }
    failures = sorted(name for name, passed in checks.items() if not passed)
    if failures:
        raise RuntimeError(f"Canada PBF verification failed: {failures}")

    now = timestamp_utc()
    qa = {
        "schema_version": "1.0",
        "task_id": f"canada_pbf_verified_{now.replace(':', '-')}",
        "stage": "raw_file_transfer_verification",
        "country_code": "CAN",
        "region_group": "USA_Canada",
        "station_type": "ALL",
        "status": "completed",
        "created_at_utc": now,
        "updated_at_utc": now,
        "input_files": [
            repo_rel(args.local_file),
            repo_rel(args.transfer_qa),
            "/root/AAACDEIM/USA_Canada/MapData/OSM/canada-latest.osm.pbf",
        ],
        "input_hashes_sha256": {
            repo_rel(args.transfer_qa): sha256_file(args.transfer_qa),
        },
        "output_files": [repo_rel(args.output_qa)],
        "input_row_count": 1,
        "output_row_count": 1,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "expected_size_bytes": args.expected_bytes,
        "actual_size_bytes": stat.st_size,
        "local_file_mtime_ns": stat.st_mtime_ns,
        "local_sha256": local_hash,
        "remote_sha256": remote_hash,
        "remote_sha256_comparison_status": "matched",
        "verification_checks": checks,
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "The local file reached the exact expected byte length before hashing.",
            "The independently computed remote and local SHA-256 values are identical.",
            "Road recovery must also verify this file size and mtime against the current local file before use.",
        ],
    }
    atomic_write_json(args.output_qa, qa)
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
