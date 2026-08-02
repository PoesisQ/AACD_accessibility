"""Safely remove exact, generated osmium index files after parser exit."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
DEFAULT_INDEX_ROOT = AUTOMATION_ROOT / "osmium_indexes"
DEFAULT_AUDIT_CSV = AUTOMATION_ROOT / "osmium_temp_index_cleanup.csv"
DEFAULT_QA_JSON = AUTOMATION_ROOT / "osmium_temp_index_cleanup.qa.json"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
FIELDS = ["path", "size_bytes", "name_prefix", "status", "error"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Delete only exact generated .idx files matching an explicit filename prefix."
    )
    parser.add_argument("--index-root", type=Path, default=DEFAULT_INDEX_ROOT)
    parser.add_argument(
        "--name-prefix",
        action="append",
        required=True,
        help="Exact filename prefix to select; repeat for multiple completed parser runs.",
    )
    parser.add_argument("--audit-csv", type=Path, default=DEFAULT_AUDIT_CSV)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA_JSON)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT).as_posix()
    except ValueError:
        return str(path.resolve())


def validate_prefix(prefix: str) -> str:
    cleaned = prefix.strip()
    if not cleaned or cleaned in {".", ".."}:
        raise ValueError("A non-empty, specific filename prefix is required.")
    if any(separator in cleaned for separator in ("/", "\\")):
        raise ValueError(f"Filename prefix must not contain a path separator: {cleaned!r}")
    if len(cleaned) < 24:
        raise ValueError(f"Filename prefix is too broad for safe cleanup: {cleaned!r}")
    return cleaned


def main() -> None:
    args = parse_args()
    started_at = timestamp_utc()
    index_root = args.index_root.resolve()
    allowed_root = DEFAULT_INDEX_ROOT.resolve()
    if index_root != allowed_root and allowed_root not in index_root.parents:
        raise ValueError(
            f"Index root must be the canonical temp-index root or its child: {index_root}"
        )
    if not index_root.is_dir():
        raise FileNotFoundError(index_root)

    prefixes = [validate_prefix(value) for value in args.name_prefix]
    selected: Dict[Path, str] = {}
    for prefix in prefixes:
        matches = sorted(index_root.glob(f"{prefix}*.idx"))
        if not matches:
            raise FileNotFoundError(
                f"No generated osmium indexes matched explicit prefix {prefix!r}."
            )
        for path in matches:
            resolved = path.resolve()
            if resolved.parent != index_root:
                raise ValueError(f"Refusing non-immediate index child: {resolved}")
            if not resolved.is_file() or resolved.suffix.lower() != ".idx":
                raise ValueError(f"Refusing non-index target: {resolved}")
            selected[resolved] = prefix

    rows: List[Dict[str, object]] = []
    total_bytes = 0
    removed_bytes = 0
    failures = 0
    for path, prefix in sorted(selected.items(), key=lambda item: str(item[0])):
        size = path.stat().st_size
        total_bytes += size
        status = "selected_dry_run" if args.dry_run else "removed"
        error = ""
        if not args.dry_run:
            try:
                os.unlink(path)
                removed_bytes += size
            except OSError as exc:
                status = "failed"
                error = f"{type(exc).__name__}: {exc}"
                failures += 1
        rows.append(
            {
                "path": repo_rel(path),
                "size_bytes": size,
                "name_prefix": prefix,
                "status": status,
                "error": error,
            }
        )

    if not args.dry_run:
        for row in rows:
            if row["status"] == "removed" and (REPO_ROOT / str(row["path"])).exists():
                row["status"] = "failed_postcheck"
                row["error"] = "Path still exists after os.unlink."
                failures += 1

    write_csv(args.audit_csv, FIELDS, rows)
    status = "completed" if failures == 0 else "failed"
    payload = {
        "schema_version": "1.0",
        "task_id": f"osmium_temp_index_cleanup_{started_at.replace(':', '-')}",
        "stage": "temporary_file_cleanup",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "ALL",
        "status": status,
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(index_root)],
        "output_files": [repo_rel(args.audit_csv)],
        "selected_file_count": len(rows),
        "selected_size_bytes": total_bytes,
        "removed_file_count": sum(row["status"] == "removed" for row in rows),
        "removed_size_bytes": removed_bytes,
        "failure_count": failures,
        "dry_run": args.dry_run,
        "name_prefixes": prefixes,
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Only explicitly prefixed generated .idx files directly under the approved index root are eligible.",
            "Raw PBF files and canonical pipeline outputs are outside the allowed cleanup root.",
        ],
    }
    atomic_write_json(args.qa_json, payload)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
