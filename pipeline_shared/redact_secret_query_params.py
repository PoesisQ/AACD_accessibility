"""Security-remediate secret-like query values in generated text artifacts.

This intentionally does not create a copy of an unredacted file: duplicating a
credential-bearing generated artifact would preserve the exposure. QA records
only paths, counts, sizes, and before/after hashes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
PATTERN = re.compile(
    rb"(?i)(?P<prefix>^|[?&;,])"
    rb"(?P<name>api[_-]?key|access[_-]?token|token|key)="
    rb"(?P<value>(?!REDACTED(?:[&\s)]|$))[^&\s)]+)"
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
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    temp.replace(path)


def redact_file(path: Path) -> int:
    temp = path.with_suffix(path.suffix + ".security-redaction.tmp")
    count = 0
    with path.open("rb") as source, temp.open("wb") as destination:
        for line in source:
            redacted, replacements = PATTERN.subn(
                lambda match: (
                    match.group("prefix")
                    + match.group("name")
                    + b"=REDACTED"
                ),
                line,
            )
            count += replacements
            destination.write(redacted)
        destination.flush()
        os.fsync(destination.fileno())
    if count == 0:
        temp.unlink()
        return 0
    temp.replace(path)
    return count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", action="append", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--exec-plan-path", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    run_root = REPO_ROOT / "pipeline_shared" / "logs" / args.run_id
    progress_path = run_root.with_suffix(".progress.json")
    qa_path = run_root.with_suffix(".qa.json")
    paths: List[Path] = []
    for value in args.path:
        path = (REPO_ROOT / value).resolve()
        path.relative_to(REPO_ROOT.resolve())
        if not path.is_file():
            raise FileNotFoundError(path)
        paths.append(path)
    base: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "generated_artifact_secret_redaction",
        "country_code": "MULTI",
        "region_group": "repository-wide",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            path.relative_to(REPO_ROOT).as_posix() for path in paths
        ],
        "output_files": [],
        "total_items": len(paths),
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
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Security redaction started.",
        "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
    }
    write_json(progress_path, base)
    rows: List[Dict[str, Any]] = []
    for index, path in enumerate(paths, start=1):
        before_size = path.stat().st_size
        before_hash = sha256_file(path)
        count = redact_file(path)
        after_hash = sha256_file(path)
        with path.open("rb") as handle:
            remaining = any(PATTERN.search(line) for line in handle)
        if remaining:
            raise ValueError(
                "Secret-like query value remains: {}".format(path)
            )
        rows.append(
            {
                "path": path.relative_to(REPO_ROOT).as_posix(),
                "replacement_count": count,
                "before_size_bytes": before_size,
                "after_size_bytes": path.stat().st_size,
                "before_sha256": before_hash,
                "after_sha256": after_hash,
            }
        )
        base.update(
            {
                "updated_at_utc": utc_now(),
                "processed_items": index,
                "success_count": index,
                "last_processed_id": path.relative_to(REPO_ROOT).as_posix(),
            }
        )
        write_json(progress_path, base)
    qa: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": base["stage"],
        "country_code": "MULTI",
        "region_group": "repository-wide",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": utc_now(),
        "input_files": base["input_files"],
        "output_files": base["input_files"],
        "input_row_count": len(paths),
        "output_row_count": len(paths),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "total_replacement_count": sum(
            row["replacement_count"] for row in rows
        ),
        "files": rows,
        "unredacted_backup_created": False,
        "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
        "notes": [
            "Security remediation intentionally did not duplicate unredacted generated artifacts."
        ],
    }
    write_json(qa_path, qa)
    base.update(
        {
            "status": "completed",
            "updated_at_utc": utc_now(),
            "output_files": base["input_files"]
            + [qa_path.relative_to(REPO_ROOT).as_posix()],
            "message": "Security redaction completed.",
        }
    )
    write_json(progress_path, base)
    print(
        "Redacted {} query values in {} generated files.".format(
            qa["total_replacement_count"], len(paths)
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
