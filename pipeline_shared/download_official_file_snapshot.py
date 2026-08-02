"""Download one public official file with immutable, secret-free evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import httpx

from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    sanitize_url,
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


def safe_headers(response: httpx.Response) -> Dict[str, str]:
    return {
        key: value
        for key, value in response.headers.items()
        if key.lower()
        not in {"authorization", "cookie", "set-cookie", "proxy-authorization"}
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-id", required=True)
    parser.add_argument("--region-group", required=True)
    parser.add_argument("--country", required=True)
    parser.add_argument("--station-type", required=True)
    parser.add_argument("--entry-url", required=True)
    parser.add_argument("--data-url", required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument(
        "--output-file",
        type=Path,
        required=True,
        help="Raw file path; new downloads must be inside <run-dir>/raw/.",
    )
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument(
        "--expected-magic",
        default="PK",
        help="ASCII file signature expected at byte zero.",
    )
    parser.add_argument("--status-note", default="")
    parser.add_argument(
        "--repair-metadata",
        action="store_true",
        help="Rebuild generated manifest/QA/progress paths and hashes without network access.",
    )
    args = parser.parse_args()

    repo_root = Path.cwd().resolve()
    run_dir = args.run_dir.resolve()
    output_file = args.output_file.resolve()
    progress_path = run_dir / "acquisition.progress.json"
    qa_path = run_dir / "acquisition.qa.json"
    manifest_path = run_dir / "file_snapshot_manifest.json"
    entry_path = run_dir / "raw" / "entry.html"
    header_path = run_dir / "raw" / "response_headers.json"
    raw_root = (run_dir / "raw").resolve()

    def repo_rel(path: Path) -> str:
        resolved = path.resolve()
        try:
            return resolved.relative_to(repo_root).as_posix()
        except ValueError as exc:
            raise ValueError(
                "Official-file snapshot path is outside repository: {}".format(
                    resolved
                )
            ) from exc

    if args.repair_metadata:
        for path in (
            output_file,
            entry_path,
            header_path,
            manifest_path,
            qa_path,
            progress_path,
        ):
            if not path.is_file():
                raise FileNotFoundError(
                    "Cannot repair missing snapshot artifact: {}".format(path)
                )
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        output_hash = sha256_file(output_file)
        entry_hash = sha256_file(entry_path)
        manifest.update(
            {
                "region_group": args.region_group,
                "raw_files": [repo_rel(entry_path), repo_rel(output_file)],
                "raw_sha256": {
                    repo_rel(entry_path): entry_hash,
                    repo_rel(output_file): output_hash,
                },
                "raw_size_bytes": {
                    repo_rel(entry_path): entry_path.stat().st_size,
                    repo_rel(output_file): output_file.stat().st_size,
                },
            }
        )
        atomic_write_json(manifest_path, manifest)
        qa = json.loads(qa_path.read_text(encoding="utf-8"))
        qa.update(
            {
                "region_group": args.region_group,
                "output_files": [
                    repo_rel(entry_path),
                    repo_rel(output_file),
                    repo_rel(manifest_path),
                ],
                "raw_file_sha256": output_hash,
                "raw_file_size_bytes": output_file.stat().st_size,
            }
        )
        atomic_write_json(qa_path, qa)
        progress = json.loads(progress_path.read_text(encoding="utf-8"))
        progress.update(
            {
                "region_group": args.region_group,
                "input_files": [],
                "output_files": qa["output_files"] + [repo_rel(qa_path)],
                "checkpoint_files": [],
                "updated_at_utc": utc_now(),
                "message": "Official file snapshot metadata repaired without network access.",
            }
        )
        atomic_write_json(progress_path, progress)
        print(json.dumps(qa, ensure_ascii=False, indent=2))
        return 0

    try:
        output_file.relative_to(raw_root)
    except ValueError as exc:
        raise ValueError(
            "New official raw downloads must be stored under {}: {}".format(
                raw_root, output_file
            )
        ) from exc

    started = utc_now()
    progress = {
        "schema_version": "1.0",
        "task_id": run_dir.name,
        "stage": "official_file_snapshot",
        "country_code": args.country.upper(),
        "region_group": args.region_group,
        "station_type": args.station_type.upper(),
        "status": "running",
        "started_at_utc": started,
        "updated_at_utc": started,
        "input_files": [],
        "output_files": [],
        "total_items": 2,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Official file snapshot started.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    if run_dir.exists() and any(
        path.exists() for path in (entry_path, manifest_path, qa_path)
    ):
        raise FileExistsError(
            "Immutable run evidence already exists: {}".format(run_dir)
        )
    if output_file.exists():
        raise FileExistsError(
            "Refusing to overwrite raw official file: {}".format(output_file)
        )
    entry_path.parent.mkdir(parents=True, exist_ok=True)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    with httpx.Client(
        timeout=httpx.Timeout(120.0),
        follow_redirects=True,
        headers={"User-Agent": "AAACDEIM-station-acquisition/1.0"},
    ) as client:
        entry_response = client.get(args.entry_url)
        entry_response.raise_for_status()
        entry_path.write_bytes(entry_response.content)
        progress["processed_items"] = 1
        progress["success_count"] = 1
        progress["last_processed_id"] = "entry"
        progress["checkpoint_files"] = [repo_rel(entry_path)]
        progress["updated_at_utc"] = utc_now()
        progress["message"] = "Entry page captured; downloading data file."
        atomic_write_json(progress_path, progress)

        part_path = output_file.with_suffix(output_file.suffix + ".part")
        with client.stream("GET", args.data_url) as response:
            response.raise_for_status()
            with part_path.open("xb") as handle:
                for chunk in response.iter_bytes(1024 * 1024):
                    handle.write(chunk)
            response_metadata: Dict[str, Any] = {
                "request_url": sanitize_url(args.data_url),
                "final_url": sanitize_url(str(response.url)),
                "status_code": response.status_code,
                "headers": safe_headers(response),
            }
    expected_magic = args.expected_magic.encode("ascii")
    if part_path.read_bytes()[: len(expected_magic)] != expected_magic:
        invalid = output_file.with_suffix(output_file.suffix + ".invalid_download")
        part_path.replace(invalid)
        raise ValueError(
            "DOWNLOAD_HTML_NOT_DATA: expected magic {!r}; preserved {}".format(
                args.expected_magic, invalid
            )
        )
    part_path.replace(output_file)
    atomic_write_json(header_path, response_metadata)
    output_hash = sha256_file(output_file)
    entry_hash = sha256_file(entry_path)
    manifest = {
        "schema_version": "1.0",
        "source_id": args.source_id,
        "country_iso3": args.country.upper(),
        "facility_type": args.station_type.upper(),
        "status": "downloaded_unparsed",
        "retrieved_at_utc": utc_now(),
        "entry_url": sanitize_url(args.entry_url),
        "data_url": sanitize_url(args.data_url),
        "region_group": args.region_group,
        "raw_files": [repo_rel(entry_path), repo_rel(output_file)],
        "raw_sha256": {
            repo_rel(entry_path): entry_hash,
            repo_rel(output_file): output_hash,
        },
        "raw_size_bytes": {
            repo_rel(entry_path): entry_path.stat().st_size,
            repo_rel(output_file): output_file.stat().st_size,
        },
        "expected_magic": args.expected_magic,
        "status_note": args.status_note,
        "accepted_coordinate_rows": 0,
        "positive_source_inventory_eligible": False,
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(manifest_path, manifest)
    qa = {
        "schema_version": "1.0",
        "task_id": run_dir.name,
        "stage": "official_file_snapshot",
        "country_code": args.country.upper(),
        "region_group": args.region_group,
        "station_type": args.station_type.upper(),
        "created_at_utc": utc_now(),
        "input_files": [],
        "output_files": [
            repo_rel(entry_path),
            repo_rel(output_file),
            repo_rel(manifest_path),
        ],
        "input_row_count": 0,
        "output_row_count": 0,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 1 if args.status_note else 0,
        "error_count": 0,
        "notes": [args.status_note] if args.status_note else [],
        "raw_file_sha256": output_hash,
        "raw_file_size_bytes": output_file.stat().st_size,
        "accepted_coordinate_rows": 0,
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(qa_path, qa)
    progress.update(
        {
            "status": "completed",
            "updated_at_utc": utc_now(),
            "processed_items": 2,
            "success_count": 2,
            "last_processed_id": "data_file",
            "checkpoint_files": [],
            "output_files": qa["output_files"] + [repo_rel(qa_path)],
            "message": "Official file snapshot completed; parsing remains separate.",
        }
    )
    atomic_write_json(progress_path, progress)
    print(json.dumps(qa, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
