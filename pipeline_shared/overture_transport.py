"""Build and safely import exact multi-region Overture acquisition transports."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import subprocess
import tarfile
import time
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import httpx

from pipeline_shared.station_acquisition.io_utils import atomic_write_json


REPO_ROOT = Path(__file__).resolve().parents[1]


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT).as_posix()


def sha256_file(
    path: Path,
    *,
    heartbeat: Optional[Callable[[], None]] = None,
    heartbeat_interval_sec: float = 20.0,
) -> str:
    digest = hashlib.sha256()
    last_heartbeat = time.monotonic()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
            if (
                heartbeat is not None
                and time.monotonic() - last_heartbeat
                >= heartbeat_interval_sec
            ):
                heartbeat()
                last_heartbeat = time.monotonic()
    return digest.hexdigest()


def safe_rel_path(value: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if path.is_absolute() or not path.parts or ".." in path.parts:
        raise ValueError("Unsafe repository-relative path: {}".format(value))
    if path.as_posix() != value.replace("\\", "/"):
        raise ValueError("Non-canonical repository-relative path: {}".format(value))
    return path


def parse_region_run(value: str) -> Tuple[str, str]:
    if "=" not in value:
        raise argparse.ArgumentTypeError("Expected REGION=RUN_ID")
    region, run_id = value.split("=", 1)
    if not region or not run_id or "/" in region or "\\" in region:
        raise argparse.ArgumentTypeError("Invalid REGION=RUN_ID: {}".format(value))
    return region, run_id


def read_json(path: Path) -> Dict[str, Any]:
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(payload, dict):
        raise ValueError("Expected JSON object: {}".format(path))
    return payload


def read_counts(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        rows = list(reader)
    required = {
        "country_iso3",
        "facility_type",
        "source_id",
        "status",
        "accepted_coordinate_rows",
    }
    fields = set(reader.fieldnames or [])
    if not required.issubset(fields):
        raise ValueError(
            "Counts table missing fields {}: {}".format(
                sorted(required - fields), path
            )
        )
    return rows


def canonical_table(region: str, row: Mapping[str, str]) -> Path:
    iso3 = row["country_iso3"].upper()
    facility_type = row["facility_type"].upper()
    return (
        REPO_ROOT
        / region
        / iso3
        / facility_type
        / "Stations"
        / "stations_{}_{}_overture_places_standardized.csv".format(
            iso3.lower(), facility_type.lower()
        )
    )


def csv_row_count(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        try:
            next(reader)
        except StopIteration:
            return 0
        return sum(1 for _ in reader)


def update_progress(
    progress_path: Path,
    progress: Dict[str, Any],
    started: float,
    processed: int,
    total: int,
    last_id: str,
    message: str,
) -> None:
    elapsed = time.monotonic() - started
    progress.update(
        {
            "updated_at_utc": utc_now(),
            "processed_items": processed,
            "last_processed_id": last_id,
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": round(
                processed * 60 / max(elapsed, 0.001), 3
            ),
            "estimated_remaining_sec": (
                round((total - processed) * elapsed / processed, 3)
                if processed
                else None
            ),
            "message": message,
        }
    )
    atomic_write_json(progress_path, progress)


def initial_progress(
    task_id: str,
    stage: str,
    total: int,
    inputs: Sequence[str],
    exec_plan_path: str,
) -> Dict[str, Any]:
    now = utc_now()
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": stage,
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "PTR_EV",
        "status": "running",
        "started_at_utc": now,
        "updated_at_utc": now,
        "input_files": list(inputs),
        "output_files": [],
        "total_items": total,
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
        "message": "Overture transport stage started.",
        "exec_plan_path": exec_plan_path,
    }


def collect_region(
    region: str, run_id: str
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    run_dir = REPO_ROOT / region / "StationAcquisition" / "runs" / run_id
    if not run_dir.is_dir():
        raise FileNotFoundError(run_dir)
    progress = read_json(run_dir / "acquisition.progress.json")
    qa = read_json(run_dir / "acquisition.qa.json")
    audit = read_json(run_dir / "manifest_audit.json")
    if progress.get("status") != "completed":
        raise ValueError("Run progress is not completed: {}".format(run_dir))
    if int(qa.get("error_count") or 0) != 0:
        raise ValueError("Run QA contains errors: {}".format(run_dir))
    if int(audit.get("error_count") or 0) != 0:
        raise ValueError("Manifest audit contains errors: {}".format(run_dir))

    counts_path = run_dir / "counts_by_country_source.csv"
    rows = read_counts(counts_path)
    manifest_count = len(list(run_dir.rglob("source_manifest.json")))
    if manifest_count != len(rows) or int(audit.get("manifest_count") or -1) != len(
        rows
    ):
        raise ValueError(
            "Manifest/count mismatch for {}: rows={}, manifests={}, audit={}".format(
                run_dir, len(rows), manifest_count, audit.get("manifest_count")
            )
        )

    files: List[Dict[str, Any]] = []
    for path in sorted(p for p in run_dir.rglob("*") if p.is_file()):
        files.append({"path": repo_rel(path), "role": "run_evidence"})

    accepted_sum = 0
    positive = 0
    zero = 0
    for row in rows:
        if row["source_id"] != "overture_places":
            raise ValueError("Unexpected source in {}".format(counts_path))
        accepted = int(row["accepted_coordinate_rows"])
        target = canonical_table(region, row)
        if accepted > 0:
            positive += 1
            accepted_sum += accepted
            if not target.is_file():
                raise FileNotFoundError(target)
            actual_rows = csv_row_count(target)
            if actual_rows != accepted:
                raise ValueError(
                    "Canonical row mismatch {}: expected {}, actual {}".format(
                        target, accepted, actual_rows
                    )
                )
            files.append({"path": repo_rel(target), "role": "canonical_table"})
        else:
            zero += 1
            if target.exists():
                raise ValueError(
                    "Zero-accepted task has unexpected canonical table: {}".format(
                        target
                    )
                )

    return files, {
        "region_group": region,
        "run_id": run_id,
        "task_count": len(rows),
        "manifest_count": manifest_count,
        "positive_task_count": positive,
        "zero_task_count": zero,
        "accepted_coordinate_rows": accepted_sum,
    }


def collect_osm_region(
    region: str,
    run_id: str,
    *,
    allow_partial_run: bool = False,
    heartbeat: Optional[Callable[[str], None]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    run_dir = REPO_ROOT / region / "StationAcquisition" / "runs" / run_id
    if not run_dir.is_dir():
        raise FileNotFoundError(run_dir)
    progress = read_json(run_dir / "acquisition.progress.json")
    qa = read_json(run_dir / "acquisition.qa.json")
    audit = read_json(run_dir / "manifest_audit.json")
    progress_status = str(progress.get("status") or "")
    qa_error_count = int(qa.get("error_count") or 0)
    if progress_status != "completed" or qa_error_count:
        if not allow_partial_run or progress_status != "failed":
            raise ValueError("OSM run is not cleanly completed: {}".format(run_dir))
    if int(audit.get("error_count") or 0) != 0:
        raise ValueError("Manifest audit contains errors: {}".format(run_dir))
    manifests = sorted(run_dir.rglob("source_manifest.json"))
    if len(manifests) != int(audit.get("manifest_count") or -1):
        raise ValueError(
            "OSM manifest/audit mismatch for {}: files={}, audit={}".format(
                run_dir, len(manifests), audit.get("manifest_count")
            )
        )
    counts_path = run_dir / "counts_by_country_source.csv"
    with counts_path.open("r", encoding="utf-8-sig", newline="") as handle:
        count_rows = list(csv.DictReader(handle))
    failed_rows = [
        row
        for row in count_rows
        if str(row.get("error") or "")
        or not str(row.get("pbf_path") or "")
    ]
    successful_rows = [row for row in count_rows if row not in failed_rows]
    if progress_status == "completed":
        if failed_rows or qa_error_count:
            raise ValueError("Completed OSM run has failed count rows")
    else:
        progress_failures = int(progress.get("failure_count") or 0)
        if not (
            qa_error_count
            == progress_failures
            == len(failed_rows)
            and len(failed_rows) > 0
        ):
            raise ValueError(
                "Partial OSM run failure counts do not reconcile: {}".format(
                    run_dir
                )
            )
    if len(manifests) != len(successful_rows) * 4:
        raise ValueError(
            "OSM successful-country/manifest mismatch for {}: successful={}, "
            "manifests={}".format(run_dir, len(successful_rows), len(manifests))
        )

    files: List[Dict[str, Any]] = [
        {"path": repo_rel(path), "role": "run_evidence"}
        for path in sorted(p for p in run_dir.rglob("*") if p.is_file())
    ]
    accepted_sum = 0
    positive = 0
    zero = 0
    countries = set()
    raw_paths: Dict[str, Dict[str, str]] = {}
    for manifest_path in manifests:
        manifest = read_json(manifest_path)
        if manifest.get("source_id") != "osm_geofabrik":
            raise ValueError("Unexpected source in {}".format(manifest_path))
        iso3 = str(manifest["country_iso3"]).upper()
        facility_type = str(manifest["facility_type"]).upper()
        countries.add(iso3)
        accepted = int(manifest.get("accepted_coordinate_rows") or 0)
        target = (
            REPO_ROOT
            / region
            / iso3
            / facility_type
            / "Stations"
            / "stations_{}_{}_osm_geofabrik_standardized.csv".format(
                iso3.lower(), facility_type.lower()
            )
        )
        if accepted > 0:
            positive += 1
            accepted_sum += accepted
            if not target.is_file() or csv_row_count(target) != accepted:
                raise ValueError(
                    "OSM canonical table missing/count mismatch: {}".format(target)
                )
            files.append({"path": repo_rel(target), "role": "canonical_table"})
        else:
            zero += 1
            if target.exists():
                raise ValueError(
                    "Zero-accepted OSM task has unexpected table: {}".format(target)
                )
        declared_hashes = manifest.get("raw_sha256") or {}
        raw_values = list(manifest.get("raw_files") or [])
        download_urls = list(manifest.get("resolved_download_urls") or [])
        if not download_urls and manifest.get("resolved_download_url"):
            download_urls = [str(manifest["resolved_download_url"])]
        if len(download_urls) == 1 and len(raw_values) > 1:
            download_urls *= len(raw_values)
        if len(download_urls) != len(raw_values):
            raise ValueError(
                "OSM raw/download URL mismatch in {}".format(manifest_path)
            )
        for raw_value, source_url in zip(raw_values, download_urls):
            raw_rel = safe_rel_path(str(raw_value)).as_posix()
            declared = str(declared_hashes.get(raw_value) or "").lower()
            if len(declared) != 64:
                raise ValueError(
                    "Missing declared OSM raw hash in {}".format(manifest_path)
                )
            declaration = {"sha256": declared, "source_url": str(source_url)}
            if raw_rel in raw_paths and raw_paths[raw_rel] != declaration:
                raise ValueError(
                    "Conflicting OSM raw hash/URL: {}".format(raw_rel)
                )
            raw_paths[raw_rel] = declaration
    for raw_rel, declaration in sorted(raw_paths.items()):
        raw = (REPO_ROOT / Path(*PurePosixPath(raw_rel).parts)).resolve()
        if not raw.is_file() or sha256_file(
            raw,
            heartbeat=(
                lambda raw_rel=raw_rel: heartbeat(
                    "Hash-validating OSM raw {}.".format(raw_rel)
                )
                if heartbeat is not None
                else None
            ),
        ) != declaration["sha256"]:
            raise ValueError("OSM raw file missing/hash mismatch: {}".format(raw_rel))
        files.append(
            {
                "path": raw_rel,
                "role": "source_raw",
                "source_url": declaration["source_url"],
            }
        )
    return files, {
        "region_group": region,
        "run_id": run_id,
        "task_count": len(manifests),
        "manifest_count": len(manifests),
        "country_count": len(countries),
        "positive_task_count": positive,
        "zero_task_count": zero,
        "accepted_coordinate_rows": accepted_sum,
        "raw_file_count": len(raw_paths),
        "run_status": progress_status,
        "run_error_count": qa_error_count,
        "failed_country_count": len(failed_rows),
    }


def build_inventory(args: argparse.Namespace) -> int:
    output = (REPO_ROOT / args.output).resolve()
    member_list = (REPO_ROOT / args.member_list).resolve()
    progress_path = (REPO_ROOT / args.progress_json).resolve()
    qa_path = (REPO_ROOT / args.qa_json).resolve()
    for path in (output, member_list, progress_path, qa_path):
        if path.exists() and not args.overwrite:
            raise FileExistsError(path)
        path.parent.mkdir(parents=True, exist_ok=True)

    region_runs = [parse_region_run(value) for value in args.region_run]
    progress = initial_progress(
        args.transfer_id,
        "overture_transport_inventory",
        len(region_runs),
        [
            "{}/StationAcquisition/runs/{}".format(region, run_id)
            for region, run_id in region_runs
        ],
        args.exec_plan_path,
    )
    atomic_write_json(progress_path, progress)
    started = time.monotonic()
    try:
        pending: List[Dict[str, Any]] = []
        run_summaries: List[Dict[str, Any]] = []
        for index, (region, run_id) in enumerate(region_runs, start=1):
            def collection_heartbeat(message: str) -> None:
                update_progress(
                    progress_path,
                    progress,
                    started,
                    index - 1,
                    len(region_runs),
                    "{}={}".format(region, run_id),
                    message,
                )

            if args.source_mode == "overture":
                files, summary = collect_region(region, run_id)
            else:
                files, summary = collect_osm_region(
                    region,
                    run_id,
                    allow_partial_run=args.allow_partial_run,
                    heartbeat=collection_heartbeat,
                )
            pending.extend(files)
            run_summaries.append(summary)
            update_progress(
                progress_path,
                progress,
                started,
                index,
                len(region_runs),
                "{}={}".format(region, run_id),
                "Validated region run {}/{}.".format(index, len(region_runs)),
            )

        unique_pending: Dict[str, Dict[str, Any]] = {}
        for item in pending:
            existing = unique_pending.get(item["path"])
            if existing and existing["role"] != item["role"]:
                raise ValueError(
                    "Conflicting transport roles for {}: {} / {}".format(
                        item["path"], existing["role"], item["role"]
                    )
                )
            unique_pending[item["path"]] = item
        pending = list(unique_pending.values())

        last_flush = time.monotonic()
        files: List[Dict[str, Any]] = []
        total_files = len(pending)
        progress["total_items"] = total_files
        progress["processed_items"] = 0
        for index, item in enumerate(
            sorted(pending, key=lambda value: value["path"]), start=1
        ):
            rel = safe_rel_path(item["path"]).as_posix()
            path = (REPO_ROOT / Path(*PurePosixPath(rel).parts)).resolve()
            if not path.is_file():
                raise FileNotFoundError(path)
            inventory_item = {
                "path": rel,
                "role": item["role"],
                "size": path.stat().st_size,
                "sha256": sha256_file(
                    path,
                    heartbeat=lambda rel=rel, index=index: update_progress(
                        progress_path,
                        progress,
                        started,
                        index - 1,
                        total_files,
                        rel,
                        "Hashing transport member {}/{}.".format(
                            index, total_files
                        ),
                    ),
                ),
            }
            if item.get("source_url"):
                inventory_item["source_url"] = str(item["source_url"])
            files.append(inventory_item)
            if index % 100 == 0 or time.monotonic() - last_flush >= 30:
                update_progress(
                    progress_path,
                    progress,
                    started,
                    index,
                    total_files,
                    rel,
                    "Hashed transport member {}/{}.".format(index, total_files),
                )
                last_flush = time.monotonic()

        inventory = {
            "schema_version": "1.0",
            "transfer_id": args.transfer_id,
            "created_at_utc": utc_now(),
            "exec_plan_path": args.exec_plan_path,
            "region_runs": run_summaries,
            "file_count": len(files),
            "total_bytes": sum(int(item["size"]) for item in files),
            "files": files,
        }
        atomic_write_json(output, inventory)
        member_list.write_text(
            "".join(item["path"] + "\n" for item in files), encoding="utf-8"
        )
        qa = {
            "schema_version": "1.0",
            "task_id": args.transfer_id,
            "stage": "overture_transport_inventory",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "PTR_EV",
            "created_at_utc": utc_now(),
            "input_files": progress["input_files"],
            "output_files": [repo_rel(output), repo_rel(member_list)],
            "input_row_count": len(region_runs),
            "output_row_count": len(files),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "transport_file_count": len(files),
            "transport_total_bytes": inventory["total_bytes"],
            "region_run_count": len(region_runs),
            "canonical_table_count": sum(
                item["role"] == "canonical_table" for item in files
            ),
            "run_evidence_file_count": sum(
                item["role"] == "run_evidence" for item in files
            ),
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(qa_path, qa)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": len(files),
                "success_count": len(files),
                "output_files": [
                    repo_rel(output),
                    repo_rel(member_list),
                    repo_rel(qa_path),
                ],
                "elapsed_sec": round(time.monotonic() - started, 3),
                "estimated_remaining_sec": 0,
                "message": "Overture transport inventory completed.",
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
                "failure_count": 1,
                "elapsed_sec": round(time.monotonic() - started, 3),
                "errors_tail": [{"error": str(exc)[:1000]}],
                "message": "Overture transport inventory failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


def archive_members(archive: Path) -> List[tarfile.TarInfo]:
    with tarfile.open(archive, "r:*") as handle:
        members = handle.getmembers()
    for member in members:
        rel = safe_rel_path(member.name).as_posix()
        if rel != member.name or not member.isfile():
            raise ValueError(
                "Archive must contain canonical regular-file members only: {}".format(
                    member.name
                )
            )
    return members


def selected_inventory_files(
    inventory: Mapping[str, Any], include_roles: Sequence[str]
) -> List[Dict[str, Any]]:
    files = inventory.get("files") or []
    if not isinstance(files, list) or not files:
        raise ValueError("Transport inventory has no files")
    roles = set(include_roles)
    if not roles:
        return [dict(item) for item in files]
    selected = [dict(item) for item in files if str(item.get("role")) in roles]
    if not selected:
        raise ValueError("No inventory files matched requested roles")
    return selected


def create_archive(args: argparse.Namespace) -> int:
    inventory_path = (REPO_ROOT / args.inventory).resolve()
    archive = (REPO_ROOT / args.archive).resolve()
    progress_path = (REPO_ROOT / args.progress_json).resolve()
    qa_path = (REPO_ROOT / args.qa_json).resolve()
    part = archive.with_suffix(archive.suffix + ".part")
    for path in (archive, part, progress_path, qa_path):
        if path.exists():
            raise FileExistsError(path)
        path.parent.mkdir(parents=True, exist_ok=True)
    inventory = read_json(inventory_path)
    files = selected_inventory_files(inventory, args.include_role)
    expected_paths = [safe_rel_path(str(item["path"])).as_posix() for item in files]
    if len(expected_paths) != len(set(expected_paths)):
        raise ValueError("Transport inventory has duplicate paths")
    progress = initial_progress(
        args.transfer_id,
        "overture_transport_archive",
        len(files),
        [repo_rel(inventory_path)],
        args.exec_plan_path,
    )
    progress["checkpoint_files"] = [repo_rel(part)]
    atomic_write_json(progress_path, progress)
    started = time.monotonic()
    last_flush = time.monotonic()
    try:
        with tarfile.open(part, "w:gz", compresslevel=args.compresslevel) as handle:
            for index, item in enumerate(files, start=1):
                rel = safe_rel_path(str(item["path"])).as_posix()
                source = (REPO_ROOT / Path(*PurePosixPath(rel).parts)).resolve()
                if (
                    not source.is_file()
                    or source.stat().st_size != int(item["size"])
                    or sha256_file(source) != str(item["sha256"]).lower()
                ):
                    raise ValueError(
                        "Source changed after inventory creation: {}".format(rel)
                    )
                handle.add(source, arcname=rel, recursive=False)
                if index % 25 == 0 or time.monotonic() - last_flush >= 30:
                    update_progress(
                        progress_path,
                        progress,
                        started,
                        index,
                        len(files),
                        rel,
                        "Archived member {}/{}.".format(index, len(files)),
                    )
                    progress["checkpoint_files"] = [repo_rel(part)]
                    atomic_write_json(progress_path, progress)
                    last_flush = time.monotonic()
        os.replace(part, archive)
        members = archive_members(archive)
        names = [member.name for member in members]
        if names != expected_paths:
            raise ValueError("Archive member order/set differs from inventory")
        archive_hash = sha256_file(archive)
        qa = {
            "schema_version": "1.0",
            "task_id": args.transfer_id,
            "stage": "overture_transport_archive",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "PTR_EV",
            "created_at_utc": utc_now(),
            "input_files": [repo_rel(inventory_path)],
            "output_files": [repo_rel(archive)],
            "input_row_count": len(files),
            "output_row_count": len(members),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "archive_size": archive.stat().st_size,
            "archive_sha256": archive_hash,
            "transport_file_count": len(files),
            "included_roles": sorted(
                set(str(item.get("role")) for item in files)
            ),
            "omitted_file_count": int(inventory.get("file_count") or len(files))
            - len(files),
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(qa_path, qa)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": len(files),
                "success_count": len(files),
                "output_files": [repo_rel(archive), repo_rel(qa_path)],
                "elapsed_sec": round(time.monotonic() - started, 3),
                "estimated_remaining_sec": 0,
                "checkpoint_files": [],
                "message": "Overture transport archive completed.",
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
                "failure_count": 1,
                "elapsed_sec": round(time.monotonic() - started, 3),
                "errors_tail": [{"error": str(exc)[:1000]}],
                "message": "Overture transport archive failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


def import_archive(args: argparse.Namespace) -> int:
    inventory_path = (REPO_ROOT / args.inventory).resolve()
    archive = (REPO_ROOT / args.archive).resolve()
    run_dir = (REPO_ROOT / args.run_dir).resolve()
    progress_path = run_dir / "import.progress.json"
    qa_path = run_dir / "import.qa.json"
    if run_dir.exists() and any(run_dir.iterdir()):
        raise FileExistsError("Import run directory is not empty: {}".format(run_dir))
    run_dir.mkdir(parents=True, exist_ok=True)
    inventory = read_json(inventory_path)
    files = selected_inventory_files(inventory, args.include_role)
    expected: Dict[str, Dict[str, Any]] = {}
    for item in files:
        rel = safe_rel_path(str(item["path"])).as_posix()
        if rel in expected:
            raise ValueError("Duplicate inventory path: {}".format(rel))
        expected[rel] = dict(item)
    if args.archive_sha256 and sha256_file(archive) != args.archive_sha256.lower():
        raise ValueError("Transport archive SHA-256 mismatch")
    members = archive_members(archive)
    member_names = [member.name for member in members]
    if set(member_names) != set(expected) or len(member_names) != len(expected):
        raise ValueError("Archive member set does not equal inventory file set")

    staging = run_dir / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    progress = initial_progress(
        args.transfer_id,
        "overture_transport_import",
        len(files),
        [repo_rel(inventory_path), repo_rel(archive)],
        args.exec_plan_path,
    )
    atomic_write_json(progress_path, progress)
    started = time.monotonic()
    try:
        existing_hash_matches = 0
        for rel, item in expected.items():
            target = (REPO_ROOT / Path(*PurePosixPath(rel).parts)).resolve()
            if target.exists():
                if (
                    args.resume_existing_hash
                    and target.is_file()
                    and target.stat().st_size == int(item["size"])
                    and sha256_file(target) == str(item["sha256"]).lower()
                ):
                    existing_hash_matches += 1
                    continue
                raise FileExistsError(
                    "Protected transport target already exists: {}".format(target)
                )

        processed = 0
        last_flush = time.monotonic()
        with tarfile.open(archive, "r:*") as handle:
            for member in members:
                rel = member.name
                item = expected[rel]
                target = (REPO_ROOT / Path(*PurePosixPath(rel).parts)).resolve()
                if target.exists():
                    processed += 1
                    continue
                staged = staging / Path(*PurePosixPath(rel).parts)
                staged.parent.mkdir(parents=True, exist_ok=True)
                source = handle.extractfile(member)
                if source is None:
                    raise ValueError("Cannot read archive member: {}".format(rel))
                digest = hashlib.sha256()
                size = 0
                with staged.open("wb") as destination:
                    while True:
                        block = source.read(1024 * 1024)
                        if not block:
                            break
                        destination.write(block)
                        digest.update(block)
                        size += len(block)
                if size != int(item["size"]) or digest.hexdigest() != str(
                    item["sha256"]
                ).lower():
                    raise ValueError(
                        "Staged member validation failed: {}".format(rel)
                    )
                processed += 1
                if processed % 100 == 0 or time.monotonic() - last_flush >= 30:
                    update_progress(
                        progress_path,
                        progress,
                        started,
                        processed,
                        len(files),
                        rel,
                        "Validated staged member {}/{}.".format(
                            processed, len(files)
                        ),
                    )
                    last_flush = time.monotonic()

        promoted = 0
        for rel, item in expected.items():
            target = (REPO_ROOT / Path(*PurePosixPath(rel).parts)).resolve()
            if target.exists():
                continue
            staged = staging / Path(*PurePosixPath(rel).parts)
            if not staged.is_file():
                raise FileNotFoundError(staged)
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(staged, target)
            promoted += 1
        shutil.rmtree(staging)

        validation_errors: List[str] = []
        for rel, item in expected.items():
            target = (REPO_ROOT / Path(*PurePosixPath(rel).parts)).resolve()
            if (
                not target.is_file()
                or target.stat().st_size != int(item["size"])
                or sha256_file(target) != str(item["sha256"]).lower()
            ):
                validation_errors.append(rel)
        if validation_errors:
            raise ValueError(
                "Post-import validation failed: {}".format(validation_errors[:20])
            )

        qa = {
            "schema_version": "1.0",
            "task_id": args.transfer_id,
            "stage": "overture_transport_import",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "PTR_EV",
            "created_at_utc": utc_now(),
            "input_files": [repo_rel(inventory_path), repo_rel(archive)],
            "output_files": list(expected),
            "input_row_count": len(files),
            "output_row_count": len(files),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "archive_sha256": sha256_file(archive),
            "transport_file_count": len(files),
            "promoted_file_count": promoted,
            "existing_hash_match_count": existing_hash_matches,
            "post_import_validation_error_count": len(validation_errors),
            "included_roles": sorted(
                set(str(item.get("role")) for item in files)
            ),
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(qa_path, qa)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": len(files),
                "success_count": promoted,
                "skipped_count": existing_hash_matches,
                "output_files": [repo_rel(qa_path)] + list(expected),
                "elapsed_sec": round(time.monotonic() - started, 3),
                "estimated_remaining_sec": 0,
                "message": "Overture transport import completed.",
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
                "failure_count": 1,
                "elapsed_sec": round(time.monotonic() - started, 3),
                "errors_tail": [{"error": str(exc)[:1000]}],
                "message": "Overture transport import failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


def download_archive(args: argparse.Namespace) -> int:
    destination = (REPO_ROOT / args.destination).resolve()
    run_dir = (REPO_ROOT / args.run_dir).resolve()
    progress_path = run_dir / "download.progress.json"
    qa_path = run_dir / "download.qa.json"
    part = destination.with_suffix(destination.suffix + ".part")
    identity_file = args.identity_file.resolve()
    if not identity_file.is_file():
        raise FileNotFoundError(identity_file)
    if destination.exists() or part.exists():
        raise FileExistsError(
            "Transport destination/checkpoint already exists: {}".format(destination)
        )
    if run_dir.exists() and any(run_dir.iterdir()):
        raise FileExistsError("Download run directory is not empty: {}".format(run_dir))
    run_dir.mkdir(parents=True, exist_ok=True)
    destination.parent.mkdir(parents=True, exist_ok=True)
    progress = initial_progress(
        args.transfer_id,
        "overture_transport_download",
        int(args.expected_size),
        [args.remote_path],
        args.exec_plan_path,
    )
    progress["processed_items"] = 0
    atomic_write_json(progress_path, progress)
    started = time.monotonic()
    try:
        remote_path = safe_rel_path(args.remote_path).as_posix()
        remote = "{}:{}/{}".format(
            args.remote_host,
            args.remote_repo_root.rstrip("/"),
            remote_path,
        )
        process = subprocess.Popen(
            [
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
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        while process.poll() is None:
            size = part.stat().st_size if part.exists() else 0
            update_progress(
                progress_path,
                progress,
                started,
                size,
                int(args.expected_size),
                remote_path,
                "Downloading Overture transport archive ({} / {} bytes).".format(
                    size, args.expected_size
                ),
            )
            progress["checkpoint_files"] = [repo_rel(part)] if part.exists() else []
            atomic_write_json(progress_path, progress)
            time.sleep(10)
        if process.returncode != 0:
            raise RuntimeError(
                "scp failed with exit code {}".format(process.returncode)
            )
        if part.stat().st_size != int(args.expected_size):
            raise ValueError("Downloaded archive size mismatch")
        actual_hash = sha256_file(
            part,
            heartbeat=lambda: update_progress(
                progress_path,
                progress,
                started,
                int(args.expected_size),
                int(args.expected_size),
                remote_path,
                "Hash-validating downloaded transport archive.",
            ),
        )
        if actual_hash != args.expected_sha256.lower():
            raise ValueError("Downloaded archive SHA-256 mismatch")
        os.replace(part, destination)
        qa = {
            "schema_version": "1.0",
            "task_id": args.transfer_id,
            "stage": "overture_transport_download",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "PTR_EV",
            "created_at_utc": utc_now(),
            "input_files": [remote_path],
            "output_files": [repo_rel(destination)],
            "input_row_count": 1,
            "output_row_count": 1,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "archive_size": destination.stat().st_size,
            "archive_sha256": actual_hash,
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(qa_path, qa)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": int(args.expected_size),
                "success_count": 1,
                "output_files": [repo_rel(destination), repo_rel(qa_path)],
                "elapsed_sec": round(time.monotonic() - started, 3),
                "estimated_remaining_sec": 0,
                "checkpoint_files": [],
                "message": "Overture transport archive download completed.",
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
                "failure_count": 1,
                "elapsed_sec": round(time.monotonic() - started, 3),
                "errors_tail": [{"error": str(exc)[:1000]}],
                "message": "Overture transport archive download failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


def download_source_raws(args: argparse.Namespace) -> int:
    inventory_path = (REPO_ROOT / args.inventory).resolve()
    run_dir = (REPO_ROOT / args.run_dir).resolve()
    progress_path = run_dir / "raw_download.progress.json"
    qa_path = run_dir / "raw_download.qa.json"
    if run_dir.exists() and any(run_dir.iterdir()):
        raise FileExistsError(
            "Raw download run directory is not empty: {}".format(run_dir)
        )
    run_dir.mkdir(parents=True, exist_ok=True)
    inventory = read_json(inventory_path)
    raw_files = selected_inventory_files(inventory, ["source_raw"])
    requested_paths = [
        safe_rel_path(value).as_posix()
        for value in getattr(args, "source_path", [])
    ]
    if len(requested_paths) != len(set(requested_paths)):
        raise ValueError("Duplicate --source-path values are not allowed")
    if requested_paths:
        available = {str(item["path"]) for item in raw_files}
        unknown = sorted(set(requested_paths) - available)
        if unknown:
            raise ValueError(
                "Requested source raw path is absent from inventory: {}".format(
                    unknown
                )
            )
        requested_set = set(requested_paths)
        raw_files = [
            item for item in raw_files if str(item["path"]) in requested_set
        ]
    for item in raw_files:
        if not str(item.get("source_url") or "").startswith(
            ("https://", "http://")
        ):
            raise ValueError(
                "Source raw item has no public HTTP URL: {}".format(item["path"])
            )
    progress = initial_progress(
        args.transfer_id,
        "source_raw_direct_download",
        len(raw_files),
        [repo_rel(inventory_path)],
        args.exec_plan_path,
    )
    atomic_write_json(progress_path, progress)
    started = time.monotonic()
    downloaded_count = 0
    reused_count = 0
    try:
        for index, item in enumerate(raw_files, start=1):
            rel = safe_rel_path(str(item["path"])).as_posix()
            target = (REPO_ROOT / Path(*PurePosixPath(rel).parts)).resolve()
            part = target.with_suffix(target.suffix + ".part")
            expected_size = int(item["size"])
            expected_hash = str(item["sha256"]).lower()

            def hash_heartbeat(message: str) -> None:
                update_progress(
                    progress_path,
                    progress,
                    started,
                    index - 1,
                    len(raw_files),
                    rel,
                    message,
                )

            if target.exists():
                if (
                    target.is_file()
                    and target.stat().st_size == expected_size
                    and sha256_file(
                        target,
                        heartbeat=lambda: hash_heartbeat(
                            "Hash-validating existing source raw file."
                        ),
                    )
                    == expected_hash
                ):
                    reused_count += 1
                    progress["skipped_count"] = reused_count
                    update_progress(
                        progress_path,
                        progress,
                        started,
                        index,
                        len(raw_files),
                        rel,
                        "Reused hash-matching source raw file.",
                    )
                    continue
                raise FileExistsError(
                    "Existing source raw target does not match inventory: {}".format(
                        target
                    )
                )
            target.parent.mkdir(parents=True, exist_ok=True)
            if part.exists() and part.stat().st_size > expected_size:
                raise ValueError(
                    "Source raw checkpoint exceeds expected size: {}".format(part)
                )
            completed = False
            if part.exists() and part.stat().st_size == expected_size:
                if sha256_file(
                    part,
                    heartbeat=lambda: hash_heartbeat(
                        "Hash-validating complete source raw checkpoint."
                    ),
                ) != expected_hash:
                    raise ValueError(
                        "Complete source raw checkpoint has wrong hash: {}".format(
                            part
                        )
                    )
                with part.open("rb") as probe:
                    header = probe.read(256)
                if header.find(b"OSMHeader") < 0:
                    raise ValueError(
                        "Complete source raw checkpoint is not an OSM PBF: {}".format(
                            part
                        )
                    )
                os.replace(part, target)
                completed = True
                downloaded_count += 1
            for attempt in range(1, args.max_attempts + 1):
                if completed:
                    break
                offset = part.stat().st_size if part.exists() else 0
                headers = {"Range": "bytes={}-".format(offset)} if offset else {}
                try:
                    with httpx.Client(
                        timeout=httpx.Timeout(300.0),
                        follow_redirects=True,
                        headers={
                            "User-Agent": "AAACDEIM-source-raw-recovery/1.0"
                        },
                    ) as client:
                        with client.stream(
                            "GET", str(item["source_url"]), headers=headers
                        ) as response:
                            response.raise_for_status()
                            response_headers = getattr(response, "headers", {})
                            content_range = str(
                                response_headers.get("content-range", "")
                            )
                            response_total = None
                            if "/" in content_range:
                                total_text = content_range.rsplit("/", 1)[1]
                                if total_text.isdigit():
                                    response_total = int(total_text)
                            if (
                                response_total is None
                                and response.status_code == 200
                            ):
                                length_text = str(
                                    response_headers.get("content-length", "")
                                )
                                if length_text.isdigit():
                                    response_total = int(length_text)
                            if (
                                response_total is not None
                                and response_total != expected_size
                            ):
                                raise ValueError(
                                    "Publisher source raw snapshot changed since "
                                    "inventory: {} (expected {}, current {})".format(
                                        rel, expected_size, response_total
                                    )
                                )
                            if offset and response.status_code != 206:
                                offset = 0
                            mode = (
                                "ab"
                                if offset and response.status_code == 206
                                else "wb"
                            )
                            last_flush = time.monotonic()
                            with part.open(mode) as handle:
                                for block in response.iter_bytes(1024 * 1024):
                                    handle.write(block)
                                    if time.monotonic() - last_flush >= 20:
                                        progress["checkpoint_files"] = [
                                            repo_rel(part)
                                        ]
                                        update_progress(
                                            progress_path,
                                            progress,
                                            started,
                                            index - 1,
                                            len(raw_files),
                                            rel,
                                            (
                                                "Downloading source raw {}/{} "
                                                "(attempt {}, {} / {} bytes)."
                                            ).format(
                                                index,
                                                len(raw_files),
                                                attempt,
                                                part.stat().st_size,
                                                expected_size,
                                            ),
                                        )
                                        progress["checkpoint_files"] = [
                                            repo_rel(part)
                                        ]
                                        atomic_write_json(progress_path, progress)
                                        last_flush = time.monotonic()
                    if part.stat().st_size != expected_size:
                        raise ValueError(
                            "Downloaded source raw size mismatch: {}".format(rel)
                        )
                    if sha256_file(
                        part,
                        heartbeat=lambda: hash_heartbeat(
                            "Hash-validating downloaded source raw file."
                        ),
                    ) != expected_hash:
                        raise ValueError(
                            "Downloaded source raw hash mismatch: {}".format(rel)
                        )
                    with part.open("rb") as probe:
                        header = probe.read(256)
                    if header.find(b"OSMHeader") < 0:
                        raise ValueError(
                            "Downloaded source raw is not an OSM PBF: {}".format(rel)
                        )
                    os.replace(part, target)
                    completed = True
                    downloaded_count += 1
                    break
                except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                    status = (
                        exc.response.status_code
                        if isinstance(exc, httpx.HTTPStatusError)
                        else None
                    )
                    retryable = status is None or status in {
                        408,
                        425,
                        429,
                        500,
                        502,
                        503,
                        504,
                    }
                    if attempt >= args.max_attempts or not retryable:
                        raise
                    time.sleep(min(30, 2**attempt))
            if not completed:
                raise RuntimeError(
                    "Source raw download exhausted retries: {}".format(rel)
                )
            progress["checkpoint_files"] = []
            progress["success_count"] = downloaded_count
            update_progress(
                progress_path,
                progress,
                started,
                index,
                len(raw_files),
                rel,
                "Validated source raw file {}/{}.".format(index, len(raw_files)),
            )

        validation_errors = []
        for validation_index, item in enumerate(raw_files, start=1):
            rel = safe_rel_path(str(item["path"])).as_posix()
            target = (REPO_ROOT / Path(*PurePosixPath(rel).parts)).resolve()
            if (
                not target.is_file()
                or target.stat().st_size != int(item["size"])
                or sha256_file(
                    target,
                    heartbeat=lambda rel=rel, validation_index=validation_index: update_progress(
                        progress_path,
                        progress,
                        started,
                        len(raw_files),
                        len(raw_files),
                        rel,
                        "Post-validating source raw hash {}/{}.".format(
                            validation_index, len(raw_files)
                        ),
                    ),
                )
                != str(item["sha256"]).lower()
            ):
                validation_errors.append(rel)
        if validation_errors:
            raise ValueError(
                "Post-download source raw validation failed: {}".format(
                    validation_errors[:20]
                )
            )
        qa = {
            "schema_version": "1.0",
            "task_id": args.transfer_id,
            "stage": "source_raw_direct_download",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "PTR_EV_CNG_HYD",
            "created_at_utc": utc_now(),
            "input_files": [repo_rel(inventory_path)],
            "output_files": [str(item["path"]) for item in raw_files],
            "input_row_count": len(raw_files),
            "output_row_count": len(raw_files),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "downloaded_file_count": downloaded_count,
            "reused_hash_match_count": reused_count,
            "total_bytes": sum(int(item["size"]) for item in raw_files),
            "post_download_validation_error_count": len(validation_errors),
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(qa_path, qa)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": len(raw_files),
                "success_count": downloaded_count,
                "skipped_count": reused_count,
                "output_files": qa["output_files"] + [repo_rel(qa_path)],
                "elapsed_sec": round(time.monotonic() - started, 3),
                "estimated_remaining_sec": 0,
                "checkpoint_files": [],
                "message": "Source raw direct download completed.",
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
                "failure_count": 1,
                "elapsed_sec": round(time.monotonic() - started, 3),
                "errors_tail": [{"error": str(exc)[:1000]}],
                "message": "Source raw direct download failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)

    build = subparsers.add_parser("build-inventory")
    build.add_argument("--transfer-id", required=True)
    build.add_argument("--region-run", action="append", required=True)
    build.add_argument("--output", type=Path, required=True)
    build.add_argument("--member-list", type=Path, required=True)
    build.add_argument("--progress-json", type=Path, required=True)
    build.add_argument("--qa-json", type=Path, required=True)
    build.add_argument("--exec-plan-path", required=True)
    build.add_argument(
        "--source-mode", choices=("overture", "osm"), default="overture"
    )
    build.add_argument("--allow-partial-run", action="store_true")
    build.add_argument("--overwrite", action="store_true")

    import_parser = subparsers.add_parser("import-archive")
    import_parser.add_argument("--transfer-id", required=True)
    import_parser.add_argument("--inventory", type=Path, required=True)
    import_parser.add_argument("--archive", type=Path, required=True)
    import_parser.add_argument("--archive-sha256")
    import_parser.add_argument("--run-dir", type=Path, required=True)
    import_parser.add_argument("--exec-plan-path", required=True)
    import_parser.add_argument("--resume-existing-hash", action="store_true")
    import_parser.add_argument(
        "--include-role", action="append", default=[]
    )

    archive_parser = subparsers.add_parser("create-archive")
    archive_parser.add_argument("--transfer-id", required=True)
    archive_parser.add_argument("--inventory", type=Path, required=True)
    archive_parser.add_argument("--archive", type=Path, required=True)
    archive_parser.add_argument("--progress-json", type=Path, required=True)
    archive_parser.add_argument("--qa-json", type=Path, required=True)
    archive_parser.add_argument("--exec-plan-path", required=True)
    archive_parser.add_argument("--compresslevel", type=int, default=6)
    archive_parser.add_argument(
        "--include-role", action="append", default=[]
    )

    download_parser = subparsers.add_parser("download-archive")
    download_parser.add_argument("--transfer-id", required=True)
    download_parser.add_argument("--remote-host", required=True)
    download_parser.add_argument(
        "--remote-repo-root", default="/root/AAACDEIM"
    )
    download_parser.add_argument("--remote-path", required=True)
    download_parser.add_argument("--destination", type=Path, required=True)
    download_parser.add_argument("--expected-size", type=int, required=True)
    download_parser.add_argument("--expected-sha256", required=True)
    download_parser.add_argument("--identity-file", type=Path, required=True)
    download_parser.add_argument("--run-dir", type=Path, required=True)
    download_parser.add_argument("--exec-plan-path", required=True)

    raw_parser = subparsers.add_parser("download-source-raws")
    raw_parser.add_argument("--transfer-id", required=True)
    raw_parser.add_argument("--inventory", type=Path, required=True)
    raw_parser.add_argument("--run-dir", type=Path, required=True)
    raw_parser.add_argument("--exec-plan-path", required=True)
    raw_parser.add_argument("--max-attempts", type=int, default=5)
    raw_parser.add_argument(
        "--source-path",
        action="append",
        default=[],
        help=(
            "Limit direct downloads to exact source_raw inventory paths; "
            "repeat for multiple paths."
        ),
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.command == "build-inventory":
        return build_inventory(args)
    if args.command == "import-archive":
        return import_archive(args)
    if args.command == "create-archive":
        return create_archive(args)
    if args.command == "download-archive":
        return download_archive(args)
    if args.command == "download-source-raws":
        return download_source_raws(args)
    raise AssertionError(args.command)


if __name__ == "__main__":
    raise SystemExit(main())
