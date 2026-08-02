from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence, Tuple

import yaml

from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    schema_hash,
    sha256_file,
    utc_now,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGIONS = (
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
    "Sub-Saharan",
    "USSR_Mongolia",
)
DEFAULT_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
STATION_TYPES = ("PTR", "EV", "CNG", "HYD")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--regions", nargs="+", default=list(DEFAULT_REGIONS))
    parser.add_argument("--exec-plan-path", default=DEFAULT_PLAN)
    parser.add_argument("--skip-raw-hash", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def source_metadata(region: str) -> Dict[str, Dict[str, Any]]:
    path = (
        REPO_ROOT / region / "StationAcquisition" / "config" / "countries.yaml"
    )
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    output: Dict[str, Dict[str, Any]] = {}
    for row in payload["countries"]:
        urls = row.get("source_urls") or [row.get("source_url") or ""]
        index_urls = row.get("source_index_urls") or [
            row.get("source_index_url") or "https://download.geofabrik.de/"
        ]
        output[str(row["iso3"]).upper()] = {
            "source_urls": [str(value) for value in urls if str(value)],
            "source_index_urls": [
                str(value) for value in index_urls if str(value)
            ],
            "exec_plan_path": str(
                payload.get("exec_plan_path") or DEFAULT_PLAN
            ),
        }
    return output


def _manifest_country_row(
    iso3: str,
    manifest_paths: Sequence[Path],
) -> Dict[str, str]:
    payloads = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in sorted(manifest_paths)
    ]
    if not payloads:
        raise ValueError("No manifests supplied for {}".format(iso3))
    reference = payloads[0]
    raw_files = [str(value) for value in reference.get("raw_files") or []]
    raw_sha256 = {
        str(key): str(value)
        for key, value in (reference.get("raw_sha256") or {}).items()
    }
    if not raw_files or set(raw_files) != set(raw_sha256):
        raise ValueError(
            "{} manifest evidence has incomplete raw hashes".format(iso3)
        )
    candidate_objects = int(reference.get("record_count_raw") or 0)
    rejected_objects = int(reference.get("rejected_coordinate_rows") or 0)
    row = {
        "country_iso3": iso3,
        "pbf_path": ";".join(raw_files),
        "pbf_sha256": json.dumps(raw_sha256, sort_keys=True),
        "candidate_objects": str(candidate_objects),
        "rejected_objects": str(rejected_objects),
    }
    for station_type in STATION_TYPES:
        row["{}_rows".format(station_type.lower())] = "0"
    seen_types = set()
    for payload in payloads:
        country = str(payload.get("country_iso3") or "").upper()
        station_type = str(payload.get("facility_type") or "").upper()
        if country != iso3 or station_type not in STATION_TYPES:
            raise ValueError(
                "{} manifest has inconsistent country/type".format(iso3)
            )
        if station_type in seen_types:
            raise ValueError(
                "{} has duplicate {} manifests in one run".format(
                    iso3, station_type
                )
            )
        seen_types.add(station_type)
        current_raw_files = [
            str(value) for value in payload.get("raw_files") or []
        ]
        current_raw_sha256 = {
            str(key): str(value)
            for key, value in (payload.get("raw_sha256") or {}).items()
        }
        if (
            set(current_raw_files) != set(raw_files)
            or current_raw_sha256 != raw_sha256
            or int(payload.get("record_count_raw") or 0) != candidate_objects
            or int(payload.get("rejected_coordinate_rows") or 0)
            != rejected_objects
        ):
            raise ValueError(
                "{} manifests disagree on immutable country-scan evidence".format(
                    iso3
                )
            )
        accepted = int(payload.get("accepted_coordinate_rows") or 0)
        if accepted <= 0:
            raise ValueError(
                "{} {} fallback manifest is not positive evidence".format(
                    iso3, station_type
                )
            )
        row["{}_rows".format(station_type.lower())] = str(accepted)
    return row


def successful_country_rows(
    region: str,
) -> Dict[str, Tuple[Path, Path, Dict[str, str]]]:
    run_root = REPO_ROOT / region / "StationAcquisition" / "runs"
    latest: Dict[str, Tuple[Path, Path, Dict[str, str]]] = {}
    for counts_path in run_root.glob("*/counts_by_country_source.csv"):
        run_dir = counts_path.parent
        if not (
            "osm" in run_dir.name.lower()
            or list(run_dir.rglob("osm_geofabrik/source_manifest.json"))
        ):
            continue
        for row in read_csv(counts_path):
            iso3 = str(row.get("country_iso3") or "").upper()
            if (
                not iso3
                or str(row.get("error") or "").strip()
                or not str(row.get("pbf_path") or "").strip()
            ):
                continue
            prior = latest.get(iso3)
            if (
                prior is None
                or counts_path.stat().st_mtime > prior[1].stat().st_mtime
            ):
                latest[iso3] = (run_dir, counts_path, row)
    for run_dir in run_root.glob("*"):
        if not run_dir.is_dir() or (run_dir / "counts_by_country_source.csv").exists():
            continue
        grouped: Dict[str, List[Path]] = {}
        for manifest_path in run_dir.glob(
            "*/*/osm_geofabrik/source_manifest.json"
        ):
            payload = json.loads(manifest_path.read_text(encoding="utf-8"))
            if str(payload.get("source_id") or "") != "osm_geofabrik":
                continue
            iso3 = str(payload.get("country_iso3") or "").upper()
            if iso3:
                grouped.setdefault(iso3, []).append(manifest_path)
        for iso3, manifest_paths in grouped.items():
            evidence_path = max(
                manifest_paths, key=lambda path: path.stat().st_mtime
            )
            prior = latest.get(iso3)
            if (
                prior is None
                or evidence_path.stat().st_mtime > prior[1].stat().st_mtime
            ):
                latest[iso3] = (
                    run_dir,
                    evidence_path,
                    _manifest_country_row(iso3, manifest_paths),
                )
    return latest


def declared_hashes(row: Mapping[str, str]) -> Dict[str, str]:
    raw_paths = [value for value in str(row["pbf_path"]).split(";") if value]
    value = str(row.get("pbf_sha256") or "").strip()
    if value.startswith("{"):
        parsed = json.loads(value)
        return {str(key): str(item) for key, item in parsed.items()}
    if len(raw_paths) == 1 and value:
        return {raw_paths[0]: value}
    raise ValueError("Cannot resolve declared PBF hashes for {}".format(raw_paths))


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def main() -> int:
    args = parse_args()
    suffix = ".dryrun" if args.dry_run else ""
    progress_path = REPO_ROOT / "pipeline_shared" / "logs" / (
        "osm_zero_manifest_repair{}.progress.json".format(suffix)
    )
    qa_path = REPO_ROOT / "pipeline_shared" / "logs" / (
        "osm_zero_manifest_repair{}.qa.json".format(suffix)
    )
    started = time.monotonic()
    selected: List[
        Tuple[str, str, Path, Path, Dict[str, str], Dict[str, Any]]
    ] = []
    for region in args.regions:
        metadata = source_metadata(region)
        for iso3, (
            run_dir,
            evidence_path,
            row,
        ) in successful_country_rows(region).items():
            selected.append(
                (
                    region,
                    iso3,
                    run_dir,
                    evidence_path,
                    row,
                    metadata[iso3],
                )
            )
    total_items = len(selected) * len(STATION_TYPES)
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "osm_zero_manifest_repair",
        "stage": "station_source_acquisition_audit_repair",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": sorted(
            {repo_rel(item[3]) for item in selected}
        ),
        "output_files": [],
        "total_items": total_items,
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
        "message": "Validating completed OSM country evidence.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    hash_cache: Dict[str, str] = {}
    created: List[str] = []
    skipped_positive = 0
    skipped_existing = 0
    planned = 0
    errors: List[Dict[str, str]] = []
    processed = 0
    for region, iso3, run_dir, evidence_path, row, metadata in selected:
        try:
            hashes = declared_hashes(row)
            for raw_path, declared in hashes.items():
                absolute = REPO_ROOT / raw_path
                if not absolute.is_file():
                    raise FileNotFoundError(absolute)
                if not args.skip_raw_hash:
                    if raw_path not in hash_cache:
                        hash_cache[raw_path] = sha256_file(absolute)
                    actual = hash_cache[raw_path]
                    if actual != declared:
                        raise ValueError(
                            "{} raw hash mismatch".format(raw_path)
                        )
            raw_files = sorted(hashes)
            for station_type in STATION_TYPES:
                processed += 1
                count = int(row.get("{}_rows".format(station_type.lower())) or 0)
                target_dir = (
                    run_dir / iso3 / station_type / "osm_geofabrik"
                )
                manifest_path = target_dir / "source_manifest.json"
                qa_summary_path = target_dir / "qa_summary.json"
                if count:
                    skipped_positive += 1
                elif manifest_path.exists():
                    skipped_existing += 1
                else:
                    planned += 1
                    source_index_urls = metadata["source_index_urls"]
                    source_urls = metadata["source_urls"]
                    manifest = {
                        "raw_files": raw_files,
                        "source_id": "osm_geofabrik",
                        "country_iso3": iso3,
                        "facility_type": station_type,
                        "status": "completed_zero_accepted",
                        "retrieved_at_utc": utc_now(),
                        "entry_url": (
                            source_index_urls[0]
                            if source_index_urls
                            else "https://download.geofabrik.de/"
                        ),
                        "source_index_urls": source_index_urls,
                        "resolved_download_url": (
                            source_urls[0] if source_urls else ""
                        ),
                        "resolved_download_urls": source_urls,
                        "auth_mode": "none",
                        "raw_sha256": hashes,
                        "record_count_raw": int(
                            row.get("candidate_objects") or 0
                        ),
                        "record_count_parsed": 0,
                        "accepted_coordinate_rows": 0,
                        "address_only_rows": 0,
                        "rejected_coordinate_rows": int(
                            row.get("rejected_objects") or 0
                        ),
                        "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
                        "license_or_permission": (
                            "OpenStreetMap ODbL via Geofabrik"
                        ),
                        "partial_network_only": False,
                        "source_date_unknown": False,
                        "output_files": [],
                        "exec_plan_path": args.exec_plan_path,
                        "repair_origin_evidence_path": repo_rel(evidence_path),
                        "notes": [
                            "Zero-result manifest reconstructed from the successful immutable country scan.",
                            "No station table is written for a zero-accepted type.",
                        ],
                    }
                    if not args.dry_run:
                        atomic_write_json(manifest_path, manifest)
                        atomic_write_json(
                            qa_summary_path,
                            {
                            "schema_version": "1.0",
                            "task_id": "{}_{}_{}_osm_geofabrik_zero_repair".format(
                                run_dir.name,
                                iso3.lower(),
                                station_type.lower(),
                            ),
                            "stage": "station_source_acquisition",
                            "country_code": iso3,
                            "region_group": region,
                            "station_type": station_type,
                            "created_at_utc": utc_now(),
                            "input_files": raw_files + [repo_rel(evidence_path)],
                            "output_files": [repo_rel(manifest_path)],
                            "input_row_count": int(
                                row.get("candidate_objects") or 0
                            ),
                            "output_row_count": 0,
                            "required_columns_present": True,
                            "missing_required_columns": [],
                            "invalid_coordinate_count": int(
                                row.get("rejected_objects") or 0
                            ),
                            "duplicate_count": 0,
                            "warning_count": 1,
                            "error_count": 0,
                            "notes": [
                                "Zero accepted rows are explicit attempt evidence, not proof of zero facilities."
                            ],
                            "accepted_coordinate_rows": 0,
                            "rejected_coordinate_rows": int(
                                row.get("rejected_objects") or 0
                            ),
                            "address_only_pending_rows": 0,
                            "exec_plan_path": args.exec_plan_path,
                            },
                        )
                        created.extend(
                            [repo_rel(manifest_path), repo_rel(qa_summary_path)]
                        )
                if processed % 20 == 0 or processed == total_items:
                    elapsed = max(time.monotonic() - started, 0.001)
                    progress.update(
                        {
                            "updated_at_utc": utc_now(),
                            "processed_items": processed,
                            "success_count": len(created) // 2,
                            "skipped_count": skipped_positive
                            + skipped_existing,
                            "last_processed_id": "{}/{}/{}".format(
                                region, iso3, station_type
                            ),
                            "elapsed_sec": round(elapsed, 3),
                            "rate_per_min": round(
                                processed / elapsed * 60, 3
                            ),
                            "checkpoint_files": created[-10:],
                        }
                    )
                    atomic_write_json(progress_path, progress)
        except Exception as exc:
            errors.append(
                {
                    "region_group": region,
                    "country_iso3": iso3,
                    "error": "{}: {}".format(
                        type(exc).__name__, str(exc)[:500]
                    ),
                }
            )
    progress.update(
        {
            "status": "failed" if errors else "completed",
            "updated_at_utc": utc_now(),
            "processed_items": processed,
            "failure_count": len(errors),
            "errors_tail": errors[-10:],
            "output_files": created + [repo_rel(qa_path)],
            "message": "OSM zero-result manifest repair finished.",
        }
    )
    atomic_write_json(progress_path, progress)
    atomic_write_json(
        qa_path,
        {
            "schema_version": "1.0",
            "task_id": "osm_zero_manifest_repair",
            "stage": "station_source_acquisition_audit_repair",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": progress["input_files"],
            "output_files": created,
            "input_row_count": total_items,
            "output_row_count": len(created) // 2,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": len(errors),
            "notes": [
                "Only missing zero-accepted manifests are created.",
                "Positive station tables and raw PBF files are never modified.",
            ],
            "created_manifest_count": len(created) // 2,
            "planned_manifest_count": planned,
            "skipped_positive_type_count": skipped_positive,
            "skipped_existing_manifest_count": skipped_existing,
            "raw_hash_validation_skipped": bool(args.skip_raw_hash),
            "dry_run": bool(args.dry_run),
            "errors": errors,
            "exec_plan_path": args.exec_plan_path,
        },
    )
    print(
        json.dumps(
            {
                "created_manifest_count": len(created) // 2,
                "planned_manifest_count": planned,
                "skipped_positive_type_count": skipped_positive,
                "skipped_existing_manifest_count": skipped_existing,
                "error_count": len(errors),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
