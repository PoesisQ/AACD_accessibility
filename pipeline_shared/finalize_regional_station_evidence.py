from __future__ import annotations

import argparse
import csv
import hashlib
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from pipeline_shared.geospatial_asset_utils import (
    backup_generated_file,
    scope_rows,
    valid_coordinate,
)
from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.io_utils import atomic_write_json, write_csv


REPO_ROOT = Path(__file__).resolve().parents[1]


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def canonical_path(
    region_root: Path, country_code: str, station_type: str
) -> Path:
    return (
        region_root
        / country_code
        / station_type
        / "Stations"
        / "stations_{}_{}_standardized.csv".format(
            country_code.lower(), station_type.lower()
        )
    )


def validate_rows(
    rows: Sequence[Mapping[str, str]],
    country_code: str,
    station_type: str,
    path: Path,
) -> Tuple[List[Dict[str, str]], int]:
    output: List[Dict[str, str]] = []
    invalid = 0
    for row in rows:
        missing = [field for field in STANDARD_STATION_FIELDS if field not in row]
        if missing:
            raise ValueError(
                "{} is missing standardized fields: {}".format(
                    path, ", ".join(missing)
                )
            )
        if str(row.get("country_code") or "").upper() != country_code:
            raise ValueError("Country mismatch in {}".format(path))
        if str(row.get("station_type") or "").upper() != station_type:
            raise ValueError("Station-type mismatch in {}".format(path))
        if not valid_coordinate(row):
            invalid += 1
            continue
        output.append({field: str(row.get(field) or "") for field in STANDARD_STATION_FIELDS})
    return output, invalid


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Build current region-level merged station evidence from explicit "
            "canonical country/type tables."
        )
    )
    parser.add_argument("--region-group", required=True)
    parser.add_argument("--scope-manifest", type=Path, required=True)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--progress-json", type=Path)
    parser.add_argument("--qa-json", type=Path)
    parser.add_argument("--exec-plan-path", default="")
    return parser.parse_args()


def run(args: argparse.Namespace) -> int:
    started = time.monotonic()
    region_root = REPO_ROOT / args.region_group
    results_root = region_root / "Results"
    tasks = scope_rows(REPO_ROOT / args.scope_manifest)
    progress_path = REPO_ROOT / (
        args.progress_json
        or Path(args.region_group)
        / "Results"
        / "station_evidence_finalize.progress.json"
    )
    qa_path = REPO_ROOT / (
        args.qa_json
        or Path(args.region_group) / "Results" / "station_evidence_finalize.qa.json"
    )
    merged_path = results_root / "stations_standardized_merged.csv"
    coverage_path = results_root / "station_acquisition_coverage.csv"
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "{}_station_evidence_{}".format(
            args.region_group.lower(), utc_now().replace(":", "-")
        ),
        "stage": "regional_station_evidence",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [args.scope_manifest.as_posix()],
        "output_files": [],
        "total_items": len(tasks),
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
        "message": "Regional station-evidence finalization started.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    merged_rows: List[Dict[str, str]] = []
    coverage_rows: List[Dict[str, Any]] = []
    invalid_count = 0
    station_ids: set[Tuple[str, str, str]] = set()
    duplicate_station_ids = 0
    input_paths: List[str] = [args.scope_manifest.as_posix()]
    try:
        for task in tasks:
            iso3 = task["country_code"]
            station_type = task["station_type"]
            path = canonical_path(region_root, iso3, station_type)
            if not path.is_file():
                coverage_rows.append(
                    {
                        "country_code": iso3,
                        "station_type": station_type,
                        "merged_station_count": 0,
                        "valid_station_count": 0,
                        "source_token_count": 0,
                        "source_tokens": "",
                        "merged_station_table": "",
                        "status": "no_coordinate_source",
                    }
                )
                progress["skipped_count"] += 1
            else:
                rows, invalid = validate_rows(
                    read_csv(path), iso3, station_type, path
                )
                invalid_count += invalid
                tokens = set()
                for row in rows:
                    identity = (iso3, station_type, row["station_id"])
                    if identity in station_ids:
                        duplicate_station_ids += 1
                    station_ids.add(identity)
                    tokens.update(
                        token.strip()
                        for token in row.get("source_name", "").split(";")
                        if token.strip()
                    )
                merged_rows.extend(rows)
                relative = path.relative_to(REPO_ROOT).as_posix()
                input_paths.append(relative)
                coverage_rows.append(
                    {
                        "country_code": iso3,
                        "station_type": station_type,
                        "merged_station_count": len(rows),
                        "valid_station_count": len(rows),
                        "source_token_count": len(tokens),
                        "source_tokens": ";".join(sorted(tokens)),
                        "merged_station_table": relative,
                        "status": "accepted_rows",
                    }
                )
                progress["success_count"] += 1
            progress["processed_items"] += 1
            progress["last_processed_id"] = "{}_{}".format(iso3, station_type)
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(time.monotonic() - started, 3)
            progress["rate_per_min"] = round(
                progress["processed_items"]
                / max(progress["elapsed_sec"], 0.001)
                * 60.0,
                3,
            )
            atomic_write_json(progress_path, progress)
        if invalid_count:
            raise ValueError(
                "{} canonical station rows have invalid WGS84 coordinates".format(
                    invalid_count
                )
            )
        if duplicate_station_ids:
            raise ValueError(
                "{} duplicate station_id rows remain inside canonical "
                "country/type tables; reconcile provider-family identities "
                "before regional finalization".format(duplicate_station_ids)
            )
        merged_rows.sort(
            key=lambda row: (
                row["country_code"],
                row["station_type"],
                row["station_id"],
            )
        )
        results_root.mkdir(parents=True, exist_ok=True)
        backups = [
            path
            for path in (
                backup_generated_file(merged_path, args.overwrite),
                backup_generated_file(coverage_path, args.overwrite),
            )
            if path is not None
        ]
        write_csv(merged_path, STANDARD_STATION_FIELDS, merged_rows)
        write_csv(
            coverage_path,
            [
                "country_code",
                "station_type",
                "merged_station_count",
                "valid_station_count",
                "source_token_count",
                "source_tokens",
                "merged_station_table",
                "status",
            ],
            coverage_rows,
        )
        progress["status"] = "completed"
        progress["updated_at_utc"] = utc_now()
        progress["output_files"] = [
            merged_path.relative_to(REPO_ROOT).as_posix(),
            coverage_path.relative_to(REPO_ROOT).as_posix(),
        ]
        progress["checkpoint_files"] = [
            path.relative_to(REPO_ROOT).as_posix() for path in backups
        ]
        progress["message"] = "Regional station-evidence finalization completed."
        atomic_write_json(progress_path, progress)
        qa = {
            "schema_version": "1.0",
            "task_id": progress["task_id"],
            "stage": "regional_station_evidence",
            "country_code": "MULTI",
            "region_group": args.region_group,
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": input_paths,
            "output_files": progress["output_files"],
            "input_row_count": len(tasks),
            "output_row_count": len(merged_rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": invalid_count,
            "duplicate_count": duplicate_station_ids,
            "warning_count": progress["skipped_count"],
            "error_count": 0,
            "notes": [
                "{} accepted country/type tables; {} explicit coverage gaps.".format(
                    progress["success_count"], progress["skipped_count"]
                ),
                "Merged SHA-256: {}.".format(sha256(merged_path)),
                "Only exact canonical country/type tables from the explicit scope were included.",
                "Duplicate station IDs are a hard failure within a canonical "
                "country/type table; publisher-local IDs must be namespaced or "
                "provider-family duplicates reconciled upstream.",
            ],
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(qa_path, qa)
        return 0
    except Exception as exc:
        progress["status"] = "failed"
        progress["updated_at_utc"] = utc_now()
        progress["failure_count"] += 1
        progress["errors_tail"] = [
            {
                "exception_type": type(exc).__name__,
                "message": str(exc)[:500],
            }
        ]
        progress["message"] = "Regional station-evidence finalization failed."
        atomic_write_json(progress_path, progress)
        raise


def main() -> int:
    return run(parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
