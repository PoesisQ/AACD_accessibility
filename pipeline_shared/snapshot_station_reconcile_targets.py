from __future__ import annotations

import argparse
import csv
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

from pipeline_shared.station_acquisition.io_utils import atomic_write_json, utc_now


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGIONS = (
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
    "Sub-Saharan",
    "USSR_Mongolia",
    "Non_EU_European_countries",
    "EU",
)
DEFAULT_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
FIELDS = (
    "region_group",
    "country_iso3",
    "facility_type",
    "target_role",
    "path",
    "exists",
    "size_bytes",
    "sha256",
    "row_count",
    "last_write_utc",
)
CSV_FIELD_SIZE_LIMIT = 64 * 1024 * 1024


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--regions", nargs="+", default=list(DEFAULT_REGIONS))
    parser.add_argument("--country-filter", nargs="+", default=[])
    parser.add_argument("--facility-type-filter", nargs="+", default=[])
    parser.add_argument("--include-source-tables", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--progress-json", type=Path, required=True)
    parser.add_argument("--qa-json", type=Path, required=True)
    parser.add_argument("--exec-plan-path", default=DEFAULT_PLAN)
    return parser.parse_args()


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def task_scope(
    regions: Sequence[str],
    country_filter: Sequence[str] = (),
    facility_type_filter: Sequence[str] = (),
) -> List[Tuple[str, str, str]]:
    allowed_countries = {value.strip().upper() for value in country_filter if value.strip()}
    allowed_types = {value.strip().upper() for value in facility_type_filter if value.strip()}
    tasks = set()
    for region in regions:
        manifest = (
            REPO_ROOT
            / region
            / "StationAcquisition"
            / "config"
            / "task_manifest.csv"
        )
        if not manifest.is_file():
            raise FileNotFoundError(manifest)
        for row in read_csv(manifest):
            iso3 = str(
                row.get("country_iso3") or row.get("country_code") or ""
            ).strip().upper()
            facility_type = str(
                row.get("facility_type") or row.get("station_type") or ""
            ).strip().upper()
            if not iso3 or not facility_type:
                raise ValueError(
                    "Missing country/type in task manifest {}".format(manifest)
                )
            if allowed_countries and iso3 not in allowed_countries:
                continue
            if allowed_types and facility_type not in allowed_types:
                continue
            tasks.add((region, iso3, facility_type))
    if not tasks:
        raise ValueError("Station reconciliation snapshot filters produced an empty scope")
    return sorted(tasks)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def csv_row_count(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        csv.field_size_limit(
            max(csv.field_size_limit(), CSV_FIELD_SIZE_LIMIT)
        )
        return sum(1 for _ in csv.DictReader(handle))


def target_paths(
    region: str, iso3: str, facility_type: str, *, include_source_tables: bool = False
) -> List[Tuple[str, Path]]:
    station_dir = REPO_ROOT / region / iso3 / facility_type / "Stations"
    stem = "stations_{}_{}".format(iso3.lower(), facility_type.lower())
    paths = [
        ("merged_station_table", station_dir / "{}_standardized.csv".format(stem)),
        ("dedup_summary", station_dir / "stations_dedup_audit.csv"),
        ("dedup_components", station_dir / "stations_dedup_components.csv"),
        ("location_manifest", station_dir / "stations_location_manifest.csv"),
        ("station_qa", station_dir / "{}.qa.json".format(stem)),
    ]
    if include_source_tables:
        merged = station_dir / "{}_standardized.csv".format(stem)
        paths.extend(
            ("source_standardized_table", path)
            for path in sorted(station_dir.glob("{}_*_standardized.csv".format(stem)))
            if path != merged
        )
    return paths


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def snapshot_row(
    region: str,
    iso3: str,
    facility_type: str,
    role: str,
    path: Path,
) -> Dict[str, Any]:
    exists = path.is_file()
    return {
        "region_group": region,
        "country_iso3": iso3,
        "facility_type": facility_type,
        "target_role": role,
        "path": repo_rel(path),
        "exists": str(exists).lower(),
        "size_bytes": path.stat().st_size if exists else 0,
        "sha256": sha256_file(path) if exists else "",
        "row_count": (
            csv_row_count(path)
            if exists and path.suffix.lower() == ".csv"
            else ""
        ),
        "last_write_utc": (
            datetime.fromtimestamp(
                path.stat().st_mtime, tz=timezone.utc
            ).isoformat()
            if exists
            else ""
        ),
    }


def write_csv(
    path: Path, fields: Sequence[str], rows: Iterable[Mapping[str, Any]]
) -> None:
    if path.exists():
        raise FileExistsError(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fields))
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def main() -> int:
    args = parse_args()
    output = args.output.resolve()
    progress_path = args.progress_json.resolve()
    qa_path = args.qa_json.resolve()
    for path in (output, progress_path, qa_path):
        try:
            path.relative_to(REPO_ROOT.resolve())
        except ValueError as exc:
            raise ValueError("Output must remain inside repository: {}".format(path)) from exc
        if path.exists():
            raise FileExistsError(path)

    tasks = task_scope(args.regions, args.country_filter, args.facility_type_filter)
    resolved_targets = [
        (region, iso3, facility_type, role, path)
        for region, iso3, facility_type in tasks
        for role, path in target_paths(
            region,
            iso3,
            facility_type,
            include_source_tables=args.include_source_tables,
        )
    ]
    total_items = len(resolved_targets)
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "station_reconcile_target_snapshot",
        "stage": "station_reconcile_pre_overwrite_snapshot",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            "{}/StationAcquisition/config/task_manifest.csv".format(region)
            for region in args.regions
        ],
        "output_files": [],
        "total_items": total_items,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Snapshotting exact generated reconciliation targets.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)

    rows: List[Dict[str, Any]] = []
    try:
        for region, iso3, facility_type, role, path in resolved_targets:
                rows.append(
                    snapshot_row(region, iso3, facility_type, role, path)
                )
                progress["processed_items"] += 1
                progress["success_count"] += 1
                progress["last_processed_id"] = "{}/{}/{}/{}".format(
                    region, iso3, facility_type, role
                )
                if (
                    progress["processed_items"] % 100 == 0
                    or progress["processed_items"] == total_items
                ):
                    elapsed = max(time.monotonic() - started, 0.001)
                    progress.update(
                        {
                            "updated_at_utc": utc_now(),
                            "elapsed_sec": round(elapsed, 3),
                            "rate_per_min": round(
                                progress["processed_items"] / elapsed * 60, 3
                            ),
                        }
                    )
                    atomic_write_json(progress_path, progress)
        write_csv(output, FIELDS, rows)
        existing_rows = [row for row in rows if row["exists"] == "true"]
        merged_rows = [
            row for row in rows if row["target_role"] == "merged_station_table"
        ]
        qa = {
            "schema_version": "1.0",
            "task_id": "station_reconcile_target_snapshot",
            "stage": "station_reconcile_pre_overwrite_snapshot",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": progress["input_files"],
            "output_files": [repo_rel(output)],
            "input_row_count": len(tasks),
            "output_row_count": len(rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "task_count": len(tasks),
            "target_count": len(rows),
            "existing_target_count": len(existing_rows),
            "existing_merged_table_count": sum(
                row["exists"] == "true" for row in merged_rows
            ),
            "existing_merged_station_rows": sum(
                int(row["row_count"] or 0)
                for row in merged_rows
                if row["exists"] == "true"
            ),
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(qa_path, qa)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "output_files": [repo_rel(output), repo_rel(qa_path)],
                "checkpoint_files": [],
                "estimated_remaining_sec": 0,
                "message": "Reconciliation target snapshot completed.",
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
                "errors_tail": [
                    {"error": "{}: {}".format(type(exc).__name__, str(exc)[:1000])}
                ],
                "message": "Reconciliation target snapshot failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
