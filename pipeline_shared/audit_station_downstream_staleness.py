"""Audit whether downstream artifacts are absent, stale, or need hash validation."""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from pipeline_shared.geospatial_asset_utils import backup_generated_file


REPO_ROOT = Path(__file__).resolve().parents[1]
FIELDS = [
    "region_group",
    "country_code",
    "station_type",
    "station_table",
    "station_table_mtime_utc",
    "downstream_file_count",
    "latest_downstream_file",
    "latest_downstream_mtime_utc",
    "staleness_status",
    "reason",
]


def utc_timestamp(epoch: float) -> str:
    return (
        datetime.fromtimestamp(epoch, timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def utc_now() -> str:
    return utc_timestamp(datetime.now(timezone.utc).timestamp())


def read_tasks(path: Path) -> List[Tuple[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    tasks = {
        (
            (row.get("country_code") or row.get("country_iso3") or "").strip(),
            (row.get("station_type") or row.get("facility_type") or "").strip(),
        )
        for row in rows
    }
    return sorted((iso3, station_type) for iso3, station_type in tasks if iso3 and station_type)


def downstream_files(region_root: Path, iso3: str, station_type: str) -> List[Path]:
    task_root = region_root / iso3 / station_type
    paths: List[Path] = []
    for directory in (
        "Nearest",
        "Matching",
        "RouteTime",
        "TimeAnalysis",
        "Analysis",
        "Results",
    ):
        root = task_root / directory
        if root.exists():
            paths.extend(path for path in root.rglob("*") if path.is_file())
    delivery_task = region_root / "Results" / "Results_{}".format(iso3) / station_type
    if delivery_task.exists():
        paths.extend(path for path in delivery_task.rglob("*") if path.is_file())
    return sorted(set(paths))


def classify_staleness(
    station_mtime: Optional[float], downstream_mtimes: Iterable[float]
) -> Tuple[str, str]:
    downstream = list(downstream_mtimes)
    if station_mtime is None:
        return "station_table_missing", "Canonical merged station table is missing."
    if not downstream:
        return "not_built", "No matching, route, analysis, or packaged task artifact exists."
    if max(downstream) < station_mtime:
        return (
            "stale_station_newer",
            "The canonical station table is newer than every downstream artifact.",
        )
    return (
        "present_requires_hash_validation",
        "Downstream files are not older by mtime, but no matching station-input hash was proven.",
    )


def write_csv(path: Path, rows: List[Dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(path)


def write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region-group", action="append", required=True)
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    for region_group in args.region_group:
        region_root = REPO_ROOT / region_group
        manifest = region_root / "StationAcquisition" / "config" / "task_manifest.csv"
        output = region_root / "Results" / "downstream_staleness_registry.csv"
        progress = region_root / "Results" / "downstream_staleness_audit.progress.json"
        qa_path = region_root / "Results" / "downstream_staleness_audit.qa.json"
        tasks = read_tasks(manifest)
        write_json(
            progress,
            {
                "schema_version": "1.0",
                "task_id": "{}_downstream_staleness_audit".format(region_group.lower()),
                "stage": "downstream_staleness_audit",
                "country_code": "MULTI",
                "region_group": region_group,
                "station_type": "MULTI",
                "status": "running",
                "started_at_utc": utc_now(),
                "updated_at_utc": utc_now(),
                "input_files": [manifest.relative_to(REPO_ROOT).as_posix()],
                "output_files": [output.relative_to(REPO_ROOT).as_posix()],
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
                "message": "Auditing downstream staleness from disk.",
                "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
            },
        )
        rows: List[Dict[str, str]] = []
        for iso3, station_type in tasks:
            station = (
                region_root
                / iso3
                / station_type
                / "Stations"
                / "stations_{}_{}_standardized.csv".format(
                    iso3.lower(), station_type.lower()
                )
            )
            station_mtime = station.stat().st_mtime if station.exists() else None
            downstream = downstream_files(region_root, iso3, station_type)
            latest = max(downstream, key=lambda path: path.stat().st_mtime) if downstream else None
            status, reason = classify_staleness(
                station_mtime, (path.stat().st_mtime for path in downstream)
            )
            rows.append(
                {
                    "region_group": region_group,
                    "country_code": iso3,
                    "station_type": station_type,
                    "station_table": station.relative_to(REPO_ROOT).as_posix(),
                    "station_table_mtime_utc": utc_timestamp(station_mtime)
                    if station_mtime is not None
                    else "",
                    "downstream_file_count": str(len(downstream)),
                    "latest_downstream_file": latest.relative_to(REPO_ROOT).as_posix()
                    if latest
                    else "",
                    "latest_downstream_mtime_utc": utc_timestamp(latest.stat().st_mtime)
                    if latest
                    else "",
                    "staleness_status": status,
                    "reason": reason,
                }
            )
        backup_generated_file(output, args.overwrite)
        write_csv(output, rows)
        status_counts: Dict[str, int] = {}
        for row in rows:
            key = row["staleness_status"]
            status_counts[key] = status_counts.get(key, 0) + 1
        qa = {
            "schema_version": "1.0",
            "task_id": "{}_downstream_staleness_audit".format(region_group.lower()),
            "stage": "downstream_staleness_audit",
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MULTI",
            "status": "completed",
            "created_at_utc": utc_now(),
            "input_files": [manifest.relative_to(REPO_ROOT).as_posix()],
            "output_files": [output.relative_to(REPO_ROOT).as_posix()],
            "input_row_count": len(tasks),
            "output_row_count": len(rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": sum(
                count
                for status, count in status_counts.items()
                if status != "not_built"
            ),
            "error_count": 0,
            "status_counts": status_counts,
            "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
        }
        write_json(qa_path, qa)
        write_json(
            progress,
            {
                **json.loads(progress.read_text(encoding="utf-8")),
                "status": "completed",
                "updated_at_utc": utc_now(),
                "processed_items": len(rows),
                "success_count": len(rows),
                "last_processed_id": "{}/{}".format(*tasks[-1]) if tasks else "",
                "message": "Downstream staleness audit completed.",
            },
        )
        print("{}: {}".format(region_group, status_counts))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
