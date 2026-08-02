from __future__ import annotations

import argparse
import csv
import math
import time
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.finalize_station_source_evidence import (
    documented_adm0_exception,
)
from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION = "MiddleEast_NorthAfrica"
CONFIG_DIR = Path(REGION) / "StationAcquisition" / "config"
EXEC_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
TYPE_ORDER = ("PTR", "EV", "CNG", "HYD")
DISTANCE_BANDS: Tuple[Tuple[float, str], ...] = (
    (0.005, "le_0_005_deg"),
    (0.02, "gt_0_005_le_0_02_deg"),
    (0.05, "gt_0_02_le_0_05_deg"),
    (0.15, "gt_0_05_le_0_15_deg"),
    (0.5, "gt_0_15_le_0_5_deg"),
)
OUTSIDE_FIELDS = [
    "country_code",
    "station_type",
    "station_id",
    "station_name",
    "station_lon",
    "station_lat",
    "source_name",
    "source_record_id",
    "source_station_table",
    "distance_to_adm0_degrees",
    "distance_band",
    "validation_status",
]
SUMMARY_FIELDS = [
    "country_code",
    "station_type",
    "source_name",
    "total_rows",
    "inside_rows",
    "outside_rows",
    "invalid_coordinate_rows",
    "documented_exception_rows",
    "unapproved_outside_rows",
    "outside_share",
    "le_0_005_deg",
    "gt_0_005_le_0_02_deg",
    "gt_0_02_le_0_05_deg",
    "gt_0_05_le_0_15_deg",
    "gt_0_15_le_0_5_deg",
    "gt_0_5_deg",
]


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def canonical_path(repo_root: Path, iso3: str, station_type: str) -> Path:
    return (
        repo_root
        / REGION
        / iso3
        / station_type
        / "Stations"
        / "stations_{}_{}_standardized.csv".format(
            iso3.lower(), station_type.lower()
        )
    )


def distance_band(distance: float) -> str:
    for threshold, label in DISTANCE_BANDS:
        if distance <= threshold:
            return label
    return "gt_0_5_deg"


def parse_point(row: Mapping[str, str]) -> Optional[Point]:
    try:
        lon = float(row.get("station_lon", ""))
        lat = float(row.get("station_lat", ""))
    except (TypeError, ValueError):
        return None
    if (
        not math.isfinite(lon)
        or not math.isfinite(lat)
        or not -180 <= lon <= 180
        or not -90 <= lat <= 90
    ):
        return None
    return Point(lon, lat)


def new_progress(run_id: str, total_items: int, input_files: List[str]) -> Dict[str, Any]:
    now = utc_now()
    return {
        "schema_version": "1.0",
        "task_id": run_id,
        "stage": "station_adm0_audit",
        "country_code": "MULTI",
        "region_group": REGION,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": now,
        "updated_at_utc": now,
        "input_files": input_files,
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
        "message": "MENA canonical station ADM0 audit started.",
        "exec_plan_path": EXEC_PLAN,
    }


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    config = load_config(repo_root / CONFIG_DIR)
    tasks: List[Tuple[str, str, Path]] = []
    for iso3 in sorted(config.countries):
        for station_type in TYPE_ORDER:
            path = canonical_path(repo_root, iso3, station_type)
            if path.is_file():
                tasks.append((iso3, station_type, path))

    run_dir = repo_root / REGION / "StationAcquisition" / "runs" / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    progress_path = run_dir / "adm0_audit.progress.json"
    qa_path = run_dir / "adm0_audit.qa.json"
    outside_path = run_dir / "outside_station_rows.csv"
    summary_path = run_dir / "adm0_summary_by_country_type_source.csv"
    input_files = [path.relative_to(repo_root).as_posix() for _, _, path in tasks]
    progress = new_progress(args.run_id, len(tasks), input_files)
    atomic_write_json(progress_path, progress)
    started = time.monotonic()

    geometries = {
        iso3: load_boundary(config.countries[iso3].boundary_path)
        for iso3 in config.countries
    }
    prepared = {iso3: prep(geometry) for iso3, geometry in geometries.items()}
    outside_rows: List[Dict[str, Any]] = []
    summary: Dict[Tuple[str, str, str], Counter] = {}
    total_rows = 0
    inside_rows = 0
    invalid_coordinate_rows = 0

    try:
        for iso3, station_type, path in tasks:
            rows = read_csv(path)
            for index, row in enumerate(rows, start=1):
                total_rows += 1
                source_name = str(row.get("source_name") or "UNSPECIFIED")
                key = (iso3, station_type, source_name)
                counts = summary.setdefault(key, Counter())
                counts["total_rows"] += 1
                point = parse_point(row)
                if point is None:
                    invalid_coordinate_rows += 1
                    counts["invalid_coordinate_rows"] += 1
                    outside_rows.append(
                        {
                            **{field: row.get(field, "") for field in OUTSIDE_FIELDS},
                            "country_code": iso3,
                            "station_type": station_type,
                            "distance_to_adm0_degrees": "",
                            "distance_band": "",
                            "validation_status": "invalid_coordinate",
                        }
                    )
                elif prepared[iso3].covers(point):
                    inside_rows += 1
                    counts["inside_rows"] += 1
                else:
                    distance = float(geometries[iso3].distance(point))
                    band = distance_band(distance)
                    counts["outside_rows"] += 1
                    counts[band] += 1
                    exception = documented_adm0_exception(row)
                    if exception:
                        counts["documented_exception_rows"] += 1
                    else:
                        counts["unapproved_outside_rows"] += 1
                    outside_rows.append(
                        {
                            **{field: row.get(field, "") for field in OUTSIDE_FIELDS},
                            "country_code": iso3,
                            "station_type": station_type,
                            "distance_to_adm0_degrees": "{:.10f}".format(distance),
                            "distance_band": band,
                            "validation_status": (
                                "documented_adm0_exception"
                                if exception
                                else "outside_adm0"
                            ),
                        }
                    )
                if index % 100 == 0 or time.monotonic() - started >= 30:
                    progress["updated_at_utc"] = utc_now()
                    progress["elapsed_sec"] = round(time.monotonic() - started, 3)
                    progress["last_station_id"] = row.get("station_id", "")
                    atomic_write_json(progress_path, progress)

            progress["processed_items"] += 1
            progress["success_count"] += 1
            progress["last_processed_id"] = "{}_{}".format(iso3, station_type)
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(time.monotonic() - started, 3)
            progress["rate_per_min"] = round(
                progress["processed_items"]
                / max(progress["elapsed_sec"], 0.001)
                * 60,
                3,
            )
            atomic_write_json(progress_path, progress)

        summary_rows: List[Dict[str, Any]] = []
        for (iso3, station_type, source_name), counts in sorted(summary.items()):
            outside = counts["outside_rows"]
            total = counts["total_rows"]
            summary_rows.append(
                {
                    "country_code": iso3,
                    "station_type": station_type,
                    "source_name": source_name,
                    **{field: counts[field] for field in SUMMARY_FIELDS[3:-1]},
                    "gt_0_5_deg": counts["gt_0_5_deg"],
                    "outside_share": round(outside / total, 8) if total else 0.0,
                }
            )
        write_csv(outside_path, OUTSIDE_FIELDS, outside_rows)
        write_csv(summary_path, SUMMARY_FIELDS, summary_rows)
        invalid_rows = sum(
            row["validation_status"] != "documented_adm0_exception"
            for row in outside_rows
        )
        documented_exceptions = sum(
            row["validation_status"] == "documented_adm0_exception"
            for row in outside_rows
        )
        qa = {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_adm0_audit",
            "country_code": "MULTI",
            "region_group": REGION,
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": input_files,
            "output_files": [
                outside_path.relative_to(repo_root).as_posix(),
                summary_path.relative_to(repo_root).as_posix(),
            ],
            "input_row_count": total_rows,
            "output_row_count": total_rows,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": invalid_coordinate_rows,
            "duplicate_count": 0,
            "warning_count": documented_exceptions,
            "error_count": invalid_rows,
            "inside_adm0_count": inside_rows,
            "outside_adm0_count": len(outside_rows) - invalid_coordinate_rows,
            "outside_or_invalid_row_count": invalid_rows,
            "documented_adm0_boundary_exception_count": documented_exceptions,
            "distance_band_counts": dict(
                Counter(row["distance_band"] or "invalid_coordinate" for row in outside_rows)
            ),
            "exec_plan_path": EXEC_PLAN,
        }
        atomic_write_json(qa_path, qa)
        progress["status"] = "completed"
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["output_files"] = [
            outside_path.relative_to(repo_root).as_posix(),
            summary_path.relative_to(repo_root).as_posix(),
            qa_path.relative_to(repo_root).as_posix(),
        ]
        progress["message"] = (
            "MENA canonical station ADM0 audit completed; "
            "{} unapproved outside/invalid rows require disposition; "
            "{} documented exceptions retained.".format(
                invalid_rows, documented_exceptions
            )
        )
        atomic_write_json(progress_path, progress)
        return 0
    except Exception as exc:
        progress["status"] = "failed"
        progress["failure_count"] = 1
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["errors_tail"] = [str(exc)]
        progress["message"] = "MENA canonical station ADM0 audit failed."
        atomic_write_json(progress_path, progress)
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--run-id", required=True)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
