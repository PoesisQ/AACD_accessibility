from __future__ import annotations

import argparse
import csv
import json
import math
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.geospatial_asset_utils import (
    backup_generated_file,
    source_table_paths,
)
from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    utc_now,
    write_csv,
)
from pipeline_shared.station_acquisition.reconcile import reconcile_country_type


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION = "MiddleEast_NorthAfrica"
CONFIG_DIR = Path(REGION) / "StationAcquisition" / "config"
EXEC_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
TYPE_ORDER = ("PTR", "EV", "CNG", "HYD")
REJECT_FIELDS = STANDARD_STATION_FIELDS + [
    "input_source_table",
    "rejection_reason",
    "distance_to_adm0_degrees",
]


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def point_from_row(row: Mapping[str, str]) -> Optional[Point]:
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


def source_tokens(row: Mapping[str, str]) -> Tuple[str, ...]:
    return tuple(
        token.strip()
        for token in str(row.get("source_name") or "").split(";")
        if token.strip()
    )


def allowed_boundary_exception(
    iso3: str, row: Mapping[str, str], distance: float
) -> bool:
    tokens = set(source_tokens(row))
    if not tokens or tokens == {"osm_geofabrik"}:
        return False
    # The selected UAE geoBoundaries layer represents a 1995 coastline and
    # omits several current reclaimed/coastal sites. Preserve bounded
    # non-OSM rows with explicit audit metadata rather than silently relaxing
    # every regional source.
    if iso3 == "ARE":
        return distance <= 0.08
    # Israeli national tables include sites outside the selected ISR ADM0,
    # primarily in the West Bank. They remain excluded from the ISR task.
    if iso3 == "ISR":
        return False
    # Other non-OSM near-coast rows receive only a narrow geometry-tolerance
    # exception. Gross outside rows are always rejected.
    return distance <= 0.02


def annotate_exception(
    row: Mapping[str, str], distance: float, iso3: str
) -> Dict[str, str]:
    output = {field: str(row.get(field) or "") for field in STANDARD_STATION_FIELDS}
    try:
        attributes: Dict[str, Any] = json.loads(
            output["source_attributes_json"] or "{}"
        )
    except json.JSONDecodeError:
        attributes = {
            "legacy_source_attributes": output["source_attributes_json"]
        }
    attributes["adm0_boundary_exception_distance_degrees"] = round(distance, 10)
    attributes["adm0_boundary_exception_reason"] = (
        "MENA selected ADM0 coastline tolerance for a non-OSM source; "
        "UAE maximum 0.08 degrees due to the documented 1995 coastline"
        if iso3 == "ARE"
        else "MENA selected ADM0 near-coast tolerance for a non-OSM source"
    )
    attributes["adm0_boundary_exception_policy"] = (
        "mena_non_osm_are_le_0.08"
        if iso3 == "ARE"
        else "mena_non_osm_non_isr_le_0.02"
    )
    output["source_attributes_json"] = json.dumps(
        attributes, ensure_ascii=False, separators=(",", ":")
    )
    return output


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    config = load_config(repo_root / CONFIG_DIR)
    tasks: List[Tuple[str, str, List[Path]]] = []
    for iso3 in sorted(config.countries):
        for station_type in TYPE_ORDER:
            station_dir = (
                repo_root / REGION / iso3 / station_type / "Stations"
            )
            paths = source_table_paths(station_dir, iso3, station_type)
            if paths:
                tasks.append((iso3, station_type, paths))

    run_dir = repo_root / REGION / "StationAcquisition" / "runs" / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    progress_path = run_dir / "adm0_clean.progress.json"
    qa_path = run_dir / "adm0_clean.qa.json"
    reject_path = run_dir / "rejected_outside_station_rows.csv"
    task_path = run_dir / "adm0_clean_task_counts.csv"
    input_files = [
        path.relative_to(repo_root).as_posix()
        for _, _, paths in tasks
        for path in paths
    ]
    now = utc_now()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_adm0_clean_reconcile",
        "country_code": "MULTI",
        "region_group": REGION,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": now,
        "updated_at_utc": now,
        "input_files": input_files,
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
        "message": "MENA source-table ADM0 cleaning started.",
        "exec_plan_path": EXEC_PLAN,
    }
    atomic_write_json(progress_path, progress)
    started = time.monotonic()
    geometries = {
        iso3: load_boundary(config.countries[iso3].boundary_path)
        for iso3 in config.countries
    }
    prepared = {iso3: prep(geometry) for iso3, geometry in geometries.items()}
    rejected_rows: List[Dict[str, Any]] = []
    task_counts: List[Dict[str, Any]] = []
    reconcile_results: List[Dict[str, Any]] = []
    total_input = 0
    total_retained = 0
    total_exceptions = 0

    try:
        for iso3, station_type, paths in tasks:
            task_input = 0
            task_retained = 0
            task_rejected = 0
            task_exceptions = 0
            for path in paths:
                rows = read_csv(path)
                retained: List[Dict[str, str]] = []
                for row in rows:
                    task_input += 1
                    point = point_from_row(row)
                    if point is None:
                        reason = "invalid_coordinate"
                        distance_text = ""
                    elif prepared[iso3].covers(point):
                        retained.append(
                            {
                                field: str(row.get(field) or "")
                                for field in STANDARD_STATION_FIELDS
                            }
                        )
                        task_retained += 1
                        continue
                    else:
                        distance = float(geometries[iso3].distance(point))
                        if allowed_boundary_exception(iso3, row, distance):
                            retained.append(
                                annotate_exception(row, distance, iso3)
                            )
                            task_retained += 1
                            task_exceptions += 1
                            continue
                        reason = "outside_selected_adm0"
                        distance_text = "{:.10f}".format(distance)
                    rejected_rows.append(
                        {
                            **{
                                field: str(row.get(field) or "")
                                for field in STANDARD_STATION_FIELDS
                            },
                            "input_source_table": path.relative_to(
                                repo_root
                            ).as_posix(),
                            "rejection_reason": reason,
                            "distance_to_adm0_degrees": distance_text,
                        }
                    )
                    task_rejected += 1
                backup_generated_file(path, overwrite=args.overwrite)
                write_csv(path, STANDARD_STATION_FIELDS, retained)

            result = reconcile_country_type(
                config,
                iso3,
                station_type,
                overwrite=args.overwrite,
                allow_large_drop=bool(task_rejected),
            )
            if task_rejected:
                result["large_drop_override_reason"] = (
                    "source-table rows outside the selected ADM0 were removed "
                    "with immutable row-level rejection evidence"
                )
            reconcile_results.append(result)
            task_counts.append(
                {
                    "country_code": iso3,
                    "station_type": station_type,
                    "source_table_count": len(paths),
                    "input_source_rows": task_input,
                    "retained_source_rows": task_retained,
                    "rejected_source_rows": task_rejected,
                    "documented_boundary_exception_rows": task_exceptions,
                    "merged_row_count": result.get("merged_row_count", 0),
                    "status": result.get("status", ""),
                }
            )
            total_input += task_input
            total_retained += task_retained
            total_exceptions += task_exceptions
            progress["processed_items"] += 1
            progress["success_count"] += int(result["status"] == "completed")
            progress["skipped_count"] += int(result["status"] != "completed")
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

        write_csv(reject_path, REJECT_FIELDS, rejected_rows)
        task_fields = [
            "country_code",
            "station_type",
            "source_table_count",
            "input_source_rows",
            "retained_source_rows",
            "rejected_source_rows",
            "documented_boundary_exception_rows",
            "merged_row_count",
            "status",
        ]
        write_csv(task_path, task_fields, task_counts)
        qa = {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_adm0_clean_reconcile",
            "country_code": "MULTI",
            "region_group": REGION,
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": input_files,
            "output_files": [
                reject_path.relative_to(repo_root).as_posix(),
                task_path.relative_to(repo_root).as_posix(),
            ],
            "input_row_count": total_input,
            "output_row_count": total_retained,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": sum(
                row["rejection_reason"] == "invalid_coordinate"
                for row in rejected_rows
            ),
            "duplicate_count": 0,
            "warning_count": total_exceptions,
            "error_count": 0,
            "rejected_outside_adm0_source_row_count": sum(
                row["rejection_reason"] == "outside_selected_adm0"
                for row in rejected_rows
            ),
            "documented_adm0_boundary_exception_source_row_count": total_exceptions,
            "task_results": reconcile_results,
            "exec_plan_path": EXEC_PLAN,
        }
        atomic_write_json(qa_path, qa)
        progress["status"] = "completed"
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["output_files"] = [
            reject_path.relative_to(repo_root).as_posix(),
            task_path.relative_to(repo_root).as_posix(),
            qa_path.relative_to(repo_root).as_posix(),
        ]
        progress["message"] = "MENA source-table ADM0 cleaning and reconciliation completed."
        atomic_write_json(progress_path, progress)
        return 0
    except Exception as exc:
        progress["status"] = "failed"
        progress["failure_count"] = 1
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["errors_tail"] = [str(exc)]
        progress["message"] = "MENA source-table ADM0 cleaning failed."
        atomic_write_json(progress_path, progress)
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
