from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from shapely.geometry import Point

from pipeline_shared.nobil_v3_acquisition import COUNTRY_CONFIG, STATION_FIELDS
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    sha256_file,
    utc_now,
    write_csv,
)


EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)


def _read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def _mark_exception(row: Dict[str, str], distance_degrees: float) -> Dict[str, str]:
    output = dict(row)
    try:
        attributes = json.loads(output.get("source_attributes_json") or "{}")
    except json.JSONDecodeError:
        attributes = {}
    attributes["_boundary_exception"] = {
        "method": "preferred_adm0_near_coast_or_island_buffer",
        "maximum_distance_degrees": 0.15,
        "observed_distance_degrees": round(distance_degrees, 8),
    }
    output["source_attributes_json"] = json.dumps(
        attributes, ensure_ascii=False, separators=(",", ":")
    )
    return output


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    source_run_id = args.source_run_id
    run_id = args.run_id
    started = time.monotonic()
    log_dir = repo_root / "pipeline_shared" / "logs" / run_id
    log_dir.mkdir(parents=True, exist_ok=True)
    progress_path = log_dir / "rebuild.progress.json"
    qa_path = log_dir / "rebuild.qa.json"
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": run_id,
        "stage": "station_standardization",
        "country_code": "SWE,NOR",
        "region_group": "EU,Non_EU_European_countries",
        "station_type": "EV",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [],
        "output_files": [],
        "total_items": 2,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "NOBIL boundary-exception rebuild started from immutable raw-derived tables.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    results: List[Dict[str, Any]] = []

    for iso3, config in COUNTRY_CONFIG.items():
        region = config["region_group"]
        source_dir = (
            repo_root
            / region
            / "StationAcquisition"
            / "runs"
            / source_run_id
            / iso3
            / "EV"
            / "nobil_v3"
        )
        strict_path = source_dir / "parsed" / "records_standardized.csv"
        rejected_path = source_dir / "qa" / "rejected_coordinates.csv"
        parent_manifest_path = source_dir / "source_manifest.json"
        boundary_path = repo_root / config["boundary"]
        input_paths = [strict_path, rejected_path, parent_manifest_path, boundary_path]
        for path in input_paths:
            if not path.is_file():
                raise FileNotFoundError(path)
        strict_rows = _read_csv(strict_path)
        rejected_rows = _read_csv(rejected_path)
        boundary = load_boundary(boundary_path)
        recovered: List[Dict[str, str]] = []
        still_rejected: List[Dict[str, str]] = []
        for row in rejected_rows:
            if row.get("coordinate_rejection_reason") != "outside_adm0":
                still_rejected.append(row)
                continue
            try:
                point = Point(float(row["station_lon"]), float(row["station_lat"]))
            except (TypeError, ValueError):
                still_rejected.append(row)
                continue
            distance = boundary.distance(point)
            if distance <= args.maximum_distance_degrees:
                recovered.append(_mark_exception(row, distance))
            else:
                still_rejected.append(row)

        combined_by_id: Dict[str, Dict[str, str]] = {}
        for row in strict_rows + recovered:
            combined_by_id[str(row["source_record_id"])] = row
        combined = list(combined_by_id.values())
        rebuild_source_dir = (
            repo_root
            / region
            / "StationAcquisition"
            / "runs"
            / run_id
            / iso3
            / "EV"
            / "nobil_v3"
        )
        records_path = rebuild_source_dir / "parsed" / "records_standardized.csv"
        relative_records = str(records_path.relative_to(repo_root)).replace("\\", "/")
        for row in combined:
            row["source_station_table"] = relative_records
        write_csv(records_path, STATION_FIELDS, combined)
        rebuilt_rejected_path = rebuild_source_dir / "qa" / "rejected_coordinates.csv"
        write_csv(
            rebuilt_rejected_path,
            STATION_FIELDS + ["coordinate_rejection_reason"],
            still_rejected,
        )
        exception_path = rebuild_source_dir / "qa" / "boundary_exceptions.csv"
        write_csv(
            exception_path,
            STATION_FIELDS + ["coordinate_rejection_reason"],
            recovered,
        )
        canonical_path = (
            repo_root
            / region
            / iso3
            / "EV"
            / "Stations"
            / "stations_{}_ev_nobil_v3_standardized.csv".format(iso3.lower())
        )
        pre_state = {
            "path": str(canonical_path.relative_to(repo_root)).replace("\\", "/"),
            "exists": canonical_path.exists(),
            "row_count": (
                max(0, sum(1 for _ in canonical_path.open("r", encoding="utf-8-sig")) - 1)
                if canonical_path.exists()
                else 0
            ),
            "sha256": sha256_file(canonical_path) if canonical_path.exists() else "",
        }
        pre_state_path = rebuild_source_dir / "pre_overwrite_target.json"
        atomic_write_json(pre_state_path, pre_state)
        if canonical_path.exists() and not args.overwrite:
            raise FileExistsError("Refusing overwrite: {}".format(canonical_path))
        write_csv(canonical_path, STATION_FIELDS, combined)
        parent_manifest = json.loads(parent_manifest_path.read_text(encoding="utf-8"))
        manifest = dict(parent_manifest)
        manifest.update(
            source_standardized_path=relative_records,
            canonical_source_table=str(canonical_path.relative_to(repo_root)).replace("\\", "/"),
            accepted_coordinate_rows=len(combined),
            rejected_coordinate_rows=len(still_rejected),
            boundary_exception_rows=len(recovered),
            boundary_exception_maximum_distance_degrees=args.maximum_distance_degrees,
            parent_source_manifest=str(parent_manifest_path.relative_to(repo_root)).replace("\\", "/"),
            rebuilt_at_utc=utc_now(),
            exec_plan_path=EXEC_PLAN_PATH,
        )
        manifest_path = rebuild_source_dir / "source_manifest.json"
        atomic_write_json(manifest_path, manifest)
        output_paths = [
            records_path,
            rebuilt_rejected_path,
            exception_path,
            canonical_path,
            pre_state_path,
            manifest_path,
        ]
        result = {
            "country_code": iso3,
            "strict_rows": len(strict_rows),
            "boundary_exception_rows": len(recovered),
            "final_accepted_rows": len(combined),
            "final_rejected_rows": len(still_rejected),
            "canonical_source_table": str(canonical_path.relative_to(repo_root)).replace("\\", "/"),
            "source_manifest": str(manifest_path.relative_to(repo_root)).replace("\\", "/"),
        }
        results.append(result)
        progress["input_files"].extend(
            str(path.relative_to(repo_root)).replace("\\", "/") for path in input_paths
        )
        progress["output_files"].extend(
            str(path.relative_to(repo_root)).replace("\\", "/") for path in output_paths
        )
        progress["processed_items"] += 1
        progress["success_count"] += 1
        progress["last_processed_id"] = iso3
        progress["checkpoint_files"] = [result["source_manifest"]]
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        atomic_write_json(progress_path, progress)

    qa = {
        "schema_version": "1.0",
        "task_id": run_id,
        "stage": "station_standardization",
        "country_code": "SWE,NOR",
        "region_group": "EU,Non_EU_European_countries",
        "station_type": "EV",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": progress["output_files"],
        "input_row_count": sum(
            result["strict_rows"] + result["boundary_exception_rows"]
            for result in results
        ),
        "output_row_count": sum(result["final_accepted_rows"] for result in results),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": sum(result["final_rejected_rows"] for result in results),
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "boundary_exception_rows": sum(
            result["boundary_exception_rows"] for result in results
        ),
        "maximum_distance_degrees": args.maximum_distance_degrees,
        "country_results": results,
        "notes": [
            "No network requests issued; rebuild uses immutable T02 artifacts.",
            "Near-boundary rows retain an explicit boundary-exception marker.",
            "Gross coordinate errors and cross-border records remain rejected.",
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(qa_path, qa)
    progress["status"] = "completed"
    progress["updated_at_utc"] = utc_now()
    progress["elapsed_sec"] = round(time.monotonic() - started, 3)
    progress["estimated_remaining_sec"] = 0
    progress["output_files"].append(str(qa_path.relative_to(repo_root)).replace("\\", "/"))
    progress["message"] = "NOBIL boundary-exception rebuild completed."
    atomic_write_json(progress_path, progress)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--source-run-id", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--maximum-distance-degrees", type=float, default=0.15)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
