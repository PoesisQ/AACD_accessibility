from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Sequence


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


REGION_GROUP = "MiddleEast_NorthAfrica"
SCRIPT_PATH = REPO_ROOT / "pipeline_shared" / "analyze_routecal_time.py"
LOG_DIR = REPO_ROOT / "pipeline_shared" / "logs"
MANIFEST_CSV = LOG_DIR / "mena_google_route_scheduler_manifest.csv"
PROGRESS_JSON = LOG_DIR / "mena_time_analysis_batch.progress.json"
QA_JSON = LOG_DIR / "mena_time_analysis_batch.qa.json"
TASK_MANIFEST_CSV = LOG_DIR / "mena_time_analysis_batch_manifest.csv"
REQUIRED_PNGS = (
    "distribution_pdf_curve.png",
    "region_map_mean_drive_time.png",
)
MANIFEST_FIELDS = [
    "task_key",
    "country_code",
    "station_type",
    "analysis_status",
    "boundary_geojson",
    "boundary_code_field",
    "boundary_name_field",
    "boundary_name_eng_field",
    "all_csv",
    "best_csv",
    "time_analysis_dir",
    "analysis_progress_json",
    "analysis_qa_json",
    "missing_files",
    "notes",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Stage 4 time analysis and map generation for completed route tasks.")
    parser.add_argument("--manifest-csv", type=Path, default=MANIFEST_CSV)
    parser.add_argument("--progress-json", type=Path, default=PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=QA_JSON)
    parser.add_argument("--task-manifest-csv", type=Path, default=TASK_MANIFEST_CSV)
    parser.add_argument("--countries", nargs="*", default=[])
    parser.add_argument("--region-group", default=REGION_GROUP)
    parser.add_argument("--status-column", default="route_status")
    parser.add_argument("--all-csv-column", default="output_all_csv")
    parser.add_argument("--best-csv-column", default="output_best_csv")
    parser.add_argument("--exclude-station-types", nargs="*", default=[])
    parser.add_argument("--exec-plan-path", default="")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def read_manifest(
    path: Path,
    countries: Sequence[str],
    status_column: str,
    excluded_station_types: Sequence[str],
) -> List[Dict[str, str]]:
    allowed = {item.strip().upper() for item in countries if item.strip()}
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    excluded = {item.strip().upper() for item in excluded_station_types if item.strip()}
    filtered = [
        row for row in rows
        if row.get(status_column) == "completed"
        and row.get("station_type", "").upper() not in excluded
    ]
    if allowed:
        filtered = [row for row in filtered if row.get("country_code", "").upper() in allowed]
    return filtered


def detect_boundary_file(country_code: str, region_group: str) -> Path | None:
    district_dir = REPO_ROOT / region_group / country_code / "MapData" / "DistrictEdge"
    preferred = district_dir / f"geoboundaries_gbopen_{country_code.lower()}_adm1.geojson"
    if preferred.exists():
        return preferred
    candidates = sorted(district_dir.glob("*.geojson"))
    return candidates[0] if candidates else None


def detect_boundary_fields(boundary_path: Path) -> tuple[str, str, str]:
    data = json.loads(boundary_path.read_text(encoding="utf-8"))
    features = data.get("features", [])
    if not features:
        raise RuntimeError(f"No features found in boundary file: {repo_rel(boundary_path)}")
    properties = features[0].get("properties", {})

    def pick(candidates: Sequence[str], label: str) -> str:
        for candidate in candidates:
            if candidate in properties:
                return candidate
        raise RuntimeError(
            f"Could not detect {label} field in {repo_rel(boundary_path)}. Available keys: {sorted(properties)}"
        )

    code_field = pick(["shapeID", "shapeISO", "code", "region_code", "id"], "region code")
    name_field = pick(["shapeName", "name", "NAME_1", "region_name"], "region name")
    name_eng_field = "shapeName" if "shapeName" in properties else name_field
    return code_field, name_field, name_eng_field


def build_progress(
    *,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    input_files: Sequence[str],
    output_files: Sequence[str],
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    last_processed_id: str,
    checkpoint_files: Sequence[str],
    errors_tail: Sequence[Dict[str, object]],
    status: str,
    message: str,
    region_group: str,
    exec_plan_path: str,
) -> Dict[str, object]:
    elapsed_sec = max(0.0, time.time() - started_monotonic)
    rate_per_min = (processed_items / elapsed_sec * 60.0) if processed_items > 0 and elapsed_sec > 0 else 0.0
    remaining = max(total_items - processed_items, 0)
    estimated_remaining_sec = int(remaining / (processed_items / elapsed_sec)) if processed_items > 0 and elapsed_sec > 0 else None
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "time_analysis_batch",
        "country_code": "MULTI",
        "region_group": region_group,
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": list(input_files),
        "output_files": list(output_files),
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": failure_count,
        "skipped_count": 0,
        "last_processed_id": last_processed_id,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed_sec, 2),
        "rate_per_min": round(rate_per_min, 3),
        "estimated_remaining_sec": estimated_remaining_sec,
        "checkpoint_files": list(checkpoint_files),
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
        "exec_plan_path": exec_plan_path,
    }


def run_analysis(
    row: Dict[str, str],
    boundary_path: Path,
    code_field: str,
    name_field: str,
    name_eng_field: str,
    *,
    region_group: str,
    all_csv_column: str,
    best_csv_column: str,
) -> None:
    country_code = row["country_code"]
    station_type = row["station_type"]
    all_csv = REPO_ROOT / row[all_csv_column]
    best_csv = REPO_ROOT / row[best_csv_column]
    output_dir = best_csv.parent / "TimeAnalysis"
    country_name = country_code
    cmd = [
        sys.executable,
        str(SCRIPT_PATH),
        "--all-csv",
        str(all_csv),
        "--best-csv",
        str(best_csv),
        "--output-dir",
        str(output_dir),
        "--boundary-geojson",
        str(boundary_path),
        "--dataset-label",
        f"{country_code} {station_type}",
        "--country-name",
        country_name,
        "--boundary-code-field",
        code_field,
        "--boundary-name-field",
        name_field,
        "--boundary-name-eng-field",
        name_eng_field,
        "--country-code",
        country_code,
        "--region-group",
        region_group,
        "--station-type",
        station_type,
    ]
    subprocess.run(cmd, cwd=REPO_ROOT, check=True)


def main() -> None:
    args = parse_args()
    manifest_rows = read_manifest(
        args.manifest_csv,
        args.countries,
        args.status_column,
        args.exclude_station_types,
    )
    task_id = f"{args.region_group.lower()}_time_analysis_batch_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    errors_tail: List[Dict[str, object]] = []
    task_rows: List[Dict[str, object]] = []

    input_files = [repo_rel(args.manifest_csv)]
    output_files = [repo_rel(args.task_manifest_csv), repo_rel(args.qa_json)]
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            input_files=input_files,
            output_files=output_files,
            total_items=len(manifest_rows),
            processed_items=0,
            success_count=0,
            failure_count=0,
            last_processed_id="",
            checkpoint_files=[],
            errors_tail=[],
            status="running",
            message=f"Preparing Stage 4 analysis for {len(manifest_rows)} completed route tasks.",
            region_group=args.region_group,
            exec_plan_path=args.exec_plan_path,
        ),
    )

    for index, row in enumerate(manifest_rows, start=1):
        task_key = row["task_key"]
        country_code = row["country_code"]
        station_type = row["station_type"]
        best_csv_path = REPO_ROOT / row[args.best_csv_column]
        output_dir = best_csv_path.parent / "TimeAnalysis"
        analysis_progress_json = output_dir / f"analysis_{country_code.lower()}_{station_type.lower()}.progress.json"
        analysis_qa_json = output_dir / f"analysis_{country_code.lower()}_{station_type.lower()}.qa.json"
        entry = {
            "task_key": task_key,
            "country_code": country_code,
            "station_type": station_type,
            "analysis_status": "pending",
            "boundary_geojson": "",
            "boundary_code_field": "",
            "boundary_name_field": "",
            "boundary_name_eng_field": "",
            "all_csv": row[args.all_csv_column],
            "best_csv": row[args.best_csv_column],
            "time_analysis_dir": repo_rel(output_dir),
            "analysis_progress_json": repo_rel(analysis_progress_json),
            "analysis_qa_json": repo_rel(analysis_qa_json),
            "missing_files": "",
            "notes": "",
        }
        try:
            boundary_path = detect_boundary_file(country_code, args.region_group)
            if boundary_path is None:
                raise FileNotFoundError(f"Missing ADM1 boundary GeoJSON under {args.region_group}/{country_code}/MapData/DistrictEdge")
            code_field, name_field, name_eng_field = detect_boundary_fields(boundary_path)
            entry["boundary_geojson"] = repo_rel(boundary_path)
            entry["boundary_code_field"] = code_field
            entry["boundary_name_field"] = name_field
            entry["boundary_name_eng_field"] = name_eng_field

            run_analysis(
                row,
                boundary_path,
                code_field,
                name_field,
                name_eng_field,
                region_group=args.region_group,
                all_csv_column=args.all_csv_column,
                best_csv_column=args.best_csv_column,
            )

            missing_outputs = [
                name
                for name in REQUIRED_PNGS
                if not (output_dir / name).exists() or (output_dir / name).stat().st_size <= 0
            ]
            if missing_outputs:
                raise RuntimeError(f"Missing required visualization outputs: {missing_outputs}")
            entry["analysis_status"] = "completed"
        except Exception as exc:
            entry["analysis_status"] = "failed"
            entry["notes"] = str(exc)
            errors_tail.append({"task": task_key, "error": str(exc)})
        task_rows.append(entry)
        write_csv(args.task_manifest_csv, MANIFEST_FIELDS, task_rows)
        atomic_write_json(
            args.progress_json,
            build_progress(
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                input_files=input_files,
                output_files=output_files,
                total_items=len(manifest_rows),
                processed_items=index,
                success_count=sum(1 for item in task_rows if item["analysis_status"] == "completed"),
                failure_count=sum(1 for item in task_rows if item["analysis_status"] == "failed"),
                last_processed_id=task_key,
                checkpoint_files=[repo_rel(args.task_manifest_csv)],
                errors_tail=errors_tail,
                status="running",
                message=f"Processed {index}/{len(manifest_rows)} Stage 4 analysis tasks.",
                region_group=args.region_group,
                exec_plan_path=args.exec_plan_path,
            ),
        )

    success_count = sum(1 for item in task_rows if item["analysis_status"] == "completed")
    failure_count = sum(1 for item in task_rows if item["analysis_status"] == "failed")
    final_status = "completed" if failure_count == 0 else "failed"
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            input_files=input_files,
            output_files=output_files,
            total_items=len(manifest_rows),
            processed_items=len(manifest_rows),
            success_count=success_count,
            failure_count=failure_count,
            last_processed_id=task_rows[-1]["task_key"] if task_rows else "",
            checkpoint_files=[repo_rel(args.task_manifest_csv)],
            errors_tail=errors_tail,
            status=final_status,
            message=f"Completed Stage 4 analysis batch with {success_count} successes and {failure_count} failures.",
            region_group=args.region_group,
            exec_plan_path=args.exec_plan_path,
        ),
    )

    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "visualization_batch",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "created_at_utc": timestamp_utc(),
        "input_files": input_files,
        "output_files": [repo_rel(args.task_manifest_csv)],
        "input_row_count": len(manifest_rows),
        "output_row_count": len(task_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": failure_count,
        "error_count": 0,
        "notes": [
            "Each completed route task was analyzed into RouteCal/TimeAnalysis using the available ADM1 boundary GeoJSON.",
            "GeoBoundaries ADM1 files are auto-detected from MapData/DistrictEdge and use shapeID/shapeName fields when present.",
            "Tasks without valid ADM1 boundaries are recorded as failed in the batch manifest so they can be retried after boundary data is added.",
        ],
        "plot_files_created": [repo_rel(REPO_ROOT / item["time_analysis_dir"] / "distribution_pdf_curve.png") for item in task_rows if item["analysis_status"] == "completed"],
        "map_files_created": [repo_rel(REPO_ROOT / item["time_analysis_dir"] / name) for item in task_rows if item["analysis_status"] == "completed" for name in REQUIRED_PNGS[1:]],
        "non_empty_output_files": [repo_rel(args.task_manifest_csv)] if args.task_manifest_csv.exists() else [],
        "missing_region_count": 0,
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(args.qa_json, qa_payload)

    if failure_count:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
