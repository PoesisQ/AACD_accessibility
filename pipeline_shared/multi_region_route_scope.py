from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
import time
from pathlib import Path
from typing import Callable, Dict, List, Sequence, Tuple
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
DEFAULT_AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared" / "route_automation" / "multi_region_20260730"
DEFAULT_MANIFEST = DEFAULT_AUTOMATION_ROOT / "multi_region_route_input_scope.csv"
DEFAULT_PROGRESS = DEFAULT_AUTOMATION_ROOT / "multi_region_route_input_scope.progress.json"
DEFAULT_QA = DEFAULT_AUTOMATION_ROOT / "multi_region_route_input_scope.qa.json"
DEFAULT_TIMEZONE_SOURCE = REPO_ROOT / "全球时区对照表.md"
DEFAULT_ROUTE_RUN_LABEL = "station_refresh_20260730"

REGION_SCOPE: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("Southwest_Pacific", ()),
    ("Southeast_Asia", ()),
    ("South_Asia", ()),
    ("Sub-Saharan", ()),
    ("Non_EU_European_countries", ()),
    ("USSR_Mongolia", ()),
    ("EU", ()),
    ("USA_Canada", ("CAN",)),
    ("Latin_America", ()),
)
EXCLUDED_ISO3 = {"PRK", "USA"}

REQUIRED_STATION_FIELDS = {
    "country_name",
    "country_code",
    "station_type",
    "station_id",
    "station_name",
    "station_lon",
    "station_lat",
    "station_address",
    "region_level_1",
    "region_level_2",
    "region_level_3",
    "source_station_table",
}
REQUIRED_SIMPOINT_FIELDS = {
    "country_name",
    "country_code",
    "origin_index",
    "origin_lon",
    "origin_lat",
    "origin_region_name",
    "origin_region_code",
    "origin_road_type",
    "source_pbf",
    "sample_domain_method",
}
NON_ROAD_SIMPOINT_TOKENS = {
    "",
    "adm0",
    "adm0_polygon",
    "adm0_polygon_fallback",
    "bbox",
    "bbox_fallback",
    "polygon",
    "polygon_fallback",
    "random",
    "uniform",
    "uniform_polygon",
}

FIELDS = [
    "task_key",
    "region_group",
    "country_code",
    "country_name",
    "station_type",
    "timezone_name",
    "window_start_local",
    "window_end_local",
    "queue_order",
    "origin_rows",
    "station_rows",
    "candidate_rows",
    "expected_http_requests",
    "expected_route_elements",
    "simpoints_csv",
    "simpoints_qa_json",
    "simpoints_sha256",
    "stations_csv",
    "stations_sha256",
    "matching_csv",
    "matching_sha256",
    "matching_progress_json",
    "matching_qa_json",
    "route_all_csv",
    "route_best_csv",
    "route_progress_json",
    "route_qa_json",
    "source_inventory_qa_json",
    "coverage_csv",
    "route_run_label",
    "status",
    "notes",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Freeze and validate the explicit nine-region station/simpoint scope before matching or paid routing."
    )
    parser.add_argument("--output-manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--timezone-source", type=Path, default=DEFAULT_TIMEZONE_SOURCE)
    parser.add_argument("--route-run-label", default=DEFAULT_ROUTE_RUN_LABEL)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_json(path: Path) -> Dict[str, object]:
    return json.loads(path.read_text(encoding="utf-8"))


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def parse_timezone_source(path: Path) -> Dict[str, str]:
    mappings: Dict[str, str] = {}
    conflicts: Dict[str, set[str]] = {}
    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if not raw_line.startswith("|"):
            continue
        cells = [cell.strip() for cell in raw_line.strip().strip("|").split("|")]
        if len(cells) < 3:
            continue
        iso3 = cells[1].strip().upper()
        timezone_cell = cells[2].strip()
        if not re.fullmatch(r"[A-Z]{3}", iso3):
            continue
        match = re.search(r"([A-Za-z_+-]+(?:/[A-Za-z0-9_+\-]+)+)", timezone_cell)
        if not match:
            continue
        timezone_name = match.group(1)
        ZoneInfo(timezone_name)
        if iso3 in mappings and mappings[iso3] != timezone_name:
            conflicts.setdefault(iso3, {mappings[iso3]}).add(timezone_name)
        else:
            mappings[iso3] = timezone_name
    if conflicts:
        raise ValueError(f"Conflicting IANA timezone rows: {conflicts}")
    return mappings


def safe_route_label(value: str) -> str:
    label = value.strip()
    if not label or Path(label).name != label or label in {".", ".."}:
        raise ValueError(f"Unsafe route run label: {value!r}")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", label):
        raise ValueError(f"Route run label contains unsupported characters: {value!r}")
    return label


def validate_simpoints(path: Path, qa_path: Path, iso3: str) -> Tuple[int, str, str]:
    qa = read_json(qa_path)
    if qa.get("status") != "completed" or int(qa.get("error_count") or 0) != 0:
        raise ValueError(f"{repo_rel(qa_path)} is not a clean completed simulated-point QA.")
    seen: set[int] = set()
    row_count = 0
    country_name = ""
    non_road_rows = 0
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        missing = sorted(REQUIRED_SIMPOINT_FIELDS - set(reader.fieldnames or []))
        if missing:
            raise KeyError(f"{repo_rel(path)} missing simulated-point fields: {missing}")
        for row in reader:
            row_count += 1
            row_iso = str(row["country_code"]).strip().upper()
            if row_iso != iso3:
                raise ValueError(f"{repo_rel(path)} contains country {row_iso}, expected {iso3}.")
            origin_index = int(float(str(row["origin_index"])))
            if origin_index in seen:
                raise ValueError(f"{repo_rel(path)} contains duplicate origin_index {origin_index}.")
            seen.add(origin_index)
            lon = float(row["origin_lon"])
            lat = float(row["origin_lat"])
            if not -180 <= lon <= 180 or not -90 <= lat <= 90:
                raise ValueError(f"{repo_rel(path)} contains an invalid origin coordinate.")
            road_type = str(row["origin_road_type"]).strip().lower()
            source_pbf = str(row["source_pbf"]).strip().lower()
            if (
                road_type in NON_ROAD_SIMPOINT_TOKENS
                or source_pbf in NON_ROAD_SIMPOINT_TOKENS
                or "fallback" in source_pbf
                or not source_pbf.endswith((".pbf", ".osm.pbf"))
            ):
                non_road_rows += 1
            country_name = country_name or str(row["country_name"]).strip()
    if row_count <= 0:
        raise ValueError(f"{repo_rel(path)} contains zero origins.")
    if int(qa.get("output_row_count") or -1) != row_count:
        raise ValueError(
            f"{repo_rel(path)} row count {row_count} disagrees with QA {qa.get('output_row_count')}."
        )
    if "point_count_final" in qa and int(qa.get("point_count_final") or -1) != row_count:
        raise ValueError(
            f"{repo_rel(path)} row count {row_count} disagrees with intended point_count_final "
            f"{qa.get('point_count_final')}."
        )
    progress_path = path.with_suffix(".progress.json")
    if not progress_path.is_file():
        raise FileNotFoundError(
            f"Simulated-point progress evidence is missing: {repo_rel(progress_path)}."
        )
    simpoint_progress = read_json(progress_path)
    if (
        simpoint_progress.get("status") != "completed"
        or int(simpoint_progress.get("total_items") or -1) != row_count
        or int(simpoint_progress.get("processed_items") or -1) != row_count
        or int(simpoint_progress.get("success_count") or -1) != row_count
        or int(simpoint_progress.get("failure_count") or 0) != 0
    ):
        raise ValueError(
            f"{repo_rel(progress_path)} is not terminal with the exact simulated-point row count."
        )
    if int(qa.get("points_outside_boundary_count") or 0) != 0:
        raise ValueError(f"{repo_rel(qa_path)} reports outside-ADM0 simulated origins.")
    if non_road_rows:
        raise ValueError(
            f"{repo_rel(path)} contains {non_road_rows}/{row_count} origins without road/PBF evidence."
        )
    measured_road_km = float(qa.get("osm_measured_road_length_km") or 0)
    measured_segments = int(qa.get("osm_road_segment_count") or 0)
    if measured_road_km <= 0 or measured_segments <= 0:
        raise ValueError(
            f"{repo_rel(qa_path)} does not prove positive OSM road length and segment counts."
        )
    return row_count, country_name, sha256_file(path)


def validate_stations(
    path: Path,
    iso3: str,
    station_type: str,
    expected_rows: int,
) -> Tuple[int, str]:
    seen: set[str] = set()
    row_count = 0
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        missing = sorted(REQUIRED_STATION_FIELDS - set(reader.fieldnames or []))
        if missing:
            raise KeyError(f"{repo_rel(path)} missing station fields: {missing}")
        for row in reader:
            row_count += 1
            row_iso = str(row["country_code"]).strip().upper()
            row_type = str(row["station_type"]).strip().upper()
            if row_iso != iso3 or row_type != station_type:
                raise ValueError(
                    f"{repo_rel(path)} contains {row_iso}/{row_type}, expected {iso3}/{station_type}."
                )
            station_id = str(row["station_id"]).strip()
            if not station_id or station_id in seen:
                raise ValueError(f"{repo_rel(path)} has a blank or duplicate station_id: {station_id!r}")
            seen.add(station_id)
            lon = float(row["station_lon"])
            lat = float(row["station_lat"])
            if not -180 <= lon <= 180 or not -90 <= lat <= 90:
                raise ValueError(f"{repo_rel(path)} contains an invalid station coordinate.")
    if row_count != expected_rows:
        raise ValueError(
            f"{repo_rel(path)} row count {row_count} disagrees with coverage {expected_rows}."
        )
    return row_count, sha256_file(path)


def progress_payload(
    *,
    started_at_utc: str,
    started_monotonic: float,
    total: int,
    processed: int,
    status: str,
    last_task: str,
    message: str,
    output_manifest: Path,
    qa_json: Path,
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    rate = processed / elapsed * 60.0 if elapsed > 0 else 0.0
    remaining = max(total - processed, 0)
    eta = int(remaining / (processed / elapsed)) if processed and elapsed > 0 else None
    return {
        "schema_version": "1.0",
        "task_id": f"multi_region_route_scope_{started_at_utc.replace(':', '-')}",
        "stage": "route_input_scope",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [
            repo_rel(REPO_ROOT / region / "Results" / "station_acquisition_coverage.csv")
            for region, _ in REGION_SCOPE
        ],
        "output_files": [repo_rel(output_manifest), repo_rel(qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": processed,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": last_task,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(rate, 3),
        "estimated_remaining_sec": eta,
        "checkpoint_files": [repo_rel(output_manifest)] if output_manifest.exists() else [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def discover_rows(
    timezones: Dict[str, str],
    route_run_label: str,
    on_task: Callable[[Sequence[Dict[str, object]]], None] | None = None,
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    queue_order = 0
    simpoint_cache: Dict[Tuple[str, str], Tuple[int, str, str]] = {}
    for region, allowed_subset in REGION_SCOPE:
        region_root = REPO_ROOT / region
        coverage_path = region_root / "Results" / "station_acquisition_coverage.csv"
        inventory_qa_path = region_root / "Results" / "source_inventory_validation.qa.json"
        inventory_qa = read_json(inventory_qa_path)
        if inventory_qa.get("status") != "completed" or int(inventory_qa.get("error_count") or 0) != 0:
            raise ValueError(f"{repo_rel(inventory_qa_path)} is not completed without errors.")
        allowed = set(allowed_subset)
        for coverage in read_csv(coverage_path):
            iso3 = str(coverage["country_code"]).strip().upper()
            station_type = str(coverage["station_type"]).strip().upper()
            valid_count = int(coverage["valid_station_count"])
            if allowed and iso3 not in allowed:
                continue
            if iso3 in EXCLUDED_ISO3:
                continue
            if coverage["status"] != "accepted_rows" or valid_count <= 0:
                continue
            if iso3 not in timezones:
                raise KeyError(f"No IANA timezone is documented in {repo_rel(DEFAULT_TIMEZONE_SOURCE)} for {iso3}.")
            queue_order += 1
            simpoints_path = region_root / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.csv"
            simpoints_qa_path = simpoints_path.with_suffix(".qa.json")
            stations_path = REPO_ROOT / str(coverage["merged_station_table"])
            matching_path = (
                region_root / iso3 / station_type / "Matching"
                / f"nearest_{iso3.lower()}_{station_type.lower()}_two.csv"
            )
            route_root = region_root / iso3 / station_type / "RouteCal" / route_run_label
            cache_key = (region, iso3)
            if cache_key not in simpoint_cache:
                simpoint_cache[cache_key] = validate_simpoints(
                    simpoints_path, simpoints_qa_path, iso3
                )
            origin_rows, country_name, simpoints_sha = simpoint_cache[cache_key]
            station_rows, stations_sha = validate_stations(
                stations_path, iso3, station_type, valid_count
            )
            candidate_rows = origin_rows * min(2, station_rows)
            task_key = f"{region}__{iso3}_{station_type}"
            rows.append(
                {
                    "task_key": task_key,
                    "region_group": region,
                    "country_code": iso3,
                    "country_name": country_name,
                    "station_type": station_type,
                    "timezone_name": timezones[iso3],
                    "window_start_local": "01:00",
                    "window_end_local": "05:00",
                    "queue_order": queue_order,
                    "origin_rows": origin_rows,
                    "station_rows": station_rows,
                    "candidate_rows": candidate_rows,
                    "expected_http_requests": origin_rows,
                    "expected_route_elements": candidate_rows,
                    "simpoints_csv": repo_rel(simpoints_path),
                    "simpoints_qa_json": repo_rel(simpoints_qa_path),
                    "simpoints_sha256": simpoints_sha,
                    "stations_csv": repo_rel(stations_path),
                    "stations_sha256": stations_sha,
                    "matching_csv": repo_rel(matching_path),
                    "matching_sha256": "",
                    "matching_progress_json": repo_rel(matching_path.with_suffix(".progress.json")),
                    "matching_qa_json": repo_rel(matching_path.with_suffix(".qa.json")),
                    "route_all_csv": repo_rel(
                        route_root / f"{iso3.lower()}_{station_type.lower()}_with_time_all.csv"
                    ),
                    "route_best_csv": repo_rel(
                        route_root / f"{iso3.lower()}_{station_type.lower()}_best_time.csv"
                    ),
                    "route_progress_json": repo_rel(
                        route_root / f"route_{iso3.lower()}_{station_type.lower()}_with_time.progress.json"
                    ),
                    "route_qa_json": repo_rel(
                        route_root / f"route_{iso3.lower()}_{station_type.lower()}_with_time.qa.json"
                    ),
                    "source_inventory_qa_json": repo_rel(inventory_qa_path),
                    "coverage_csv": repo_rel(coverage_path),
                    "route_run_label": route_run_label,
                    "status": "inputs_validated",
                    "notes": "explicit_positive_coverage;current_station_and_simpoint_hashes_frozen",
                }
            )
            if on_task is not None:
                on_task(rows)
    return rows


def main() -> None:
    args = parse_args()
    route_run_label = safe_route_label(args.route_run_label)
    timezones = parse_timezone_source(args.timezone_source)
    preliminary_total = 0
    for region, allowed_subset in REGION_SCOPE:
        allowed = set(allowed_subset)
        coverage_path = REPO_ROOT / region / "Results" / "station_acquisition_coverage.csv"
        preliminary_total += sum(
            1
            for row in read_csv(coverage_path)
            if (not allowed or row["country_code"].strip().upper() in allowed)
            and row["country_code"].strip().upper() not in EXCLUDED_ISO3
            and row["status"] == "accepted_rows"
            and int(row["valid_station_count"]) > 0
        )
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=preliminary_total,
            processed=0,
            status="running",
            last_task="",
            message=f"Validating {preliminary_total} explicit station/simpoint tasks.",
            output_manifest=args.output_manifest,
            qa_json=args.qa_json,
        ),
    )

    def checkpoint(partial_rows: Sequence[Dict[str, object]]) -> None:
        write_csv(args.output_manifest, FIELDS, partial_rows)
        atomic_write_json(
            args.progress_json,
            progress_payload(
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                total=preliminary_total,
                processed=len(partial_rows),
                status="running",
                last_task=str(partial_rows[-1]["task_key"]),
                message=f"Validated {len(partial_rows)}/{preliminary_total} explicit tasks.",
                output_manifest=args.output_manifest,
                qa_json=args.qa_json,
            ),
        )

    rows = discover_rows(timezones, route_run_label, checkpoint)
    write_csv(args.output_manifest, FIELDS, rows)
    task_keys = [str(row["task_key"]) for row in rows]
    if len(task_keys) != len(set(task_keys)):
        raise ValueError("Duplicate multi-region task keys detected.")
    if len(rows) != preliminary_total:
        raise ValueError(f"Task-count drift: expected {preliminary_total}, built {len(rows)}.")
    if any(str(row["country_code"]) in EXCLUDED_ISO3 for row in rows):
        raise ValueError("USA or PRK entered the explicit route scope.")
    expected_regions = {region for region, _ in REGION_SCOPE}
    actual_regions = {str(row["region_group"]) for row in rows}
    if actual_regions != expected_regions:
        raise ValueError(f"Region scope mismatch: expected={expected_regions}, actual={actual_regions}")

    total_origins = sum(int(row["origin_rows"]) for row in rows)
    total_stations = sum(int(row["station_rows"]) for row in rows)
    total_candidates = sum(int(row["candidate_rows"]) for row in rows)
    countries = {(str(row["region_group"]), str(row["country_code"])) for row in rows}
    qa = {
        "schema_version": "1.0",
        "task_id": f"multi_region_route_scope_{started_at_utc.replace(':', '-')}",
        "stage": "route_input_scope",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": sorted(
            {
                str(row["coverage_csv"])
                for row in rows
            }
            | {str(row["source_inventory_qa_json"]) for row in rows}
            | {repo_rel(args.timezone_source)}
        ),
        "output_files": [repo_rel(args.output_manifest)],
        "input_row_count": len(rows),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "task_count": len(rows),
        "country_count": len(countries),
        "region_count": len(actual_regions),
        "origin_task_rows": total_origins,
        "station_rows_across_tasks": total_stations,
        "candidate_rows": total_candidates,
        "expected_http_requests": total_origins,
        "expected_route_elements": total_candidates,
        "excluded_country_codes": sorted(EXCLUDED_ISO3),
        "route_run_label": route_run_label,
        "task_manifest_sha256": sha256_file(args.output_manifest),
        "timezone_source": repo_rel(args.timezone_source),
        "window_start_local": "01:00",
        "window_end_local": "05:00",
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Scope is derived only from current accepted positive rows in the nine explicit regional coverage files.",
            "USA and PRK are hard exclusions; Canada is the only USA_Canada country admitted.",
            "Every station and simulated-point CSV was schema-, identity-, coordinate-, row-count-, QA-, and SHA-256-validated.",
            "IANA timezones come from the repository global timezone table and are validated by zoneinfo.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(rows),
            processed=len(rows),
            status="completed",
            last_task=task_keys[-1],
            message=(
                f"Validated {len(rows)} tasks, {total_origins} task-origins, "
                f"and {total_candidates} route elements."
            ),
            output_manifest=args.output_manifest,
            qa_json=args.qa_json,
        ),
    )


if __name__ == "__main__":
    main()
