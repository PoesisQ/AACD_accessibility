"""Regenerate exact-scope polygon fallback origins from local OSM road PBFs."""

from __future__ import annotations

import argparse
import csv
import gc
import hashlib
import json
import random
import shutil
import sys
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any, DefaultDict, Dict, List, Sequence


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.mena_prepare_stage2_stage3 import (
    PackageLengthCollector,
    PackagePointSampler,
    SIMPOINT_FIELDS,
    SIMPOINT_STATS_FIELDS,
)


AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
DEFAULT_MANIFEST = AUTOMATION_ROOT / "multi_region_simpoint_road_recovery_manifest.csv"
DEFAULT_EXECUTION = AUTOMATION_ROOT / "multi_region_simpoint_road_recovery_execution.csv"
DEFAULT_PROGRESS = DEFAULT_EXECUTION.with_suffix(".progress.json")
DEFAULT_QA = DEFAULT_EXECUTION.with_suffix(".qa.json")
DEFAULT_BACKUP_ROOT = REPO_ROOT / ".agent/backups/20260730_simpoint_road_recovery"
DEFAULT_INDEX_ROOT = AUTOMATION_ROOT / "osmium_indexes"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
DEFAULT_SEED = 20260730
MIN_FILE_INDEX_FREE_BYTES = 8 * 1024**3
FILE_INDEX_PBF_MULTIPLIER = 4
ROAD_INDEX_TYPES = {
    "dense_file_array",
    "dense_mem_array",
    "flex_mem",
    "sparse_file_array",
    "sparse_mem_array",
    "sparse_mem_map",
}
FALLBACK_TOKENS = {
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
EXECUTION_FIELDS = [
    "recovery_key",
    "region_group",
    "country_code",
    "status",
    "pbf_path",
    "pbf_size_bytes",
    "pbf_sha256",
    "index_type",
    "expected_point_rows",
    "before_point_rows",
    "before_simpoints_sha256",
    "after_point_rows",
    "after_simpoints_sha256",
    "osm_measured_road_length_km",
    "osm_road_segment_count",
    "backup_files",
    "output_files",
    "error",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--execution-csv", type=Path, default=DEFAULT_EXECUTION)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--backup-root", type=Path, default=DEFAULT_BACKUP_ROOT)
    parser.add_argument("--index-root", type=Path, default=DEFAULT_INDEX_ROOT)
    parser.add_argument("--country", action="append", default=[])
    parser.add_argument("--region-group", action="append", default=[])
    parser.add_argument("--index-type", choices=sorted(ROAD_INDEX_TYPES), default="sparse_file_array")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--force-regenerate-valid", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def count_csv_rows(path: Path) -> int:
    if not path.is_file():
        return 0
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(4 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def cleanup_index(path: Path, retries: int = 25) -> bool:
    for attempt in range(retries):
        if not path.exists():
            return True
        try:
            path.unlink()
        except OSError:
            gc.collect()
            time.sleep(min(0.2 * (attempt + 1), 1.0))
    return not path.exists()


def required_file_index_free_bytes(pbf_size_bytes: int) -> int:
    return max(
        MIN_FILE_INDEX_FREE_BYTES,
        int(pbf_size_bytes) * FILE_INDEX_PBF_MULTIPLIER,
    )


def is_fatal_index_infrastructure_error(exc: BaseException) -> bool:
    message = str(exc).strip().lower()
    return any(
        token in message
        for token in (
            "insufficient free space on explicit osmium index volume",
            "could not resize file",
            "no space left on device",
            "disk full",
            "printer is out of paper",
        )
    )


def apply_with_explicit_index(
    handler: object,
    *,
    pbf_path: Path,
    args: argparse.Namespace,
    task_id: str,
    pass_label: str,
    package_index_paths: List[Path],
) -> None:
    index_config = args.index_type
    index_path: Path | None = None
    if args.index_type in {"dense_file_array", "sparse_file_array"}:
        index_root = args.index_root.resolve()
        index_root.mkdir(parents=True, exist_ok=True)
        free_bytes = shutil.disk_usage(index_root).free
        required_free = required_file_index_free_bytes(pbf_path.stat().st_size)
        if free_bytes < required_free:
            raise RuntimeError(
                "Insufficient free space on explicit osmium index volume: "
                f"free={free_bytes}, required={required_free}, "
                f"index_root={repo_rel(index_root)}."
            )
        token = hashlib.sha256(repo_rel(pbf_path).encode("utf-8")).hexdigest()[:12]
        index_path = index_root / f"{task_id}_{token}_{pass_label}.idx"
        resolved = index_path.resolve()
        if index_root not in resolved.parents:
            raise ValueError(f"Unsafe osmium index path: {resolved}")
        if resolved.exists():
            raise FileExistsError(f"Stale osmium index path exists: {repo_rel(resolved)}")
        index_config = f"{args.index_type},{resolved.as_posix()}"
        package_index_paths.append(resolved)
    handler.apply_file(str(pbf_path), locations=True, idx=index_config)


def load_boundary(region: str, iso3: str):
    path = (
        REPO_ROOT
        / region
        / iso3
        / "MapData"
        / "Basemap"
        / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"
    )
    payload = json.loads(path.read_text(encoding="utf-8"))
    geometries = [
        shape(feature["geometry"])
        for feature in payload.get("features", [])
        if feature.get("geometry")
    ]
    geometries = [item if item.is_valid else item.buffer(0) for item in geometries]
    if not geometries:
        raise ValueError(f"No usable ADM0 geometry in {repo_rel(path)}.")
    geometry = unary_union(geometries)
    return path, geometry, prep(geometry), geometry.bounds


def source_is_road_valid(simpoints: Path, qa_path: Path) -> bool:
    stats_path = simpoints.with_name(f"{simpoints.stem}_stats.csv")
    if (
        not simpoints.is_file()
        or not stats_path.is_file()
        or not qa_path.is_file()
    ):
        return False
    try:
        qa = json.loads(qa_path.read_text(encoding="utf-8"))
        if qa.get("status") != "completed" or int(qa.get("error_count") or 0):
            return False
        if float(qa.get("osm_measured_road_length_km") or 0) <= 0:
            return False
        if int(qa.get("osm_road_segment_count") or 0) <= 0:
            return False
        with simpoints.open("r", encoding="utf-8-sig", newline="") as handle:
            rows = list(csv.DictReader(handle))
        if not rows or int(qa.get("output_row_count") or -1) != len(rows):
            return False
        if int(qa.get("point_count_final") or -1) != len(rows):
            return False
        return all(
            str(row.get("origin_road_type") or "").strip().lower()
            not in FALLBACK_TOKENS
            and str(row.get("source_pbf") or "").strip().lower()
            not in FALLBACK_TOKENS
            and "fallback"
            not in str(row.get("source_pbf") or "").strip().lower()
            for row in rows
        )
    except (OSError, ValueError, TypeError):
        return False


def country_progress_is_complete(progress_path: Path, expected: int) -> bool:
    if not progress_path.is_file():
        return False
    try:
        progress = json.loads(progress_path.read_text(encoding="utf-8"))
        return bool(
            progress.get("status") == "completed"
            and int(progress.get("total_items") or -1) == expected
            and int(progress.get("processed_items") or -1) == expected
            and int(progress.get("success_count") or -1) == expected
            and int(progress.get("failure_count") or 0) == 0
        )
    except (OSError, ValueError, TypeError):
        return False


def select_inside_road_points(
    points: Sequence[Dict[str, object]],
    boundary_prepared: object,
    *,
    expected: int,
    seed: int,
) -> tuple[List[Dict[str, object]], int]:
    inside_points = [
        point
        for point in points
        if boundary_prepared.covers(
            Point(float(point["origin_lon"]), float(point["origin_lat"]))
        )
    ]
    rejected_outside = len(points) - len(inside_points)
    if len(inside_points) < expected:
        raise RuntimeError(
            f"Only {len(inside_points)}/{expected} oversampled road points were inside ADM0."
        )
    return random.Random(seed).sample(inside_points, expected), rejected_outside


def backup_file(source: Path, backup_root: Path) -> Path:
    target = backup_root / source.resolve().relative_to(REPO_ROOT.resolve())
    if target.exists():
        source_hash = sha256_file(source)
        if sha256_file(target) == source_hash:
            return target
        target = target.with_name(f"{target.name}.{source_hash[:12]}")
        if target.exists():
            if sha256_file(target) != source_hash:
                raise FileExistsError(
                    f"Versioned backup collision with different content: {repo_rel(target)}"
                )
            return target
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, target)
    if sha256_file(target) != sha256_file(source):
        raise IOError(f"Backup hash mismatch for {repo_rel(source)}.")
    return target


def progress_payload(
    *,
    args: argparse.Namespace,
    task_id: str,
    started_at: str,
    started: float,
    total: int,
    processed: int,
    succeeded: int,
    failed: int,
    skipped: int,
    status: str,
    last_id: str,
    message: str,
    current_pbf: str = "",
    errors: Sequence[str] = (),
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simulated_points_road_recovery",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "ALL",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.manifest)],
        "output_files": [repo_rel(args.execution_csv), repo_rel(args.qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": succeeded,
        "failure_count": failed,
        "skipped_count": skipped,
        "last_processed_id": last_id,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(processed / elapsed * 60.0, 3) if processed and elapsed else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.execution_csv)] if args.execution_csv.exists() else [],
        "errors_tail": list(errors)[-10:],
        "message": message,
        "current_pbf": current_pbf,
        "index_type": args.index_type,
        "index_root": repo_rel(args.index_root),
        "exec_plan_path": args.exec_plan_path,
    }


def write_country_progress(
    state: Dict[str, Any],
    args: argparse.Namespace,
    status: str,
    processed: int,
    message: str,
    error: str = "",
) -> None:
    elapsed = max(time.monotonic() - state["started_monotonic"], 0.0)
    total = int(state["expected_points"])
    atomic_write_json(
        state["progress_path"],
        {
            "schema_version": "1.0",
            "task_id": state["task_id"],
            "stage": "simulated_points",
            "country_code": state["country_code"],
            "region_group": state["region_group"],
            "station_type": "ALL",
            "status": status,
            "started_at_utc": state["started_at_utc"],
            "updated_at_utc": timestamp_utc(),
            "input_files": [repo_rel(state["pbf_path"]), repo_rel(state["boundary_path"])],
            "output_files": [repo_rel(state["simpoints_path"]), repo_rel(state["stats_path"])],
            "total_items": total,
            "processed_items": processed,
            "success_count": processed if status != "failed" else 0,
            "failure_count": 1 if status == "failed" else 0,
            "skipped_count": 0,
            "last_processed_id": state["country_code"],
            "last_origin_index": processed - 1 if processed else None,
            "last_station_id": "",
            "elapsed_sec": round(elapsed, 2),
            "rate_per_min": round(processed / elapsed * 60.0, 3) if processed and elapsed else 0.0,
            "estimated_remaining_sec": None,
            "checkpoint_files": [],
            "errors_tail": [error] if error else [],
            "message": message,
            "sampling_method": "osm",
            "index_type": args.index_type,
            "index_root": repo_rel(args.index_root),
            "exec_plan_path": args.exec_plan_path,
        },
    )


def build_states(rows: Sequence[Dict[str, str]]) -> List[Dict[str, Any]]:
    states: List[Dict[str, Any]] = []
    for row in rows:
        region = row["region_group"].strip()
        iso3 = row["country_code"].strip().upper()
        simpoints = REPO_ROOT / row["simpoints_csv"]
        qa_path = REPO_ROOT / row["simpoints_qa_json"]
        old_qa = json.loads(qa_path.read_text(encoding="utf-8"))
        expected = int(old_qa.get("point_count_final") or 0)
        if expected <= 0:
            raise ValueError(f"{repo_rel(qa_path)} has no positive point_count_final.")
        pbf_path = REPO_ROOT / row["recovery_pbf_path"]
        boundary_path, boundary, prepared, boundary_bounds = load_boundary(region, iso3)
        states.append(
            {
                "recovery_key": row["recovery_key"],
                "region_group": region,
                "country_code": iso3,
                "country_name": (
                    next(iter(read_csv(simpoints)), {}).get("country_name")
                    or iso3
                ),
                "pbf_path": pbf_path,
                "boundary_path": boundary_path,
                "sample_boundary_geometry": boundary,
                "sample_boundary_prepared": prepared,
                "sample_boundary_bounds": boundary_bounds,
                "sample_bbox": boundary_bounds,
                "sample_domain_priority_area": boundary.area,
                "coordinate_validation_method": "adm0_polygon_segment_filter",
                "expected_points": expected,
                "road_km_reference": (
                    old_qa.get("road_km_reference")
                    if old_qa.get("road_km_reference") is not None
                    else old_qa.get("road_km")
                ),
                "point_count_raw": old_qa.get("point_count_raw"),
                "minimum_sample_size_used": bool(old_qa.get("minimum_sample_size_used")),
                "simpoints_path": simpoints,
                "stats_path": simpoints.with_name(f"simpoints_{iso3.lower()}_stats.csv"),
                "progress_path": simpoints.with_suffix(".progress.json"),
                "qa_path": qa_path,
                "task_id": f"simpoints_road_recovery_{iso3.lower()}_{uuid.uuid4().hex[:8]}",
                "started_at_utc": timestamp_utc(),
                "started_monotonic": time.monotonic(),
            }
        )
    return states


def main() -> None:
    args = parse_args()
    manifest_rows = read_csv(args.manifest)
    selected_countries = {value.strip().upper() for value in args.country if value.strip()}
    selected_regions = {value.strip() for value in args.region_group if value.strip()}
    selected = [
        row for row in manifest_rows
        if row["recovery_status"] == "ready_local_pbf"
        and (not selected_countries or row["country_code"].strip().upper() in selected_countries)
        and (not selected_regions or row["region_group"].strip() in selected_regions)
    ]
    if not selected:
        raise ValueError("No ready recovery countries match the explicit selection.")
    states = build_states(selected)
    if args.dry_run:
        result = {
            "selected_country_count": len(states),
            "selected_countries": [state["recovery_key"] for state in states],
            "expected_point_rows": sum(int(state["expected_points"]) for state in states),
            "missing_pbf_paths": [
                repo_rel(state["pbf_path"])
                for state in states
                if not state["pbf_path"].is_file()
            ],
            "would_replace_non_road_outputs": [
                state["recovery_key"]
                for state in states
                if not source_is_road_valid(state["simpoints_path"], state["qa_path"])
            ],
            "index_type": args.index_type,
            "exec_plan_path": args.exec_plan_path,
        }
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if result["missing_pbf_paths"]:
            raise SystemExit(1)
        return
    if not args.overwrite:
        replacements = [
            state["recovery_key"]
            for state in states
            if not source_is_road_valid(state["simpoints_path"], state["qa_path"])
        ]
        if replacements:
            raise PermissionError(
                f"Road recovery would replace {len(replacements)} generated fallback tables; "
                "rerun with --overwrite after reviewing the dry run."
            )

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"multi_region_road_simpoint_recovery_{started_at.replace(':', '-')}"
    execution_rows: List[Dict[str, object]] = []
    errors: List[str] = []
    index_cleanup_warnings: List[str] = []
    pending: List[Dict[str, Any]] = []
    skipped = 0
    for state in states:
        if source_is_road_valid(state["simpoints_path"], state["qa_path"]) and not args.force_regenerate_valid:
            skipped += 1
            recovered_progress_backup = ""
            if not country_progress_is_complete(
                state["progress_path"], int(state["expected_points"])
            ):
                if state["progress_path"].is_file():
                    recovered_progress_backup = repo_rel(
                        backup_file(state["progress_path"], args.backup_root)
                    )
                write_country_progress(
                    state,
                    args,
                    "completed",
                    int(state["expected_points"]),
                    "Validated and reused the existing road-derived simulated-point table.",
                )
            execution_rows.append(
                {
                    "recovery_key": state["recovery_key"],
                    "region_group": state["region_group"],
                    "country_code": state["country_code"],
                    "status": "skipped_existing_valid_road_sample",
                    "pbf_path": repo_rel(state["pbf_path"]),
                    "pbf_size_bytes": state["pbf_path"].stat().st_size,
                    "pbf_sha256": "",
                    "index_type": args.index_type,
                    "expected_point_rows": state["expected_points"],
                    "before_point_rows": count_csv_rows(state["simpoints_path"]),
                    "before_simpoints_sha256": sha256_file(state["simpoints_path"]),
                    "after_point_rows": count_csv_rows(state["simpoints_path"]),
                    "after_simpoints_sha256": sha256_file(state["simpoints_path"]),
                    "osm_measured_road_length_km": "",
                    "osm_road_segment_count": "",
                    "backup_files": recovered_progress_backup,
                    "output_files": repo_rel(state["simpoints_path"]),
                    "error": "",
                }
            )
        else:
            pending.append(state)
            state["backup_files"] = [
                repo_rel(backup_file(old_path, args.backup_root))
                for old_path in (
                    state["simpoints_path"],
                    state["stats_path"],
                    state["progress_path"],
                    state["qa_path"],
                )
                if old_path.is_file()
            ]
            write_country_progress(
                state,
                args,
                "running",
                0,
                f"Queued for two-pass road sampling from {state['pbf_path'].name}.",
            )
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(states),
            processed=skipped,
            succeeded=0,
            failed=0,
            skipped=skipped,
            status="running",
            last_id=execution_rows[-1]["recovery_key"] if execution_rows else "",
            message=f"Prepared {len(pending)} pending road-recovery countries.",
        ),
    )
    grouped: DefaultDict[Path, List[Dict[str, Any]]] = defaultdict(list)
    for state in pending:
        if not state["pbf_path"].is_file():
            raise FileNotFoundError(repo_rel(state["pbf_path"]))
        grouped[state["pbf_path"]].append(state)

    succeeded = 0
    failed = 0
    for pbf_path, group in sorted(grouped.items(), key=lambda item: repo_rel(item[0])):
        group.sort(key=lambda state: float(state["sample_domain_priority_area"]))
        package_index_paths: List[Path] = []
        collector = None
        sampler = None
        fatal_infrastructure_failure = False
        try:
            atomic_write_json(
                args.progress_json,
                progress_payload(
                    args=args,
                    task_id=task_id,
                    started_at=started_at,
                    started=started,
                    total=len(states),
                    processed=skipped + succeeded + failed,
                    succeeded=succeeded,
                    failed=failed,
                    skipped=skipped,
                    status="running",
                    last_id=execution_rows[-1]["recovery_key"] if execution_rows else "",
                    message=f"Pass 1/2: measuring road length in {pbf_path.name}.",
                    current_pbf=repo_rel(pbf_path),
                    errors=errors,
                ),
            )

            def collector_callback(handler: PackageLengthCollector) -> None:
                for state in group:
                    write_country_progress(
                        state,
                        args,
                        "running",
                        0,
                        f"Pass 1/2: measured {handler.lengths_m.get(state['country_code'], 0.0) / 1000:.1f} km so far.",
                    )
                atomic_write_json(
                    args.progress_json,
                    progress_payload(
                        args=args,
                        task_id=task_id,
                        started_at=started_at,
                        started=started,
                        total=len(states),
                        processed=skipped + succeeded + failed,
                        succeeded=succeeded,
                        failed=failed,
                        skipped=skipped,
                        status="running",
                        last_id=group[0]["recovery_key"],
                        message=f"Pass 1/2 heartbeat for {pbf_path.name}.",
                        current_pbf=repo_rel(pbf_path),
                        errors=errors,
                    ),
                )

            collector = PackageLengthCollector(group, collector_callback)
            apply_with_explicit_index(
                collector,
                pbf_path=pbf_path,
                args=args,
                task_id=task_id,
                pass_label="pass1",
                package_index_paths=package_index_paths,
            )
            targets: Dict[str, List[float]] = {}
            for state in group:
                iso3 = state["country_code"]
                total_m = collector.lengths_m.get(iso3, 0.0)
                segments = collector.segment_counts.get(iso3, 0)
                if total_m <= 0 or segments <= 0:
                    raise RuntimeError(f"No usable in-ADM0 road segments for {state['recovery_key']}.")
                rng = random.Random(args.seed + sum(ord(char) for char in state["recovery_key"]))
                targets[iso3] = sorted(
                    rng.random() * total_m
                    for _ in range(
                        max(
                            int(state["expected_points"]) + 200,
                            int(state["expected_points"] * 1.25),
                        )
                    )
                )
                state["sampling_target_count"] = len(targets[iso3])

            def sampler_callback(handler: PackagePointSampler) -> None:
                for state in group:
                    sampled = len(handler.points.get(state["country_code"], []))
                    expected = int(state["expected_points"])
                    target_count = int(state["sampling_target_count"])
                    write_country_progress(
                        state,
                        args,
                        "running",
                        min(sampled, expected),
                        (
                            f"Pass 2/2: collected {sampled}/{target_count} "
                            f"oversampled road candidates for {expected} final origins."
                        ),
                    )
                atomic_write_json(
                    args.progress_json,
                    progress_payload(
                        args=args,
                        task_id=task_id,
                        started_at=started_at,
                        started=started,
                        total=len(states),
                        processed=skipped + succeeded + failed,
                        succeeded=succeeded,
                        failed=failed,
                        skipped=skipped,
                        status="running",
                        last_id=group[0]["recovery_key"],
                        message=f"Pass 2/2 heartbeat for {pbf_path.name}.",
                        current_pbf=repo_rel(pbf_path),
                        errors=errors,
                    ),
                )

            sampler = PackagePointSampler(group, targets, sampler_callback)
            apply_with_explicit_index(
                sampler,
                pbf_path=pbf_path,
                args=args,
                task_id=task_id,
                pass_label="pass2",
                package_index_paths=package_index_paths,
            )
            pbf_sha = sha256_file(pbf_path)
            for state in group:
                iso3 = state["country_code"]
                points = sampler.points.get(iso3, [])
                expected = int(state["expected_points"])
                target_count = int(state["sampling_target_count"])
                if len(points) != target_count:
                    raise RuntimeError(
                        f"Oversample count mismatch for {state['recovery_key']}: "
                        f"{len(points)}/{target_count}."
                    )
                selection_rng = random.Random(
                    args.seed
                    + 1000003
                    + sum(ord(char) for char in state["recovery_key"])
                )
                points, rejected_outside = select_inside_road_points(
                    points,
                    state["sample_boundary_prepared"],
                    expected=expected,
                    seed=selection_rng.randrange(0, 2**63),
                )
                rows: List[Dict[str, object]] = []
                for index, point in enumerate(points):
                    lon = float(point["origin_lon"])
                    lat = float(point["origin_lat"])
                    if not state["sample_boundary_prepared"].covers(Point(lon, lat)):
                        raise RuntimeError(
                            f"Generated outside-ADM0 point for {state['recovery_key']} at index {index}."
                        )
                    road_type = str(point.get("origin_road_type") or "").strip()
                    if road_type.lower() in FALLBACK_TOKENS:
                        raise RuntimeError(
                            f"Generated point lacks road type for {state['recovery_key']} at index {index}."
                        )
                    rows.append(
                        {
                            "task_id": state["task_id"],
                            "country_name": state["country_name"],
                            "country_code": iso3,
                            "origin_index": index,
                            "origin_lon": lon,
                            "origin_lat": lat,
                            "origin_region_name": "",
                            "origin_region_code": "",
                            "origin_road_type": road_type,
                            "road_km_reference": state["road_km_reference"],
                            "source_pbf": pbf_path.name,
                            "sample_domain_method": state["coordinate_validation_method"],
                        }
                    )
                before_rows = count_csv_rows(state["simpoints_path"])
                before_sha = sha256_file(state["simpoints_path"]) if state["simpoints_path"].is_file() else ""
                backups = list(state["backup_files"])
                highway_lengths = {
                    highway: round(length_m / 1000.0, 3)
                    for (country, highway), length_m in sorted(collector.highway_lengths_m.items())
                    if country == iso3
                }
                stats = [
                    {
                        "country_code": iso3,
                        "country_name": state["country_name"],
                        "highway_type": highway,
                        "highway_length_km": length,
                        "road_km_reference": state["road_km_reference"],
                        "point_count_raw": state["point_count_raw"],
                        "point_count_final": expected,
                        "minimum_sample_size_used": state["minimum_sample_size_used"],
                        "source_pbf": pbf_path.name,
                        "sample_domain_method": state["coordinate_validation_method"],
                    }
                    for highway, length in highway_lengths.items()
                ]
                write_csv(state["simpoints_path"], list(SIMPOINT_FIELDS), rows)
                write_csv(state["stats_path"], list(SIMPOINT_STATS_FIELDS), stats)
                measured_km = collector.lengths_m[iso3] / 1000.0
                segment_count = collector.segment_counts[iso3]
                atomic_write_json(
                    state["qa_path"],
                    {
                        "schema_version": "1.0",
                        "task_id": state["task_id"],
                        "stage": "simulated_points",
                        "country_code": iso3,
                        "region_group": state["region_group"],
                        "station_type": "ALL",
                        "status": "completed",
                        "created_at_utc": timestamp_utc(),
                        "updated_at_utc": timestamp_utc(),
                        "input_files": [repo_rel(pbf_path), repo_rel(state["boundary_path"])],
                        "input_hashes_sha256": {repo_rel(pbf_path): pbf_sha},
                        "output_files": [
                            repo_rel(state["simpoints_path"]),
                            repo_rel(state["stats_path"]),
                        ],
                        "input_row_count": segment_count,
                        "output_row_count": len(rows),
                        "required_columns_present": True,
                        "missing_required_columns": [],
                        "invalid_coordinate_count": 0,
                        "duplicate_count": len(rows) - len(
                            {(row["origin_lon"], row["origin_lat"]) for row in rows}
                        ),
                        "warning_count": 0,
                        "error_count": 0,
                        "road_km_reference": state["road_km_reference"],
                        "point_count_raw": state["point_count_raw"],
                        "point_count_final": expected,
                        "minimum_sample_size_used": state["minimum_sample_size_used"],
                        "osm_measured_road_length_km": round(measured_km, 3),
                        "osm_road_segment_count": segment_count,
                        "highway_lengths_km": highway_lengths,
                        "points_inside_boundary_count": len(rows),
                        "points_outside_boundary_count": 0,
                        "outside_boundary_share": 0.0,
                        "oversampled_road_point_count": target_count,
                        "rejected_oversampled_outside_adm0_count": rejected_outside,
                        "coordinate_validation_method": state["coordinate_validation_method"],
                        "sampling_method": "osm",
                        "source_pbf": pbf_path.name,
                        "source_pbf_sha256": pbf_sha,
                        "index_type": args.index_type,
                        "backup_files": backups,
                        "exec_plan_path": args.exec_plan_path,
                        "notes": [
                            "Two-pass length-weighted sampling from OSM highway segments clipped to ADM0.",
                            "Replaces a preserved non-road polygon/bbox fallback table.",
                        ],
                    },
                )
                write_country_progress(
                    state,
                    args,
                    "completed",
                    len(rows),
                    f"Generated {len(rows)} road-derived simulated origins.",
                )
                after_sha = sha256_file(state["simpoints_path"])
                execution_rows.append(
                    {
                        "recovery_key": state["recovery_key"],
                        "region_group": state["region_group"],
                        "country_code": iso3,
                        "status": "completed",
                        "pbf_path": repo_rel(pbf_path),
                        "pbf_size_bytes": pbf_path.stat().st_size,
                        "pbf_sha256": pbf_sha,
                        "index_type": args.index_type,
                        "expected_point_rows": expected,
                        "before_point_rows": before_rows,
                        "before_simpoints_sha256": before_sha,
                        "after_point_rows": len(rows),
                        "after_simpoints_sha256": after_sha,
                        "osm_measured_road_length_km": round(measured_km, 3),
                        "osm_road_segment_count": segment_count,
                        "backup_files": " | ".join(backups),
                        "output_files": " | ".join(
                            [repo_rel(state["simpoints_path"]), repo_rel(state["stats_path"])]
                        ),
                        "error": "",
                    }
                )
                succeeded += 1
        except Exception as exc:
            message = f"{pbf_path.name}: {type(exc).__name__}: {exc}"
            errors.append(message)
            fatal_infrastructure_failure = is_fatal_index_infrastructure_error(exc)
            for state in group:
                if any(row["recovery_key"] == state["recovery_key"] for row in execution_rows):
                    continue
                write_country_progress(state, args, "failed", 0, "Road recovery failed.", message)
                execution_rows.append(
                    {
                        "recovery_key": state["recovery_key"],
                        "region_group": state["region_group"],
                        "country_code": state["country_code"],
                        "status": "failed",
                        "pbf_path": repo_rel(pbf_path),
                        "pbf_size_bytes": pbf_path.stat().st_size,
                        "pbf_sha256": "",
                        "index_type": args.index_type,
                        "expected_point_rows": state["expected_points"],
                        "before_point_rows": count_csv_rows(state["simpoints_path"]),
                        "before_simpoints_sha256": (
                            sha256_file(state["simpoints_path"])
                            if state["simpoints_path"].is_file()
                            else ""
                        ),
                        "after_point_rows": "",
                        "after_simpoints_sha256": "",
                        "osm_measured_road_length_km": "",
                        "osm_road_segment_count": "",
                        "backup_files": "",
                        "output_files": "",
                        "error": message,
                    }
                )
                failed += 1
        finally:
            sampler = None
            collector = None
            gc.collect()
            for index_path in package_index_paths:
                if not cleanup_index(index_path):
                    index_cleanup_warnings.append(
                        f"Could not remove exact osmium index after handler teardown: "
                        f"{repo_rel(index_path)}"
                    )
        write_csv(args.execution_csv, EXECUTION_FIELDS, execution_rows)
        atomic_write_json(
            args.progress_json,
            progress_payload(
                args=args,
                task_id=task_id,
                started_at=started_at,
                started=started,
                total=len(states),
                processed=skipped + succeeded + failed,
                succeeded=succeeded,
                failed=failed,
                skipped=skipped,
                status="failed" if fatal_infrastructure_failure else "running",
                last_id=str(execution_rows[-1]["recovery_key"]),
                message=(
                    f"Stopped after fatal index infrastructure failure in {pbf_path.name}."
                    if fatal_infrastructure_failure
                    else f"Finished package {pbf_path.name}."
                ),
                current_pbf=repo_rel(pbf_path),
                errors=errors,
            ),
        )
        if fatal_infrastructure_failure:
            unprocessed_keys = [
                state["recovery_key"]
                for remaining_pbf, remaining_group in grouped.items()
                for state in remaining_group
                if not any(
                    row["recovery_key"] == state["recovery_key"]
                    for row in execution_rows
                )
            ]
            atomic_write_json(
                args.qa_json,
                {
                    "schema_version": "1.0",
                    "task_id": task_id,
                    "stage": "simulated_points_road_recovery",
                    "country_code": "MULTI",
                    "region_group": "MULTI",
                    "station_type": "ALL",
                    "status": "failed",
                    "created_at_utc": timestamp_utc(),
                    "updated_at_utc": timestamp_utc(),
                    "input_files": [repo_rel(args.manifest)],
                    "output_files": [repo_rel(args.execution_csv)],
                    "input_row_count": len(states),
                    "output_row_count": len(execution_rows),
                    "required_columns_present": True,
                    "missing_required_columns": [],
                    "invalid_coordinate_count": 0,
                    "duplicate_count": 0,
                    "warning_count": len(index_cleanup_warnings),
                    "error_count": len(errors),
                    "completed_country_count": succeeded,
                    "skipped_existing_valid_country_count": skipped,
                    "failed_country_count": failed,
                    "unprocessed_country_count": len(unprocessed_keys),
                    "unprocessed_recovery_keys": sorted(unprocessed_keys),
                    "fatal_infrastructure_error": message,
                    "index_type": args.index_type,
                    "index_root": repo_rel(args.index_root),
                    "exec_plan_path": args.exec_plan_path,
                    "notes": [
                        "The batch stopped instead of copying one shared index-storage failure to later countries.",
                        "Completed and validated reused countries remain resumable.",
                    ],
                },
            )
            raise RuntimeError(message) from exc

    status = "completed" if failed == 0 else "failed"
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simulated_points_road_recovery",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "ALL",
        "status": status,
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.manifest)],
        "output_files": [repo_rel(args.execution_csv)],
        "input_row_count": len(states),
        "output_row_count": len(execution_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": skipped + len(index_cleanup_warnings),
        "error_count": failed,
        "completed_country_count": succeeded,
        "skipped_existing_valid_country_count": skipped,
        "failed_country_count": failed,
        "expected_point_rows": sum(int(state["expected_points"]) for state in states),
        "written_point_rows": sum(
            int(row["after_point_rows"])
            for row in execution_rows
            if row["status"] == "completed"
        ),
        "backup_root": repo_rel(args.backup_root),
        "index_type": args.index_type,
        "index_root": repo_rel(args.index_root),
        "index_cleanup_warnings": index_cleanup_warnings,
        "failed_recovery_keys": [
            row["recovery_key"] for row in execution_rows if row["status"] == "failed"
        ],
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Existing generated simulated-point artifacts were copied to the exact backup root before replacement.",
            "A country is successful only with exact intended row count, positive measured road length/segments, and zero outside-ADM0 origins.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            total=len(states),
            processed=len(execution_rows),
            succeeded=succeeded,
            failed=failed,
            skipped=skipped,
            status=status,
            last_id=str(execution_rows[-1]["recovery_key"]),
            message=f"Road recovery finished: {succeeded} completed, {skipped} skipped, {failed} failed.",
            errors=errors,
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
