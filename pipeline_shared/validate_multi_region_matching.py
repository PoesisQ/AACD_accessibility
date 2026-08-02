from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

import numpy as np


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc
from pipeline_shared.latin_america_prepare_matching import haversine_matrix_km


EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared" / "route_automation" / "multi_region_20260730"
DEFAULT_MANIFEST = AUTOMATION_ROOT / "multi_region_route_task_manifest.csv"
DEFAULT_PROGRESS = AUTOMATION_ROOT / "multi_region_matching_validation.progress.json"
DEFAULT_QA = AUTOMATION_ROOT / "multi_region_matching_validation.qa.json"
EXCLUDED = {"USA", "PRK"}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Independently validate hashes, identities, distances, ranks, and sampled exact nearest-two results."
    )
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--sample-origins-per-task", type=int, default=20)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def repo_path(value: object) -> Path:
    path = Path(str(value))
    return path if path.is_absolute() else REPO_ROOT / path


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_rows(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def station_index(path: Path) -> Tuple[Dict[str, Tuple[float, float]], np.ndarray, np.ndarray, List[str]]:
    by_id: Dict[str, Tuple[float, float]] = {}
    ids: List[str] = []
    lon: List[float] = []
    lat: List[float] = []
    for row in read_rows(path):
        station_id = row["station_id"].strip()
        if not station_id or station_id in by_id:
            raise ValueError(f"Blank or duplicate station ID in {repo_rel(path)}: {station_id!r}")
        coordinate = (float(row["station_lon"]), float(row["station_lat"]))
        by_id[station_id] = coordinate
        ids.append(station_id)
        lon.append(coordinate[0])
        lat.append(coordinate[1])
    return by_id, np.asarray(lon), np.asarray(lat), ids


def origin_index(path: Path) -> Dict[int, Tuple[float, float]]:
    output: Dict[int, Tuple[float, float]] = {}
    for row in read_rows(path):
        index = int(float(row["origin_index"]))
        if index in output:
            raise ValueError(f"Duplicate origin_index in {repo_rel(path)}: {index}")
        output[index] = (float(row["origin_lon"]), float(row["origin_lat"]))
    return output


def validate_task(row: Dict[str, str], sample_count: int) -> Dict[str, object]:
    task_key = row["task_key"]
    if row["status"] != "completed":
        raise ValueError(f"Matching manifest task is not completed: {task_key}")
    if row["country_code"].upper() in EXCLUDED:
        raise ValueError(f"Excluded country in matching manifest: {task_key}")
    simpoints = repo_path(row["simpoints_csv"])
    stations = repo_path(row["stations_csv"])
    matching = repo_path(row["matching_csv"])
    for path, expected_hash in (
        (simpoints, row["simpoints_sha256"]),
        (stations, row["stations_sha256"]),
        (matching, row["matching_sha256"]),
    ):
        if sha256_file(path) != expected_hash:
            raise ValueError(f"SHA-256 mismatch for {task_key}: {repo_rel(path)}")
    origins = origin_index(simpoints)
    stations_by_id, station_lon, station_lat, station_ids = station_index(stations)
    matches = read_rows(matching)
    expected_per_origin = min(2, len(stations_by_id))
    expected_rows = len(origins) * expected_per_origin
    if len(matches) != expected_rows or len(matches) != int(row["candidate_rows"]):
        raise ValueError(
            f"Candidate count mismatch for {task_key}: expected={expected_rows}, actual={len(matches)}"
        )
    grouped: Dict[int, List[Dict[str, str]]] = defaultdict(list)
    max_distance_error = 0.0
    for candidate in matches:
        origin_id = int(float(candidate["origin_index"]))
        rank = int(float(candidate["candidate_rank"]))
        station_id = candidate["candidate_station_id"].strip()
        if origin_id not in origins or station_id not in stations_by_id:
            raise ValueError(f"Unknown origin or station identity in {task_key}.")
        if rank not in {1, 2}:
            raise ValueError(f"Invalid candidate rank in {task_key}: {rank}")
        origin_coordinate = origins[origin_id]
        station_coordinate = stations_by_id[station_id]
        if (
            abs(float(candidate["origin_lon"]) - origin_coordinate[0]) > 1e-9
            or abs(float(candidate["origin_lat"]) - origin_coordinate[1]) > 1e-9
            or abs(float(candidate["candidate_station_lon"]) - station_coordinate[0]) > 1e-9
            or abs(float(candidate["candidate_station_lat"]) - station_coordinate[1]) > 1e-9
        ):
            raise ValueError(f"Coordinate lineage mismatch in {task_key}.")
        distance = float(
            haversine_matrix_km(
                np.asarray([origin_coordinate[0]]),
                np.asarray([origin_coordinate[1]]),
                np.asarray([station_coordinate[0]]),
                np.asarray([station_coordinate[1]]),
            )[0, 0]
        )
        error = abs(distance - float(candidate["straight_line_distance_km"]))
        max_distance_error = max(max_distance_error, error)
        if error > 0.000002:
            raise ValueError(f"Stored Haversine distance mismatch in {task_key}: {error}")
        grouped[origin_id].append(candidate)
    if set(grouped) != set(origins):
        raise ValueError(f"Origin coverage mismatch in {task_key}.")
    for origin_id, candidates in grouped.items():
        ordered = sorted(candidates, key=lambda item: int(float(item["candidate_rank"])))
        ranks = [int(float(item["candidate_rank"])) for item in ordered]
        if ranks != list(range(1, expected_per_origin + 1)):
            raise ValueError(f"Rank sequence mismatch for {task_key}/{origin_id}: {ranks}")
        ids = [item["candidate_station_id"] for item in ordered]
        if len(ids) != len(set(ids)):
            raise ValueError(f"Same physical station selected twice for {task_key}/{origin_id}.")
        distances = [float(item["straight_line_distance_km"]) for item in ordered]
        if distances != sorted(distances):
            raise ValueError(f"Distance rank order mismatch for {task_key}/{origin_id}.")

    origin_ids = sorted(origins)
    if sample_count > 0 and len(origin_ids) > sample_count:
        sample_positions = np.linspace(0, len(origin_ids) - 1, sample_count, dtype=int)
        sampled = [origin_ids[int(position)] for position in sample_positions]
    else:
        sampled = origin_ids
    sampled_exact = 0
    for origin_id in sampled:
        origin_coordinate = origins[origin_id]
        distances = haversine_matrix_km(
            np.asarray([origin_coordinate[0]]),
            np.asarray([origin_coordinate[1]]),
            station_lon,
            station_lat,
        )[0]
        nearest = np.argsort(distances, kind="stable")[:expected_per_origin]
        expected_ids = [station_ids[int(position)] for position in nearest]
        actual_ids = [
            item["candidate_station_id"]
            for item in sorted(
                grouped[origin_id], key=lambda item: int(float(item["candidate_rank"]))
            )
        ]
        # Equal-distance ties can be emitted in either order, so compare the
        # selected ID set and the maximum selected distance.
        expected_max = float(distances[nearest[-1]])
        actual_max = max(
            float(item["straight_line_distance_km"]) for item in grouped[origin_id]
        )
        if set(actual_ids) != set(expected_ids) and abs(actual_max - expected_max) > 0.000002:
            raise ValueError(f"Sampled exact nearest-two mismatch for {task_key}/{origin_id}.")
        sampled_exact += 1
    return {
        "task_key": task_key,
        "origin_rows": len(origins),
        "station_rows": len(stations_by_id),
        "candidate_rows": len(matches),
        "sampled_exact_origins": sampled_exact,
        "max_distance_reproduction_error_km": max_distance_error,
    }


def progress_payload(
    *,
    started_at_utc: str,
    started_monotonic: float,
    total: int,
    processed: int,
    status: str,
    last_task: str,
    message: str,
    manifest: Path,
    qa_json: Path,
    errors: Sequence[Dict[str, object]],
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": f"multi_region_matching_validation_{started_at_utc.replace(':', '-')}",
        "stage": "nearest_matching_validation",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(manifest)],
        "output_files": [repo_rel(qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": processed if status != "failed" else max(processed - 1, 0),
        "failure_count": 1 if status == "failed" else 0,
        "skipped_count": 0,
        "last_processed_id": last_task,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(processed / elapsed * 60.0, 3) if elapsed else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": list(errors)[-10:],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def main() -> None:
    args = parse_args()
    tasks = read_rows(args.task_manifest)
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    errors: List[Dict[str, object]] = []
    results: List[Dict[str, object]] = []
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(tasks),
            processed=0,
            status="running",
            last_task="",
            message=f"Validating {len(tasks)} matching tasks independently.",
            manifest=args.task_manifest,
            qa_json=args.qa_json,
            errors=errors,
        ),
    )
    for task in tasks:
        try:
            results.append(validate_task(task, args.sample_origins_per_task))
        except Exception as exc:
            errors.append(
                {
                    "task_key": task.get("task_key", ""),
                    "exception_type": type(exc).__name__,
                    "message": str(exc)[:1000],
                }
            )
            atomic_write_json(
                args.progress_json,
                progress_payload(
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    total=len(tasks),
                    processed=len(results) + 1,
                    status="failed",
                    last_task=task.get("task_key", ""),
                    message=f"Validation failed at {task.get('task_key', '')}.",
                    manifest=args.task_manifest,
                    qa_json=args.qa_json,
                    errors=errors,
                ),
            )
            raise
        atomic_write_json(
            args.progress_json,
            progress_payload(
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                total=len(tasks),
                processed=len(results),
                status="running",
                last_task=task["task_key"],
                message=f"Validated {len(results)}/{len(tasks)} matching tasks.",
                manifest=args.task_manifest,
                qa_json=args.qa_json,
                errors=errors,
            ),
        )
    qa = {
        "schema_version": "1.0",
        "task_id": f"multi_region_matching_validation_{started_at_utc.replace(':', '-')}",
        "stage": "nearest_matching_validation",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [],
        "input_row_count": sum(int(item["candidate_rows"]) for item in results),
        "output_row_count": sum(int(item["candidate_rows"]) for item in results),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "task_count": len(results),
        "unique_origins": sum(int(item["origin_rows"]) for item in results),
        "candidate_rows": sum(int(item["candidate_rows"]) for item in results),
        "sampled_exact_origin_count": sum(
            int(item["sampled_exact_origins"]) for item in results
        ),
        "distance_method": "independent_haversine_reproduction_plus_sampled_full_search",
        "max_candidate_rank": 2,
        "max_distance_reproduction_error_km": max(
            (float(item["max_distance_reproduction_error_km"]) for item in results),
            default=0.0,
        ),
        "excluded_country_codes": sorted(EXCLUDED),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Every candidate identity, lineage coordinate, rank, and stored Haversine distance was checked.",
            "Deterministic origins from every task were independently searched against the full current station table.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(tasks),
            processed=len(results),
            status="completed",
            last_task=tasks[-1]["task_key"] if tasks else "",
            message=f"Validated all {len(results)} matching tasks.",
            manifest=args.task_manifest,
            qa_json=args.qa_json,
            errors=errors,
        ),
    )


if __name__ == "__main__":
    main()
