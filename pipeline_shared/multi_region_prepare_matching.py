from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Dict, List, Sequence


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
import pipeline_shared.latin_america_prepare_matching as matching_reference


EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared" / "route_automation" / "multi_region_20260730"
DEFAULT_SCOPE = AUTOMATION_ROOT / "multi_region_route_input_scope.csv"
DEFAULT_MANIFEST = AUTOMATION_ROOT / "multi_region_route_task_manifest.csv"
DEFAULT_PROGRESS = AUTOMATION_ROOT / "multi_region_matching.progress.json"
DEFAULT_QA = AUTOMATION_ROOT / "multi_region_matching.qa.json"
DEFAULT_SIMPOINTS_ADM0_QA = (
    AUTOMATION_ROOT / "multi_region_simpoints_adm0.qa.json"
)
EXCLUDED = {"USA", "PRK"}

MANIFEST_FIELDS = [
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
    "route_run_label",
    "status",
    "notes",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate exact Haversine nearest-two candidates for the frozen nine-region route scope."
    )
    parser.add_argument("--scope-manifest", type=Path, default=DEFAULT_SCOPE)
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument(
        "--simpoints-adm0-qa",
        type=Path,
        default=DEFAULT_SIMPOINTS_ADM0_QA,
    )
    parser.add_argument("--chunk-size", type=int, default=100)
    parser.add_argument("--overwrite", action="store_true")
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


def task_from_scope(row: Dict[str, str]) -> Dict[str, object]:
    if row["status"] != "inputs_validated":
        raise ValueError(f"Input scope is not validated: {row['task_key']}")
    if row["country_code"].upper() in EXCLUDED:
        raise ValueError(f"Excluded country entered matching scope: {row['country_code']}")
    return {
        **row,
        "queue_order": int(row["queue_order"]),
        "country_code": row["country_code"].upper(),
        "station_type": row["station_type"].upper(),
        "simpoints_csv": repo_path(row["simpoints_csv"]),
        "stations_csv": repo_path(row["stations_csv"]),
        "matching_csv": repo_path(row["matching_csv"]),
        "matching_progress_json": repo_path(row["matching_progress_json"]),
        "matching_qa_json": repo_path(row["matching_qa_json"]),
        "route_all_csv": repo_path(row["route_all_csv"]),
        "route_best_csv": repo_path(row["route_best_csv"]),
        "route_progress_json": repo_path(row["route_progress_json"]),
        "route_qa_json": repo_path(row["route_qa_json"]),
    }


def manifest_row(scope: Dict[str, str], result: Dict[str, object]) -> Dict[str, object]:
    return {
        "task_key": scope["task_key"],
        "region_group": scope["region_group"],
        "country_code": result["country_code"],
        "country_name": result["country_name"],
        "station_type": result["station_type"],
        "timezone_name": scope["timezone_name"],
        "window_start_local": scope["window_start_local"],
        "window_end_local": scope["window_end_local"],
        "queue_order": scope["queue_order"],
        "origin_rows": result["origin_rows"],
        "station_rows": result["station_rows"],
        "candidate_rows": result["candidate_rows"],
        "expected_http_requests": result["origin_rows"],
        "expected_route_elements": result["candidate_rows"],
        "simpoints_csv": repo_rel(Path(result["simpoints_csv"])),
        "simpoints_sha256": result["simpoints_sha256"],
        "stations_csv": repo_rel(Path(result["stations_csv"])),
        "stations_sha256": result["stations_sha256"],
        "matching_csv": repo_rel(Path(result["matching_csv"])),
        "matching_sha256": result["matching_sha256"],
        "matching_progress_json": repo_rel(Path(result["matching_progress_json"])),
        "matching_qa_json": repo_rel(Path(result["matching_qa_json"])),
        "route_all_csv": repo_rel(Path(result["route_all_csv"])),
        "route_best_csv": repo_rel(Path(result["route_best_csv"])),
        "route_progress_json": repo_rel(Path(result["route_progress_json"])),
        "route_qa_json": repo_rel(Path(result["route_qa_json"])),
        "route_run_label": scope["route_run_label"],
        "status": "completed",
        "notes": result["notes"],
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
    scope_path: Path,
    task_manifest: Path,
    qa_json: Path,
    errors: Sequence[Dict[str, object]],
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    remaining = max(total - processed, 0)
    eta = int(remaining / (processed / elapsed)) if processed and elapsed else None
    return {
        "schema_version": "1.0",
        "task_id": f"multi_region_matching_{started_at_utc.replace(':', '-')}",
        "stage": "nearest_matching_batch",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(scope_path)],
        "output_files": [repo_rel(task_manifest), repo_rel(qa_json)],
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
        "estimated_remaining_sec": eta,
        "checkpoint_files": [repo_rel(task_manifest)] if task_manifest.exists() else [],
        "errors_tail": list(errors)[-10:],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def main() -> None:
    args = parse_args()
    scope_rows = read_rows(args.scope_manifest)
    if not scope_rows:
        raise ValueError("Frozen route input scope is empty.")
    adm0_qa = json.loads(args.simpoints_adm0_qa.read_text(encoding="utf-8"))
    if (
        adm0_qa.get("status") != "completed"
        or int(adm0_qa.get("error_count") or 0) != 0
        or int(adm0_qa.get("outside_adm0_count") or 0) != 0
        or sorted(adm0_qa.get("excluded_countries") or []) != sorted(EXCLUDED)
    ):
        raise ValueError(
            "Independent frozen-scope simulated-point ADM0 QA is not clean."
        )
    keys = [row["task_key"] for row in scope_rows]
    if len(keys) != len(set(keys)):
        raise ValueError("Frozen route input scope contains duplicate task keys.")
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    errors: List[Dict[str, object]] = []
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(scope_rows),
            processed=0,
            status="running",
            last_task="",
            message=f"Preparing exact nearest-two candidates for {len(scope_rows)} tasks.",
            scope_path=args.scope_manifest,
            task_manifest=args.task_manifest,
            qa_json=args.qa_json,
            errors=errors,
        ),
    )
    output_rows: List[Dict[str, object]] = []
    for scope in scope_rows:
        task = task_from_scope(scope)
        matching_reference.REGION_GROUP = str(scope["region_group"])
        matching_reference.EXEC_PLAN_PATH = EXEC_PLAN_PATH
        try:
            result = matching_reference.run_task(task, args.chunk_size, args.overwrite)
        except Exception as exc:
            error = {
                "task_key": scope["task_key"],
                "exception_type": type(exc).__name__,
                "message": str(exc)[:1000],
            }
            errors.append(error)
            atomic_write_json(
                repo_path(scope["matching_progress_json"]),
                {
                    "schema_version": "1.0",
                    "task_id": f"nearest_{scope['task_key']}",
                    "stage": "nearest_matching",
                    "country_code": scope["country_code"],
                    "region_group": scope["region_group"],
                    "station_type": scope["station_type"],
                    "status": "failed",
                    "started_at_utc": started_at_utc,
                    "input_files": [scope["simpoints_csv"], scope["stations_csv"]],
                    "output_files": [scope["matching_csv"], scope["matching_qa_json"]],
                    "total_items": int(scope["origin_rows"]),
                    "processed_items": 0,
                    "success_count": 0,
                    "failure_count": 1,
                    "skipped_count": 0,
                    "last_processed_id": scope["task_key"],
                    "last_origin_index": None,
                    "last_station_id": "",
                    "elapsed_sec": 0.0,
                    "rate_per_min": 0.0,
                    "estimated_remaining_sec": None,
                    "checkpoint_files": [],
                    "errors_tail": [error],
                    "message": "Nearest matching failed.",
                    "exec_plan_path": EXEC_PLAN_PATH,
                },
            )
            atomic_write_json(
                args.progress_json,
                progress_payload(
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    total=len(scope_rows),
                    processed=len(output_rows) + 1,
                    status="failed",
                    last_task=scope["task_key"],
                    message=f"Matching failed at {scope['task_key']}.",
                    scope_path=args.scope_manifest,
                    task_manifest=args.task_manifest,
                    qa_json=args.qa_json,
                    errors=errors,
                ),
            )
            raise
        output_rows.append(manifest_row(scope, result))
        write_csv(args.task_manifest, MANIFEST_FIELDS, output_rows)
        atomic_write_json(
            args.progress_json,
            progress_payload(
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                total=len(scope_rows),
                processed=len(output_rows),
                status="running",
                last_task=scope["task_key"],
                message=f"Completed {len(output_rows)}/{len(scope_rows)} matching tasks.",
                scope_path=args.scope_manifest,
                task_manifest=args.task_manifest,
                qa_json=args.qa_json,
                errors=errors,
            ),
        )

    total_origins = sum(int(row["origin_rows"]) for row in output_rows)
    total_candidates = sum(int(row["candidate_rows"]) for row in output_rows)
    route_run_labels = sorted(
        {str(row["route_run_label"]).strip() for row in output_rows}
    )
    if len(route_run_labels) != 1 or not route_run_labels[0]:
        raise RuntimeError(
            f"Matching batch must use one nonblank route scenario label: {route_run_labels}."
        )
    qa = {
        "schema_version": "1.0",
        "task_id": f"multi_region_matching_{started_at_utc.replace(':', '-')}",
        "stage": "nearest_matching_batch",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.scope_manifest),
            repo_rel(args.simpoints_adm0_qa),
        ],
        "output_files": [repo_rel(args.task_manifest)],
        "input_row_count": len(scope_rows),
        "output_row_count": len(output_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "task_count": len(output_rows),
        "unique_origins": total_origins,
        "candidate_rows": total_candidates,
        "distance_method": "haversine",
        "max_candidate_rank": 2,
        "route_run_label": route_run_labels[0],
        "task_manifest_sha256": sha256_file(args.task_manifest),
        "excluded_country_codes": sorted(EXCLUDED),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Scope comes only from the hash-frozen nine-region input manifest.",
            "Each task freezes current station, simulated-point, and matching SHA-256 identities.",
            f"Route outputs use the isolated {route_run_labels[0]} scenario paths from the scope.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(scope_rows),
            processed=len(output_rows),
            status="completed",
            last_task=scope_rows[-1]["task_key"],
            message=(
                f"Completed {len(output_rows)} tasks, {total_origins} task-origins, "
                f"and {total_candidates} candidates."
            ),
            scope_path=args.scope_manifest,
            task_manifest=args.task_manifest,
            qa_json=args.qa_json,
            errors=errors,
        ),
    )


if __name__ == "__main__":
    main()
