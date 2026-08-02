from __future__ import annotations

import argparse
import csv
import hashlib
import json
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Sequence, Tuple


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
import pipeline_shared.mena_google_route_time as route_reference
from pipeline_shared.mena_google_route_time import (
    BEST_FIELDNAMES,
    ROUTE_FIELDNAMES,
    GoogleDistanceClient,
    choose_best_rows,
    group_rows_by_origin,
    is_reusable_completed_row,
    load_existing_route_rows,
    load_matching_rows,
    normalize_space,
    parse_iso_utc,
    safe_float,
)


REGION_GROUP = "Latin_America"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Call Google Distance Matrix for one Latin America nearest-two task with hash-safe resume."
    )
    parser.add_argument("--matching-csv", type=Path, required=True)
    parser.add_argument("--expected-matching-sha256", required=True)
    parser.add_argument("--output-all-csv", type=Path, required=True)
    parser.add_argument("--output-best-csv", type=Path, required=True)
    parser.add_argument("--progress-json", type=Path, required=True)
    parser.add_argument("--qa-json", type=Path, required=True)
    parser.add_argument("--dry-run-origins", type=int, default=0)
    parser.add_argument("--pause-sec", type=float, default=0.10)
    parser.add_argument("--retry-max", type=int, default=5)
    parser.add_argument("--retry-base-sleep", type=float, default=0.8)
    parser.add_argument("--stop-after-utc", default="")
    parser.add_argument("--key-offset", type=int, default=0)
    parser.add_argument("--key-stride", type=int, default=1)
    parser.add_argument("--overwrite-stale", action="store_true")
    parser.add_argument(
        "--region-group",
        default=REGION_GROUP,
        help="Explicit region group recorded in progress and QA for generic multi-region use.",
    )
    parser.add_argument(
        "--exec-plan-path",
        default=EXEC_PLAN_PATH,
        help="Repository-relative active or completed ExecPlan path.",
    )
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


def count_rows(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def route_identity(row: Dict[str, object]) -> Tuple[object, ...]:
    return (
        int(row["origin_index"]),
        int(row["candidate_rank"]),
        str(row["candidate_station_id"]),
        round(float(row["origin_lon"]), 7),
        round(float(row["origin_lat"]), 7),
        round(float(row["candidate_station_lon"]), 7),
        round(float(row["candidate_station_lat"]), 7),
    )


def sanitize_api_text(value: object, client: GoogleDistanceClient) -> str:
    text = normalize_space(value)
    for key in client.all_keys:
        if key and key in text:
            text = text.replace(key, "[REDACTED_GOOGLE_KEY]")
    return text


def build_progress(
    *,
    task_id: str,
    country_code: str,
    station_type: str,
    started_at_utc: str,
    started_monotonic: float,
    matching_csv: Path,
    matching_sha256: str,
    output_all_csv: Path,
    output_best_csv: Path,
    qa_json: Path,
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    cache_hit_count: int,
    status: str,
    message: str,
    last_origin_index: int | None,
    last_station_id: str,
    errors_tail: Sequence[Dict[str, object]],
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    rate = processed_items / elapsed * 60.0 if elapsed > 0 else 0.0
    remaining = max(total_items - processed_items, 0)
    eta = int(remaining / (processed_items / elapsed)) if processed_items and elapsed > 0 else None
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_time",
        "country_code": country_code,
        "region_group": REGION_GROUP,
        "station_type": station_type,
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(matching_csv)],
        "output_files": [repo_rel(output_all_csv), repo_rel(output_best_csv), repo_rel(qa_json)],
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": failure_count,
        "skipped_count": cache_hit_count,
        "last_processed_id": "" if last_origin_index is None else f"origin_{last_origin_index}",
        "last_origin_index": last_origin_index,
        "last_station_id": last_station_id,
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(rate, 3),
        "estimated_remaining_sec": eta,
        "checkpoint_files": [repo_rel(output_all_csv)],
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
        "matching_sha256": matching_sha256,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def validate_route_rows(
    matching_rows: Sequence[Dict[str, object]],
    route_rows: Sequence[Dict[str, object]],
    best_rows: Sequence[Dict[str, object]],
    completed: bool,
) -> None:
    if len({route_identity(row) for row in route_rows}) != len(route_rows):
        raise ValueError("Duplicate route candidate identity detected.")
    if completed:
        expected = {route_identity(row) for row in matching_rows}
        actual = {route_identity(row) for row in route_rows}
        if actual != expected:
            raise ValueError(
                f"Completed route candidate identity mismatch: expected={len(expected)}, actual={len(actual)}"
            )
        origin_count = len({int(row["origin_index"]) for row in matching_rows})
        if len(best_rows) != origin_count:
            raise ValueError(f"Best-row count mismatch: expected={origin_count}, actual={len(best_rows)}")
        if len({int(row["origin_index"]) for row in best_rows}) != origin_count:
            raise ValueError("Best route table does not contain exactly one row per origin.")


def write_qa(
    *,
    args: argparse.Namespace,
    task_id: str,
    country_code: str,
    station_type: str,
    matching_rows: Sequence[Dict[str, object]],
    route_rows: Sequence[Dict[str, object]],
    best_rows: Sequence[Dict[str, object]],
    matching_sha256: str,
    client: GoogleDistanceClient,
    cache_hit_count: int,
    status: str,
) -> None:
    key_summary = client.qa_summary()
    success_rows = [row for row in route_rows if str(row["query_status"]) == "SUCCESS"]
    final_success = [row for row in best_rows if str(row["query_status"]) == "SUCCESS"]
    output_hashes = {
        repo_rel(path): sha256_file(path)
        for path in (args.output_all_csv, args.output_best_csv)
        if path.exists()
    }
    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_time",
        "country_code": country_code,
        "region_group": REGION_GROUP,
        "station_type": station_type,
        "status": status,
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.matching_csv)],
        "output_files": [repo_rel(args.output_all_csv), repo_rel(args.output_best_csv)],
        "input_row_count": len(matching_rows),
        "output_row_count": len(route_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 1 if args.dry_run_origins > 0 or status != "completed" else 0,
        "error_count": 0,
        "route_provider": "google_distance_matrix",
        "matching_sha256": matching_sha256,
        "output_sha256": output_hashes,
        "candidate_rows": len(route_rows),
        "candidate_success_rows": len(success_rows),
        "candidate_failure_rows": len(route_rows) - len(success_rows),
        "final_rows": len(best_rows),
        "final_success_rows": len(final_success),
        "final_failure_rows": len(best_rows) - len(final_success),
        "final_success_rate": (len(final_success) / len(best_rows)) if best_rows else 0.0,
        "api_dry_run_completed": args.dry_run_origins > 0,
        "request_pause_sec": args.pause_sec,
        "retry_max": args.retry_max,
        "cache_hit_count": cache_hit_count,
        "cache_miss_count": max(len(matching_rows) - cache_hit_count, 0),
        "key_pool_source": key_summary["key_pool_source"],
        "key_section": key_summary["key_section"],
        "configured_active_key_count": key_summary["configured_active_key_count"],
        "configured_reserve_key_count": key_summary["configured_reserve_key_count"],
        "worker_primary_key_count": key_summary["worker_primary_key_count"],
        "runtime_disabled_key_count": key_summary["runtime_disabled_key_count"],
        "runtime_disabled_key_aliases": key_summary["runtime_disabled_key_aliases"],
        "full_pool_fallback_used": key_summary["full_pool_fallback_used"],
        "reserve_pool_fallback_used": key_summary["reserve_pool_fallback_used"],
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Google Distance Matrix Legacy was called in basic driving mode with one origin and at most two destinations.",
            "Resume eligibility requires the same matching SHA-256 plus origin, rank, station identity, and coordinates.",
            "Raw API keys are redacted before provider or exception text can enter progress, QA, or CSV output.",
            "Dry-run output." if args.dry_run_origins > 0 else "Full-run output.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)


def checkpoint(
    *,
    args: argparse.Namespace,
    task_id: str,
    country_code: str,
    station_type: str,
    started_at_utc: str,
    started_monotonic: float,
    matching_rows: Sequence[Dict[str, object]],
    matching_sha256: str,
    route_rows: List[Dict[str, object]],
    client: GoogleDistanceClient,
    cache_hit_count: int,
    status: str,
    message: str,
    errors_tail: Sequence[Dict[str, object]],
) -> None:
    route_rows.sort(key=lambda item: (int(item["origin_index"]), int(item["candidate_rank"])))
    best_rows = choose_best_rows(route_rows)
    validate_route_rows(matching_rows, route_rows, best_rows, completed=status == "completed")
    write_csv(args.output_all_csv, ROUTE_FIELDNAMES, route_rows)
    write_csv(args.output_best_csv, BEST_FIELDNAMES, best_rows)
    write_qa(
        args=args,
        task_id=task_id,
        country_code=country_code,
        station_type=station_type,
        matching_rows=matching_rows,
        route_rows=route_rows,
        best_rows=best_rows,
        matching_sha256=matching_sha256,
        client=client,
        cache_hit_count=cache_hit_count,
        status=status,
    )
    success_count = sum(1 for row in route_rows if str(row.get("query_status", "")) == "SUCCESS")
    failure_count = len(route_rows) - success_count
    last_row = route_rows[-1] if route_rows else {}
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            country_code=country_code,
            station_type=station_type,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            matching_csv=args.matching_csv,
            matching_sha256=matching_sha256,
            output_all_csv=args.output_all_csv,
            output_best_csv=args.output_best_csv,
            qa_json=args.qa_json,
            total_items=len(matching_rows),
            processed_items=len(route_rows),
            success_count=success_count,
            failure_count=failure_count,
            cache_hit_count=cache_hit_count,
            status=status,
            message=message,
            last_origin_index=int(last_row["origin_index"]) if last_row else None,
            last_station_id=str(last_row.get("candidate_station_id", "")),
            errors_tail=errors_tail,
        ),
    )


def main() -> None:
    global REGION_GROUP, EXEC_PLAN_PATH
    args = parse_args()
    REGION_GROUP = str(args.region_group)
    EXEC_PLAN_PATH = str(args.exec_plan_path).replace("\\", "/")
    route_reference.REGION_GROUP = REGION_GROUP
    current_matching_sha = sha256_file(args.matching_csv)
    if current_matching_sha != args.expected_matching_sha256:
        raise RuntimeError(
            "Matching SHA-256 differs from the explicit route task manifest; refusing a stale paid run."
        )
    matching_rows = load_matching_rows(args.matching_csv)
    groups = group_rows_by_origin(matching_rows)
    if args.dry_run_origins > 0:
        groups = groups[: args.dry_run_origins]
        matching_rows = [row for group in groups for row in group]
    if not matching_rows:
        raise RuntimeError("Matching scope contains zero candidate rows.")
    first = matching_rows[0]
    country_code = str(first["country_code"])
    station_type = str(first["station_type"])
    suffix = "dryrun" if args.dry_run_origins > 0 else "full"
    existing_progress = (
        json.loads(args.progress_json.read_text(encoding="utf-8")) if args.progress_json.exists() else {}
    )
    existing_rows = load_existing_route_rows(args.output_all_csv)
    if existing_rows and existing_progress.get("matching_sha256") != current_matching_sha:
        if not args.overwrite_stale:
            raise RuntimeError(
                "Existing route output belongs to a different or unrecorded matching SHA-256; "
                "refusing reuse without --overwrite-stale."
            )
        existing_rows = []
    task_id = str(
        existing_progress.get("task_id")
        or f"route_{country_code.lower()}_{station_type.lower()}_{suffix}_{timestamp_utc().replace(':', '-')}"
    )
    started_at_utc = str(existing_progress.get("started_at_utc") or timestamp_utc())
    started_monotonic = time.time()
    stop_after = parse_iso_utc(args.stop_after_utc)
    stop_requested = {"value": False}

    def stop_handler(_signum: int, _frame: object) -> None:
        stop_requested["value"] = True

    signal.signal(signal.SIGTERM, stop_handler)
    signal.signal(signal.SIGINT, stop_handler)

    matching_by_identity = {route_identity(row): row for row in matching_rows}
    existing_by_identity = {route_identity(row): row for row in existing_rows}
    route_rows: List[Dict[str, object]] = []
    reusable_origins = set()
    for group in groups:
        identities = [route_identity(row) for row in group]
        existing_group = [existing_by_identity.get(identity) for identity in identities]
        if all(item is not None and is_reusable_completed_row(item) for item in existing_group):
            reusable_origins.add(int(group[0]["origin_index"]))
            route_rows.extend(dict(item) for item in existing_group if item is not None)
    cache_hit_count = len(route_rows)
    pending_groups = [group for group in groups if int(group[0]["origin_index"]) not in reusable_origins]
    errors_tail: List[Dict[str, object]] = []
    client = GoogleDistanceClient(
        retry_max=args.retry_max,
        retry_base_sleep=args.retry_base_sleep,
        key_offset=args.key_offset,
        key_stride=args.key_stride,
    )
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            country_code=country_code,
            station_type=station_type,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            matching_csv=args.matching_csv,
            matching_sha256=current_matching_sha,
            output_all_csv=args.output_all_csv,
            output_best_csv=args.output_best_csv,
            qa_json=args.qa_json,
            total_items=len(matching_rows),
            processed_items=len(route_rows),
            success_count=sum(1 for row in route_rows if str(row.get("query_status", "")) == "SUCCESS"),
            failure_count=sum(1 for row in route_rows if str(row.get("query_status", "")) != "SUCCESS"),
            cache_hit_count=cache_hit_count,
            status="running",
            message=f"Loaded {cache_hit_count} reusable candidate rows; {len(pending_groups)} origins remain.",
            last_origin_index=int(route_rows[-1]["origin_index"]) if route_rows else None,
            last_station_id=str(route_rows[-1]["candidate_station_id"]) if route_rows else "",
            errors_tail=errors_tail,
        ),
    )
    last_checkpoint = time.time()
    for group in pending_groups:
        now_utc = datetime.now(timezone.utc)
        if stop_requested["value"] or (stop_after is not None and now_utc >= stop_after):
            checkpoint(
                args=args,
                task_id=task_id,
                country_code=country_code,
                station_type=station_type,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                matching_rows=matching_rows,
                matching_sha256=current_matching_sha,
                route_rows=route_rows,
                client=client,
                cache_hit_count=cache_hit_count,
                status="paused",
                message=f"Paused cleanly with {len(route_rows)}/{len(matching_rows)} candidate rows.",
                errors_tail=errors_tail,
            )
            return

        sample = group[0]
        origin_index = int(sample["origin_index"])
        route_rows = [row for row in route_rows if int(row["origin_index"]) != origin_index]
        result = client.call(float(sample["origin_lat"]), float(sample["origin_lon"]), group)
        result["error_message"] = sanitize_api_text(result.get("error_message", ""), client)
        elements = list(result.get("elements", []))
        for index, candidate in enumerate(group):
            element = elements[index] if index < len(elements) else {}
            element_status = normalize_space(element.get("status", ""))
            duration = safe_float((element.get("duration") or {}).get("value"))
            distance = safe_float((element.get("distance") or {}).get("value"))
            provider_status = normalize_space(result.get("provider_status", ""))
            if provider_status == "OK" and element_status == "OK" and duration is not None:
                query_status = "SUCCESS"
                error_message = ""
            elif provider_status == "OK":
                query_status = f"ROUTE_ERROR: {element_status or 'UNKNOWN'}"
                error_message = element_status or "Route element missing."
            else:
                error_message = sanitize_api_text(
                    result.get("error_message", "") or provider_status or "UNKNOWN",
                    client,
                )
                query_status = f"API_ERROR: {error_message}"
                errors_tail.append(
                    {
                        "origin_index": int(candidate["origin_index"]),
                        "candidate_station_id": str(candidate["candidate_station_id"]),
                        "provider_status": provider_status,
                        "error_message": error_message,
                    }
                )
            route_rows.append(
                {
                    "task_id": task_id,
                    "country_name": str(candidate["country_name"]),
                    "country_code": country_code,
                    "station_type": station_type,
                    "route_provider": "google_distance_matrix",
                    "origin_index": int(candidate["origin_index"]),
                    "origin_lon": float(candidate["origin_lon"]),
                    "origin_lat": float(candidate["origin_lat"]),
                    "origin_region_name": str(candidate["origin_region_name"]),
                    "origin_region_code": str(candidate["origin_region_code"]),
                    "origin_road_type": str(candidate["origin_road_type"]),
                    "candidate_rank": int(candidate["candidate_rank"]),
                    "candidate_station_id": str(candidate["candidate_station_id"]),
                    "candidate_station_name": str(candidate["candidate_station_name"]),
                    "candidate_station_lon": float(candidate["candidate_station_lon"]),
                    "candidate_station_lat": float(candidate["candidate_station_lat"]),
                    "candidate_station_region_name": str(candidate["candidate_station_region_name"]),
                    "candidate_station_region_code": str(candidate["candidate_station_region_code"]),
                    "candidate_station_address": str(candidate["candidate_station_address"]),
                    "straight_line_distance_km": float(candidate["straight_line_distance_km"]),
                    "driving_time_sec": "" if duration is None else int(duration),
                    "driving_time_min": "" if duration is None else round(float(duration) / 60.0, 6),
                    "driving_distance_m": "" if distance is None else int(distance),
                    "query_status": query_status,
                    "provider_status": provider_status,
                    "error_message": error_message,
                    "request_started_at_utc": str(result.get("request_started_at_utc", "")),
                    "request_finished_at_utc": str(result.get("request_finished_at_utc", "")),
                    "source_candidate_table": repo_rel(args.matching_csv),
                }
            )
        now = time.time()
        if len(route_rows) % 100 == 0 or now - last_checkpoint >= 30:
            checkpoint(
                args=args,
                task_id=task_id,
                country_code=country_code,
                station_type=station_type,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                matching_rows=matching_rows,
                matching_sha256=current_matching_sha,
                route_rows=route_rows,
                client=client,
                cache_hit_count=cache_hit_count,
                status="running",
                message=f"Processed {len(route_rows)}/{len(matching_rows)} candidate rows.",
                errors_tail=errors_tail,
            )
            last_checkpoint = now
        time.sleep(max(args.pause_sec, 0.0))

    if {route_identity(row) for row in route_rows} != set(matching_by_identity):
        raise RuntimeError("Route loop ended without a complete identity match to the candidate table.")
    checkpoint(
        args=args,
        task_id=task_id,
        country_code=country_code,
        station_type=station_type,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        matching_rows=matching_rows,
        matching_sha256=current_matching_sha,
        route_rows=route_rows,
        client=client,
        cache_hit_count=cache_hit_count,
        status="completed",
        message=(
            f"Completed {len(matching_rows)} candidate rows; "
            f"reserve_used={client.reserve_pool_fallback_used}."
        ),
        errors_tail=errors_tail,
    )
    if count_rows(args.output_all_csv) != len(matching_rows):
        raise RuntimeError("Post-write route row count mismatch.")


if __name__ == "__main__":
    main()
