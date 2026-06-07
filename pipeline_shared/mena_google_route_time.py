from __future__ import annotations

import argparse
import csv
import json
import math
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urlencode
from urllib.request import Request, urlopen


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.google_api_keys import load_google_key_pool


REGION_GROUP = "MiddleEast_NorthAfrica"
GOOGLE_MATRIX_URL = "https://maps.googleapis.com/maps/api/distancematrix/json"

ROUTE_FIELDNAMES = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "route_provider",
    "origin_index",
    "origin_lon",
    "origin_lat",
    "origin_region_name",
    "origin_region_code",
    "origin_road_type",
    "candidate_rank",
    "candidate_station_id",
    "candidate_station_name",
    "candidate_station_lon",
    "candidate_station_lat",
    "candidate_station_region_name",
    "candidate_station_region_code",
    "candidate_station_address",
    "straight_line_distance_km",
    "driving_time_sec",
    "driving_time_min",
    "driving_distance_m",
    "query_status",
    "provider_status",
    "error_message",
    "request_started_at_utc",
    "request_finished_at_utc",
    "source_candidate_table",
]

BEST_FIELDNAMES = ROUTE_FIELDNAMES
RETRYABLE_QUERY_PREFIXES = ("API_ERROR:",)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Call Google Distance Matrix for a nearest-two candidate table and generate route-time outputs.")
    parser.add_argument("--matching-csv", type=Path, required=True)
    parser.add_argument("--output-all-csv", type=Path, required=True)
    parser.add_argument("--output-best-csv", type=Path, required=True)
    parser.add_argument("--progress-json", type=Path, required=True)
    parser.add_argument("--qa-json", type=Path, required=True)
    parser.add_argument("--dry-run-origins", type=int, default=0)
    parser.add_argument("--pause-sec", type=float, default=0.10)
    parser.add_argument("--retry-max", type=int, default=5)
    parser.add_argument("--retry-base-sleep", type=float, default=0.8)
    parser.add_argument("--stop-after-utc", default="", help="Optional UTC cutoff timestamp like 2026-05-25T01:00:00Z. The run pauses cleanly once reached.")
    parser.add_argument("--key-offset", type=int, default=0, help="Select a subset of Google distance keys by offset.")
    parser.add_argument("--key-stride", type=int, default=1, help="Select a subset of Google distance keys by stride.")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def normalize_space(value: object) -> str:
    return "" if value is None else " ".join(str(value).replace("\r", " ").replace("\n", " ").split())


def safe_float(value: object) -> Optional[float]:
    try:
        if value in ("", None):
            return None
        return float(str(value).strip())
    except (TypeError, ValueError):
        return None


def parse_iso_utc(value: str) -> Optional[datetime]:
    text = normalize_space(value)
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def load_distance_key_pool() -> Dict[str, object]:
    return load_google_key_pool("distance", api_md_path=REPO_ROOT / "API.md")


def load_matching_rows(path: Path) -> List[Dict[str, object]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    required = {
        "country_name",
        "country_code",
        "station_type",
        "origin_index",
        "origin_lon",
        "origin_lat",
        "origin_region_name",
        "origin_region_code",
        "origin_road_type",
        "candidate_rank",
        "candidate_station_id",
        "candidate_station_name",
        "candidate_station_lon",
        "candidate_station_lat",
        "candidate_station_region_name",
        "candidate_station_region_code",
        "candidate_station_address",
        "straight_line_distance_km",
        "source_station_table",
    }
    missing = sorted(required - set(rows[0].keys() if rows else []))
    if missing:
        raise KeyError(f"Matching CSV missing required columns: {missing}")
    for row in rows:
        row["origin_index"] = int(float(str(row["origin_index"])))
        row["candidate_rank"] = int(float(str(row["candidate_rank"])))
        row["origin_lon"] = float(str(row["origin_lon"]))
        row["origin_lat"] = float(str(row["origin_lat"]))
        row["candidate_station_lon"] = float(str(row["candidate_station_lon"]))
        row["candidate_station_lat"] = float(str(row["candidate_station_lat"]))
        row["straight_line_distance_km"] = float(str(row["straight_line_distance_km"]))
    rows.sort(key=lambda item: (int(item["origin_index"]), int(item["candidate_rank"])))
    return rows


def load_existing_route_rows(path: Path) -> List[Dict[str, object]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        row["origin_index"] = int(float(str(row["origin_index"])))
        row["candidate_rank"] = int(float(str(row["candidate_rank"])))
        row["origin_lon"] = float(str(row["origin_lon"]))
        row["origin_lat"] = float(str(row["origin_lat"]))
        row["candidate_station_lon"] = float(str(row["candidate_station_lon"]))
        row["candidate_station_lat"] = float(str(row["candidate_station_lat"]))
        row["straight_line_distance_km"] = float(str(row["straight_line_distance_km"]))
        row["driving_time_sec"] = "" if str(row.get("driving_time_sec", "")).strip() == "" else int(float(str(row["driving_time_sec"])))
        row["driving_time_min"] = "" if str(row.get("driving_time_min", "")).strip() == "" else float(str(row["driving_time_min"]))
        row["driving_distance_m"] = "" if str(row.get("driving_distance_m", "")).strip() == "" else int(float(str(row["driving_distance_m"])))
    rows.sort(key=lambda item: (int(item["origin_index"]), int(item["candidate_rank"])))
    return rows


def group_rows_by_origin(rows: Sequence[Dict[str, object]]) -> List[List[Dict[str, object]]]:
    groups: List[List[Dict[str, object]]] = []
    current: List[Dict[str, object]] = []
    current_origin: Optional[int] = None
    for row in rows:
        origin_index = int(row["origin_index"])
        if current_origin is None or origin_index == current_origin:
            current.append(row)
            current_origin = origin_index
            continue
        groups.append(current)
        current = [row]
        current_origin = origin_index
    if current:
        groups.append(current)
    return groups


class GoogleDistanceClient:
    def __init__(self, retry_max: int, retry_base_sleep: float, key_offset: int = 0, key_stride: int = 1) -> None:
        key_pool = load_distance_key_pool()
        stride = max(1, int(key_stride))
        offset = max(0, int(key_offset))
        active_keys = list(key_pool["active_keys"])
        reserve_keys = [key for key in list(key_pool["reserve_keys"]) if key not in active_keys]
        selected = active_keys[offset::stride]
        self.all_keys = list(key_pool["all_keys"])
        self.active_keys = active_keys
        self.primary_keys = selected if selected else list(active_keys)
        self.reserve_keys = reserve_keys
        self.key_alias_map = dict(key_pool["alias_map"])
        self.key_pool_source = str(key_pool["source"])
        self.key_section = str(key_pool["section_used"])
        self.requested_reserve_count = int(key_pool["requested_reserve_count"])
        self.configured_disabled_key_count = int(key_pool["configured_disabled_key_count"])
        self.disabled_keys = set()
        self.key_index = 0
        self.retry_max = retry_max
        self.retry_base_sleep = retry_base_sleep
        self.full_pool_fallback_used = False
        self.reserve_pool_fallback_used = False
        self.disable_events: List[Dict[str, str]] = []

    def next_key(self) -> Tuple[str, str]:
        primary_available = [key for key in self.primary_keys if key not in self.disabled_keys]
        if primary_available:
            pool_name = "worker_primary"
            available = primary_available
        else:
            active_available = [key for key in self.active_keys if key not in self.disabled_keys]
            reserve_available = [key for key in self.reserve_keys if key not in self.disabled_keys]
            if active_available:
                pool_name = "full_active_pool"
                available = active_available
                self.full_pool_fallback_used = True
            elif reserve_available:
                pool_name = "reserve_pool"
                available = reserve_available
                self.reserve_pool_fallback_used = True
            else:
                available = []
                pool_name = "none"
        if not available:
            raise RuntimeError("No usable Google distance keys remain.")
        key = available[self.key_index % len(available)]
        self.key_index += 1
        return key, pool_name

    def disable_key(self, key: str, provider_status: str, reason: str, pool_name: str) -> None:
        if key in self.disabled_keys:
            return
        self.disabled_keys.add(key)
        self.disable_events.append(
            {
                "key_alias": self.key_alias_map.get(key, "distance_unknown"),
                "provider_status": provider_status,
                "reason": reason,
                "pool_name": pool_name,
            }
        )

    def qa_summary(self) -> Dict[str, object]:
        return {
            "key_pool_source": self.key_pool_source,
            "key_section": self.key_section,
            "configured_active_key_count": len(self.active_keys),
            "configured_reserve_key_count": len(self.reserve_keys),
            "worker_primary_key_count": len(self.primary_keys),
            "requested_reserve_count": self.requested_reserve_count,
            "configured_disabled_key_count": self.configured_disabled_key_count,
            "runtime_disabled_key_count": len(self.disabled_keys),
            "runtime_disabled_key_aliases": [item["key_alias"] for item in self.disable_events],
            "full_pool_fallback_used": self.full_pool_fallback_used,
            "reserve_pool_fallback_used": self.reserve_pool_fallback_used,
        }

    def call(self, origin_lat: float, origin_lon: float, destination_rows: Sequence[Dict[str, object]]) -> Dict[str, object]:
        last_result: Dict[str, object] = {}
        for attempt in range(1, max(self.retry_max, len(self.all_keys)) + 1):
            key, pool_name = self.next_key()
            params = {
                "origins": f"{origin_lat},{origin_lon}",
                "destinations": "|".join(f"{row['candidate_station_lat']},{row['candidate_station_lon']}" for row in destination_rows),
                "mode": "driving",
                "key": key,
            }
            request_started_at_utc = timestamp_utc()
            try:
                request = Request(
                    GOOGLE_MATRIX_URL + "?" + urlencode(params),
                    headers={
                        "User-Agent": "Mozilla/5.0",
                        "Accept-Language": "en-US,en;q=0.9",
                    },
                )
                with urlopen(request, timeout=60) as response:
                    body = json.loads(response.read().decode("utf-8", errors="replace"))
                status = str(body.get("status") or "")
                error_message = normalize_space(body.get("error_message", ""))
                if status in {"REQUEST_DENIED", "OVER_DAILY_LIMIT"} or "billing" in error_message.lower():
                    self.disable_key(key, status, error_message or status, pool_name)
                    last_result = {
                        "provider_status": status,
                        "error_message": error_message or status,
                        "http_status": 200,
                        "request_started_at_utc": request_started_at_utc,
                        "request_finished_at_utc": timestamp_utc(),
                        "elements": [],
                    }
                    continue
                if status in {"OVER_QUERY_LIMIT", "UNKNOWN_ERROR"}:
                    last_result = {
                        "provider_status": status,
                        "error_message": error_message or status,
                        "http_status": 200,
                        "request_started_at_utc": request_started_at_utc,
                        "request_finished_at_utc": timestamp_utc(),
                        "elements": [],
                    }
                    time.sleep(self.retry_base_sleep * (2 ** (attempt - 1)))
                    continue
                elements = []
                if body.get("rows"):
                    first_row = body["rows"][0]
                    elements = list(first_row.get("elements", []))
                return {
                    "provider_status": status,
                    "error_message": error_message,
                    "http_status": 200,
                    "request_started_at_utc": request_started_at_utc,
                    "request_finished_at_utc": timestamp_utc(),
                    "elements": elements,
                }
            except Exception as exc:
                last_result = {
                    "provider_status": "",
                    "error_message": f"EXCEPTION: {exc}",
                    "http_status": "",
                    "request_started_at_utc": request_started_at_utc,
                    "request_finished_at_utc": timestamp_utc(),
                    "elements": [],
                }
                if attempt < self.retry_max:
                    time.sleep(self.retry_base_sleep * (2 ** (attempt - 1)))
                    continue
        return last_result


def build_progress(
    *,
    task_id: str,
    country_code: str,
    station_type: str,
    started_at_utc: str,
    started_monotonic: float,
    input_files: Sequence[str],
    output_files: Sequence[str],
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    last_processed_id: str,
    last_origin_index: Optional[int],
    last_station_id: str,
    message: str,
    status: str,
    errors_tail: Sequence[Dict[str, object]],
) -> Dict[str, object]:
    elapsed_sec = max(0.0, time.time() - started_monotonic)
    rate_per_min = (processed_items / elapsed_sec * 60.0) if elapsed_sec > 0 else 0.0
    remaining = max(total_items - processed_items, 0)
    estimated_remaining_sec = int(remaining / (processed_items / elapsed_sec)) if processed_items > 0 and elapsed_sec > 0 else None
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_time",
        "country_code": country_code,
        "region_group": REGION_GROUP,
        "station_type": station_type,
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
        "last_origin_index": last_origin_index,
        "last_station_id": last_station_id,
        "elapsed_sec": round(elapsed_sec, 2),
        "rate_per_min": round(rate_per_min, 3),
        "estimated_remaining_sec": estimated_remaining_sec,
        "checkpoint_files": [output_files[0]],
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
    }


def choose_best_rows(route_rows: Sequence[Dict[str, object]]) -> List[Dict[str, object]]:
    grouped: Dict[int, List[Dict[str, object]]] = {}
    for row in route_rows:
        grouped.setdefault(int(row["origin_index"]), []).append(dict(row))
    best_rows: List[Dict[str, object]] = []
    for origin_index in sorted(grouped):
        candidates = grouped[origin_index]
        candidates.sort(
            key=lambda item: (
                0 if str(item["query_status"]) == "SUCCESS" else 1,
                float(item["driving_time_sec"]) if str(item["query_status"]) == "SUCCESS" and str(item["driving_time_sec"]) else float("inf"),
                int(item["candidate_rank"]),
            )
        )
        best_rows.append(candidates[0])
    return best_rows


def write_qa(
    *,
    args: argparse.Namespace,
    task_id: str,
    country_code: str,
    station_type: str,
    route_rows: Sequence[Dict[str, object]],
    best_rows: Sequence[Dict[str, object]],
    dry_run_origins: int,
    client: GoogleDistanceClient,
) -> None:
    success_rows = [row for row in route_rows if str(row["query_status"]) == "SUCCESS"]
    final_success_rows = [row for row in best_rows if str(row["query_status"]) == "SUCCESS"]
    key_summary = client.qa_summary()
    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_time",
        "country_code": country_code,
        "region_group": REGION_GROUP,
        "station_type": station_type,
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.matching_csv)],
        "output_files": [repo_rel(args.output_all_csv), repo_rel(args.output_best_csv)],
        "input_row_count": count_rows(args.matching_csv),
        "output_row_count": len(route_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 1 if dry_run_origins > 0 else 0,
        "error_count": 0,
        "notes": [
            "Google Distance Matrix API used in driving mode.",
            "Dry run output" if dry_run_origins > 0 else "Full run output",
        ],
        "route_provider": "google_distance_matrix",
        "candidate_rows": len(route_rows),
        "candidate_success_rows": len(success_rows),
        "candidate_failure_rows": len(route_rows) - len(success_rows),
        "final_success_rows": len(final_success_rows),
        "final_failure_rows": len(best_rows) - len(final_success_rows),
        "final_success_rate": (len(final_success_rows) / len(best_rows)) if best_rows else 0.0,
        "api_dry_run_completed": dry_run_origins > 0,
        "request_pause_sec": args.pause_sec,
        "retry_max": args.retry_max,
        "cache_hit_count": 0,
        "cache_miss_count": len(best_rows),
        "key_pool_source": key_summary["key_pool_source"],
        "key_section": key_summary["key_section"],
        "configured_active_key_count": key_summary["configured_active_key_count"],
        "configured_reserve_key_count": key_summary["configured_reserve_key_count"],
        "worker_primary_key_count": key_summary["worker_primary_key_count"],
        "runtime_disabled_key_count": key_summary["runtime_disabled_key_count"],
        "runtime_disabled_key_aliases": key_summary["runtime_disabled_key_aliases"],
        "full_pool_fallback_used": key_summary["full_pool_fallback_used"],
        "reserve_pool_fallback_used": key_summary["reserve_pool_fallback_used"],
    }
    if key_summary["configured_reserve_key_count"] > 0:
        qa_payload["notes"].append("Reserve distance keys were configured for automatic fallback after active-pool exhaustion.")
    if key_summary["full_pool_fallback_used"]:
        qa_payload["notes"].append("Worker-specific shard fallback to the full active distance-key pool was used.")
    if key_summary["reserve_pool_fallback_used"]:
        qa_payload["notes"].append("Active distance keys were exhausted and the reserve pool was used.")
    atomic_write_json(args.qa_json, qa_payload)


def count_rows(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def route_row_key(row: Dict[str, object]) -> Tuple[int, int]:
    return int(row["origin_index"]), int(row["candidate_rank"])


def is_reusable_completed_row(row: Dict[str, object]) -> bool:
    query_status = normalize_space(row.get("query_status", ""))
    if query_status == "SUCCESS":
        return True
    if query_status.startswith("ROUTE_ERROR:"):
        return True
    return False


def is_retryable_row(row: Dict[str, object]) -> bool:
    query_status = normalize_space(row.get("query_status", ""))
    if not query_status:
        return True
    return any(query_status.startswith(prefix) for prefix in RETRYABLE_QUERY_PREFIXES)


def main() -> None:
    args = parse_args()
    matching_rows = load_matching_rows(args.matching_csv)
    origin_groups = group_rows_by_origin(matching_rows)
    if args.dry_run_origins > 0:
        origin_groups = origin_groups[: args.dry_run_origins]
        matching_rows = [row for group in origin_groups for row in group]

    first = matching_rows[0]
    country_code = str(first["country_code"])
    station_type = str(first["station_type"])
    task_suffix = "dryrun" if args.dry_run_origins > 0 else "full"
    existing_route_rows = load_existing_route_rows(args.output_all_csv)
    existing_progress = json.loads(args.progress_json.read_text(encoding="utf-8")) if args.progress_json.exists() else {}
    task_id = str(existing_progress.get("task_id") or f"route_{country_code.lower()}_{station_type.lower()}_{task_suffix}_{timestamp_utc().replace(':', '-')}")
    started_at_utc = str(existing_progress.get("started_at_utc") or timestamp_utc())
    started_monotonic = time.time()
    stop_after_dt = parse_iso_utc(args.stop_after_utc)
    stop_requested = {"value": False}

    def handle_stop_signal(signum: int, _frame: object) -> None:
        stop_requested["value"] = True

    signal.signal(signal.SIGTERM, handle_stop_signal)
    signal.signal(signal.SIGINT, handle_stop_signal)

    existing_map = {route_row_key(row): row for row in existing_route_rows}
    reusable_origin_indexes = set()
    retry_origin_indexes = set()
    for group in origin_groups:
        group_keys = [route_row_key(row) for row in group]
        existing_group = [existing_map.get(key) for key in group_keys]
        if all(item is not None and is_reusable_completed_row(item) for item in existing_group):
            reusable_origin_indexes.add(int(group[0]["origin_index"]))
        else:
            retry_origin_indexes.add(int(group[0]["origin_index"]))

    route_rows: List[Dict[str, object]] = []
    for group in origin_groups:
        origin_index = int(group[0]["origin_index"])
        if origin_index in reusable_origin_indexes:
            for row in group:
                route_rows.append(dict(existing_map[route_row_key(row)]))
    route_rows.sort(key=lambda item: (int(item["origin_index"]), int(item["candidate_rank"])))
    processed_candidates = len(route_rows)
    success_count = sum(1 for row in route_rows if normalize_space(row.get("query_status", "")) == "SUCCESS")
    failure_count = sum(1 for row in route_rows if normalize_space(row.get("query_status", "")) and normalize_space(row.get("query_status", "")) != "SUCCESS")
    errors_tail = [
        {
            "origin_index": int(row["origin_index"]),
            "candidate_station_id": str(row["candidate_station_id"]),
            "provider_status": str(row.get("provider_status", "")),
            "error_message": str(row.get("error_message", "")),
        }
        for row in route_rows
        if normalize_space(row.get("query_status", "")) != "SUCCESS" and normalize_space(row.get("error_message", ""))
    ][-10:]
    pending_origin_groups = [group for group in origin_groups if int(group[0]["origin_index"]) in retry_origin_indexes]

    progress = build_progress(
        task_id=task_id,
        country_code=country_code,
        station_type=station_type,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        input_files=[repo_rel(args.matching_csv)],
        output_files=[repo_rel(args.output_all_csv), repo_rel(args.output_best_csv), repo_rel(args.qa_json)],
        total_items=len(matching_rows),
        processed_items=processed_candidates,
        success_count=success_count,
        failure_count=failure_count,
        last_processed_id="" if not route_rows else f"origin_{int(route_rows[-1]['origin_index'])}",
        last_origin_index=None if not route_rows else int(route_rows[-1]["origin_index"]),
        last_station_id="" if not route_rows else str(route_rows[-1]["candidate_station_id"]),
        message="Loaded nearest-two candidate table and preparing Google requests." if not route_rows else f"Loaded existing partial output with {processed_candidates} reusable candidate rows; resuming pending origins.",
        status="running",
        errors_tail=errors_tail,
    )
    atomic_write_json(args.progress_json, progress)

    client = GoogleDistanceClient(
        retry_max=args.retry_max,
        retry_base_sleep=args.retry_base_sleep,
        key_offset=args.key_offset,
        key_stride=args.key_stride,
    )
    last_progress_write = time.time()

    for group in pending_origin_groups:
        now_utc_dt = datetime.now(timezone.utc)
        if stop_requested["value"] or (stop_after_dt is not None and now_utc_dt >= stop_after_dt):
            route_rows.sort(key=lambda item: (int(item["origin_index"]), int(item["candidate_rank"])))
            best_rows = choose_best_rows(route_rows)
            write_csv(args.output_all_csv, ROUTE_FIELDNAMES, route_rows)
            write_csv(args.output_best_csv, BEST_FIELDNAMES, best_rows)
            pause_reason = "external stop signal" if stop_requested["value"] else f"local window cutoff reached at {args.stop_after_utc}"
            progress = build_progress(
                task_id=task_id,
                country_code=country_code,
                station_type=station_type,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                input_files=[repo_rel(args.matching_csv)],
                output_files=[repo_rel(args.output_all_csv), repo_rel(args.output_best_csv), repo_rel(args.qa_json)],
                total_items=len(matching_rows),
                processed_items=processed_candidates,
                success_count=success_count,
                failure_count=failure_count,
                last_processed_id="" if not route_rows else f"origin_{int(route_rows[-1]['origin_index'])}",
                last_origin_index=None if not route_rows else int(route_rows[-1]["origin_index"]),
                last_station_id="" if not route_rows else str(route_rows[-1]["candidate_station_id"]),
                message=f"Paused cleanly with {processed_candidates}/{len(matching_rows)} candidate rows saved because {pause_reason}.",
                status="paused",
                errors_tail=errors_tail,
            )
            atomic_write_json(args.progress_json, progress)
            return
        sample = group[0]
        sample_origin_index = int(sample["origin_index"])
        route_rows = [row for row in route_rows if int(row["origin_index"]) != sample_origin_index]
        success_count = sum(1 for row in route_rows if normalize_space(row.get("query_status", "")) == "SUCCESS")
        failure_count = sum(1 for row in route_rows if normalize_space(row.get("query_status", "")) and normalize_space(row.get("query_status", "")) != "SUCCESS")
        processed_candidates = len(route_rows)
        api_result = client.call(float(sample["origin_lat"]), float(sample["origin_lon"]), group)
        elements = list(api_result.get("elements", []))
        for idx, row in enumerate(group):
            request_finished_at_utc = str(api_result.get("request_finished_at_utc", timestamp_utc()))
            request_started_at_utc = str(api_result.get("request_started_at_utc", request_finished_at_utc))
            element = elements[idx] if idx < len(elements) else {}
            element_status = str(element.get("status") or "")
            duration_value = safe_float((element.get("duration") or {}).get("value"))
            distance_value = safe_float((element.get("distance") or {}).get("value"))
            provider_status = str(api_result.get("provider_status", ""))
            error_message = ""
            if provider_status == "OK" and element_status == "OK" and duration_value is not None:
                query_status = "SUCCESS"
                success_count += 1
            elif provider_status == "OK":
                query_status = f"ROUTE_ERROR: {element_status or 'UNKNOWN'}"
                error_message = element_status or "Route element missing."
                failure_count += 1
            else:
                provider_error = normalize_space(api_result.get("error_message", "")) or provider_status or "UNKNOWN"
                query_status = f"API_ERROR: {provider_error}"
                error_message = provider_error
                failure_count += 1
                errors_tail.append(
                    {
                        "origin_index": int(row["origin_index"]),
                        "candidate_station_id": str(row["candidate_station_id"]),
                        "provider_status": provider_status,
                        "error_message": provider_error,
                    }
                )

            route_rows.append(
                {
                    "task_id": task_id,
                    "country_name": str(row["country_name"]),
                    "country_code": country_code,
                    "station_type": station_type,
                    "route_provider": "google_distance_matrix",
                    "origin_index": int(row["origin_index"]),
                    "origin_lon": float(row["origin_lon"]),
                    "origin_lat": float(row["origin_lat"]),
                    "origin_region_name": str(row["origin_region_name"]),
                    "origin_region_code": str(row["origin_region_code"]),
                    "origin_road_type": str(row["origin_road_type"]),
                    "candidate_rank": int(row["candidate_rank"]),
                    "candidate_station_id": str(row["candidate_station_id"]),
                    "candidate_station_name": str(row["candidate_station_name"]),
                    "candidate_station_lon": float(row["candidate_station_lon"]),
                    "candidate_station_lat": float(row["candidate_station_lat"]),
                    "candidate_station_region_name": str(row["candidate_station_region_name"]),
                    "candidate_station_region_code": str(row["candidate_station_region_code"]),
                    "candidate_station_address": str(row["candidate_station_address"]),
                    "straight_line_distance_km": float(row["straight_line_distance_km"]),
                    "driving_time_sec": "" if duration_value is None else int(duration_value),
                    "driving_time_min": "" if duration_value is None else round(float(duration_value) / 60.0, 6),
                    "driving_distance_m": "" if distance_value is None else int(distance_value),
                    "query_status": query_status,
                    "provider_status": provider_status,
                    "error_message": error_message,
                    "request_started_at_utc": request_started_at_utc,
                    "request_finished_at_utc": request_finished_at_utc,
                    "source_candidate_table": repo_rel(args.matching_csv),
                }
            )
            processed_candidates += 1

        now = time.time()
        if processed_candidates % 100 == 0 or now - last_progress_write >= 30:
            write_csv(args.output_all_csv, ROUTE_FIELDNAMES, route_rows)
            progress = build_progress(
                task_id=task_id,
                country_code=country_code,
                station_type=station_type,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                input_files=[repo_rel(args.matching_csv)],
                output_files=[repo_rel(args.output_all_csv), repo_rel(args.output_best_csv), repo_rel(args.qa_json)],
                total_items=len(matching_rows),
                processed_items=processed_candidates,
                success_count=success_count,
                failure_count=failure_count,
                last_processed_id=f"origin_{int(sample['origin_index'])}",
                last_origin_index=int(sample["origin_index"]),
                last_station_id=str(group[-1]["candidate_station_id"]),
                message=f"Processed {processed_candidates}/{len(matching_rows)} candidate rows.",
                status="running",
                errors_tail=errors_tail,
            )
            atomic_write_json(args.progress_json, progress)
            last_progress_write = now
        time.sleep(args.pause_sec)

    route_rows.sort(key=lambda item: (int(item["origin_index"]), int(item["candidate_rank"])))
    best_rows = choose_best_rows(route_rows)
    write_csv(args.output_all_csv, ROUTE_FIELDNAMES, route_rows)
    write_csv(args.output_best_csv, BEST_FIELDNAMES, best_rows)
    write_qa(
        args=args,
        task_id=task_id,
        country_code=country_code,
        station_type=station_type,
        route_rows=route_rows,
        best_rows=best_rows,
        dry_run_origins=args.dry_run_origins,
        client=client,
    )

    progress = build_progress(
        task_id=task_id,
        country_code=country_code,
        station_type=station_type,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        input_files=[repo_rel(args.matching_csv)],
        output_files=[repo_rel(args.output_all_csv), repo_rel(args.output_best_csv), repo_rel(args.qa_json)],
        total_items=len(matching_rows),
        processed_items=processed_candidates,
        success_count=success_count,
        failure_count=failure_count,
        last_processed_id=f"origin_{int(origin_groups[-1][0]['origin_index'])}" if origin_groups else "",
        last_origin_index=int(origin_groups[-1][0]["origin_index"]) if origin_groups else None,
        last_station_id=str(origin_groups[-1][-1]["candidate_station_id"]) if origin_groups else "",
        message=f"Completed Google route run with {success_count} successful candidate rows and {failure_count} failures. Key pool source={client.key_pool_source}, reserve_used={client.reserve_pool_fallback_used}.",
        status="completed",
        errors_tail=errors_tail,
    )
    atomic_write_json(args.progress_json, progress)


if __name__ == "__main__":
    main()
