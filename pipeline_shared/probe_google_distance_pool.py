from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path
from typing import Dict, List
from urllib.parse import urlencode
from urllib.request import Request, urlopen


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.google_api_keys import load_google_key_pool


REGION_GROUP = "Latin_America"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"
GOOGLE_MATRIX_URL = "https://maps.googleapis.com/maps/api/distancematrix/json"
AUTOMATION_ROOT = REPO_ROOT / REGION_GROUP / "RouteAutomation"
DEFAULT_MANIFEST = AUTOMATION_ROOT / "latin_america_route_task_manifest.csv"
DEFAULT_RESULTS = AUTOMATION_ROOT / "google_distance_key_probe.csv"
DEFAULT_PROGRESS = AUTOMATION_ROOT / "google_distance_key_probe.progress.json"
DEFAULT_QA = AUTOMATION_ROOT / "google_distance_key_probe.qa.json"

RESULT_FIELDS = [
    "key_alias",
    "pool_type",
    "provider_status",
    "element_status",
    "usable",
    "latency_sec",
    "error_category",
    "tested_at_utc",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Probe every configured Google distance key with one basic element without logging raw keys."
    )
    parser.add_argument("--task-manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--results-csv", type=Path, default=DEFAULT_RESULTS)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--timeout-sec", type=int, default=30)
    parser.add_argument(
        "--region-group",
        default=REGION_GROUP,
        help="Batch region label; use MULTI for a cross-region manifest.",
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


def repo_path(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else REPO_ROOT / path


def load_sample(path: Path) -> Dict[str, float]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        manifest_rows = list(csv.DictReader(handle))
    if not manifest_rows:
        raise RuntimeError("Route task manifest is empty.")
    matching_path = repo_path(manifest_rows[0]["matching_csv"])
    with matching_path.open("r", encoding="utf-8-sig", newline="") as handle:
        row = next(csv.DictReader(handle), None)
    if not row:
        raise RuntimeError("Sample matching table is empty.")
    return {
        "origin_lat": float(row["origin_lat"]),
        "origin_lon": float(row["origin_lon"]),
        "destination_lat": float(row["candidate_station_lat"]),
        "destination_lon": float(row["candidate_station_lon"]),
    }


def progress_payload(
    *,
    started_at_utc: str,
    started_monotonic: float,
    total: int,
    processed: int,
    success: int,
    failure: int,
    status: str,
    last_alias: str,
    message: str,
    results_path: Path,
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": f"google_distance_key_probe_{started_at_utc.replace(':', '-')}",
        "stage": "route_api_probe",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(DEFAULT_MANIFEST)],
        "output_files": [repo_rel(results_path), repo_rel(DEFAULT_QA)],
        "total_items": total,
        "processed_items": processed,
        "success_count": success,
        "failure_count": failure,
        "skipped_count": 0,
        "last_processed_id": last_alias,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(processed / elapsed * 60.0, 3) if elapsed > 0 else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(results_path)],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def probe_key(key: str, alias: str, pool_type: str, sample: Dict[str, float], timeout: int) -> Dict[str, object]:
    params = {
        "origins": f"{sample['origin_lat']},{sample['origin_lon']}",
        "destinations": f"{sample['destination_lat']},{sample['destination_lon']}",
        "mode": "driving",
        "key": key,
    }
    started = time.time()
    provider_status = ""
    element_status = ""
    error_category = ""
    try:
        request = Request(
            GOOGLE_MATRIX_URL + "?" + urlencode(params),
            headers={"User-Agent": "AAACDEIM-route-key-probe/1.0"},
        )
        with urlopen(request, timeout=timeout) as response:
            body = json.loads(response.read().decode("utf-8", errors="replace"))
        provider_status = str(body.get("status") or "")
        if body.get("rows"):
            elements = list(body["rows"][0].get("elements", []))
            if elements:
                element_status = str(elements[0].get("status") or "")
        if provider_status != "OK":
            error_category = provider_status or "EMPTY_PROVIDER_STATUS"
        elif element_status != "OK":
            error_category = f"ROUTE_{element_status or 'EMPTY_ELEMENT_STATUS'}"
    except Exception as exc:
        error_category = f"EXCEPTION_{type(exc).__name__}"
    usable = provider_status == "OK" and element_status == "OK"
    return {
        "key_alias": alias,
        "pool_type": pool_type,
        "provider_status": provider_status,
        "element_status": element_status,
        "usable": usable,
        "latency_sec": round(time.time() - started, 3),
        "error_category": error_category,
        "tested_at_utc": timestamp_utc(),
    }


def main() -> None:
    global REGION_GROUP, EXEC_PLAN_PATH, DEFAULT_MANIFEST, DEFAULT_QA
    args = parse_args()
    REGION_GROUP = str(args.region_group)
    EXEC_PLAN_PATH = str(args.exec_plan_path).replace("\\", "/")
    DEFAULT_MANIFEST = args.task_manifest
    DEFAULT_QA = args.qa_json
    key_pool = load_google_key_pool("distance", api_md_path=REPO_ROOT / "API.md")
    active = list(key_pool["active_keys"])
    reserve = list(key_pool["reserve_keys"])
    all_keys = active + [key for key in reserve if key not in active]
    aliases = dict(key_pool["alias_map"])
    if not active or not reserve:
        raise RuntimeError("The server probe requires both active and reserve distance key pools.")
    sample = load_sample(args.task_manifest)
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(all_keys),
            processed=0,
            success=0,
            failure=0,
            status="running",
            last_alias="",
            message=f"Probing {len(all_keys)} configured distance key aliases.",
            results_path=args.results_csv,
        ),
    )
    rows: List[Dict[str, object]] = []
    for key in all_keys:
        pool_type = "active" if key in active else "reserve"
        result = probe_key(
            key,
            aliases.get(key, "distance_unknown"),
            pool_type,
            sample,
            args.timeout_sec,
        )
        rows.append(result)
        write_csv(args.results_csv, RESULT_FIELDS, rows)
        success = sum(1 for row in rows if row["usable"])
        atomic_write_json(
            args.progress_json,
            progress_payload(
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                total=len(all_keys),
                processed=len(rows),
                success=success,
                failure=len(rows) - success,
                status="running",
                last_alias=str(result["key_alias"]),
                message=f"Probed {len(rows)}/{len(all_keys)} aliases.",
                results_path=args.results_csv,
            ),
        )
    success = sum(1 for row in rows if row["usable"])
    failure = len(rows) - success
    qa_payload = {
        "schema_version": "1.0",
        "task_id": f"google_distance_key_probe_{started_at_utc.replace(':', '-')}",
        "stage": "route_api_probe",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "completed" if failure == 0 else "failed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.results_csv)],
        "input_row_count": len(all_keys),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": failure,
        "configured_active_key_count": len(active),
        "configured_reserve_key_count": len(reserve),
        "usable_active_key_count": sum(1 for row in rows if row["pool_type"] == "active" and row["usable"]),
        "usable_reserve_key_count": sum(1 for row in rows if row["pool_type"] == "reserve" and row["usable"]),
        "probed_element_count": len(rows),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Each alias was tested with exactly one basic Distance Matrix element.",
            "Results contain aliases and statuses only; raw key values and request URLs are never written.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(all_keys),
            processed=len(rows),
            success=success,
            failure=failure,
            status="completed" if failure == 0 else "failed",
            last_alias=str(rows[-1]["key_alias"]),
            message=f"Key-pool probe completed: usable={success}, unusable={failure}.",
            results_path=args.results_csv,
        ),
    )
    if failure:
        raise SystemExit(f"{failure} configured distance key aliases were unusable.")


if __name__ == "__main__":
    main()
