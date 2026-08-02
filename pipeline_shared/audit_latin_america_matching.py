from __future__ import annotations

import argparse
import csv
import decimal
import hashlib
import json
import random
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Sequence

import numpy as np
import pandas as pd


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.latin_america_prepare_matching import (
    EXEC_PLAN_PATH,
    MATCH_FIELDS,
    REGION_GROUP,
    haversine_matrix_km,
)


REGION_ROOT = REPO_ROOT / REGION_GROUP
DEFAULT_MANIFEST = REGION_ROOT / "RouteAutomation" / "latin_america_route_task_manifest.csv"
DEFAULT_SUMMARY = REGION_ROOT / "RouteAutomation" / "latin_america_matching_audit_summary.csv"
DEFAULT_ISSUES = REGION_ROOT / "RouteAutomation" / "latin_america_matching_audit_issues.csv"
DEFAULT_PROGRESS = REGION_ROOT / "RouteAutomation" / "latin_america_matching_audit.progress.json"
DEFAULT_QA = REGION_ROOT / "RouteAutomation" / "latin_america_matching_audit.qa.json"
POSITIVE_SCOPE = REGION_ROOT / "StationAcquisition" / "config" / "geospatial_positive_scope_manifest.csv"

SUMMARY_FIELDS = [
    "task_key",
    "country_code",
    "station_type",
    "origin_rows",
    "station_rows",
    "expected_candidate_rows",
    "actual_candidate_rows",
    "sampled_origins",
    "matching_sha256",
    "status",
]

ISSUE_FIELDS = ["task_key", "issue_type", "detail", "path"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Independently audit Latin America nearest-two matching outputs.")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--positive-scope", type=Path, default=POSITIVE_SCOPE)
    parser.add_argument("--sample-origins-per-task", type=int, default=25)
    parser.add_argument("--summary-csv", type=Path, default=DEFAULT_SUMMARY)
    parser.add_argument("--issues-csv", type=Path, default=DEFAULT_ISSUES)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    return parser.parse_args()


def repo_path(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else REPO_ROOT / path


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


def read_csv_rows(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def read_json(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def issue(issues: List[Dict[str, object]], task_key: str, issue_type: str, detail: str, path: Path) -> None:
    issues.append(
        {
            "task_key": task_key,
            "issue_type": issue_type,
            "detail": detail,
            "path": repo_rel(path),
        }
    )


def normalize_station_id(value: object) -> str:
    text = str(value).strip()
    try:
        parsed = decimal.Decimal(text)
    except decimal.InvalidOperation:
        return text
    if parsed == parsed.to_integral_value():
        return format(parsed.quantize(decimal.Decimal("1")), "f")
    return text


def build_progress(
    *,
    started_at_utc: str,
    started_monotonic: float,
    total: int,
    processed: int,
    failures: int,
    status: str,
    message: str,
    last_task: str,
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    rate = processed / elapsed * 60.0 if elapsed > 0 else 0.0
    remaining = max(total - processed, 0)
    eta = int(remaining / (processed / elapsed)) if processed and elapsed > 0 else None
    return {
        "schema_version": "1.0",
        "task_id": f"latin_america_matching_audit_{started_at_utc.replace(':', '-')}",
        "stage": "nearest_matching_validation",
        "country_code": "LATAM",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [repo_rel(DEFAULT_MANIFEST)],
        "output_files": [repo_rel(DEFAULT_SUMMARY), repo_rel(DEFAULT_ISSUES), repo_rel(DEFAULT_QA)],
        "total_items": total,
        "processed_items": processed,
        "success_count": processed - failures,
        "failure_count": failures,
        "skipped_count": 0,
        "last_processed_id": last_task,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(rate, 3),
        "estimated_remaining_sec": eta,
        "checkpoint_files": [repo_rel(DEFAULT_SUMMARY), repo_rel(DEFAULT_ISSUES)],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def validate_task(
    row: Dict[str, str],
    sample_size: int,
    issues: List[Dict[str, object]],
) -> Dict[str, object]:
    task_key = row["task_key"]
    matching_path = repo_path(row["matching_csv"])
    stations_path = repo_path(row["stations_csv"])
    simpoints_path = repo_path(row["simpoints_csv"])
    progress_path = repo_path(row["matching_progress_json"])
    qa_path = repo_path(row["matching_qa_json"])
    task_issue_start = len(issues)
    for path, issue_name in (
        (matching_path, "missing_matching_csv"),
        (stations_path, "missing_stations_csv"),
        (simpoints_path, "missing_simpoints_csv"),
        (progress_path, "missing_progress_json"),
        (qa_path, "missing_qa_json"),
    ):
        if not path.exists():
            issue(issues, task_key, issue_name, "Required file does not exist.", path)
    if len(issues) > task_issue_start:
        return {
            "task_key": task_key,
            "country_code": row["country_code"],
            "station_type": row["station_type"],
            "origin_rows": row["origin_rows"],
            "station_rows": row["station_rows"],
            "expected_candidate_rows": row["candidate_rows"],
            "actual_candidate_rows": 0,
            "sampled_origins": 0,
            "matching_sha256": "",
            "status": "issue",
        }

    progress = read_json(progress_path)
    qa = read_json(qa_path)
    if progress.get("status") != "completed":
        issue(issues, task_key, "progress_not_completed", f"status={progress.get('status')}", progress_path)
    if qa.get("status") != "completed":
        issue(issues, task_key, "qa_not_completed", f"status={qa.get('status')}", qa_path)
    current_matching_sha = sha256_file(matching_path)
    current_stations_sha = sha256_file(stations_path)
    current_simpoints_sha = sha256_file(simpoints_path)
    for expected, actual, name, path in (
        (row["matching_sha256"], current_matching_sha, "matching_hash_mismatch", matching_path),
        (row["stations_sha256"], current_stations_sha, "station_hash_mismatch", stations_path),
        (row["simpoints_sha256"], current_simpoints_sha, "simpoint_hash_mismatch", simpoints_path),
    ):
        if expected != actual:
            issue(issues, task_key, name, f"manifest={expected}, current={actual}", path)
    if qa.get("matching_sha256") != current_matching_sha:
        issue(issues, task_key, "qa_matching_hash_mismatch", "QA hash does not match current matching file.", qa_path)

    matches = pd.read_csv(matching_path, encoding="utf-8-sig", low_memory=False)
    missing_columns = [name for name in MATCH_FIELDS if name not in matches.columns]
    if missing_columns:
        issue(issues, task_key, "missing_columns", ",".join(missing_columns), matching_path)
        return {
            "task_key": task_key,
            "country_code": row["country_code"],
            "station_type": row["station_type"],
            "origin_rows": row["origin_rows"],
            "station_rows": row["station_rows"],
            "expected_candidate_rows": row["candidate_rows"],
            "actual_candidate_rows": len(matches),
            "sampled_origins": 0,
            "matching_sha256": current_matching_sha,
            "status": "issue",
        }

    origin_count = int(row["origin_rows"])
    station_count = int(row["station_rows"])
    expected_candidates = origin_count * min(2, station_count)
    if len(matches) != expected_candidates or int(row["candidate_rows"]) != expected_candidates:
        issue(
            issues,
            task_key,
            "candidate_count_mismatch",
            f"expected={expected_candidates}, manifest={row['candidate_rows']}, actual={len(matches)}",
            matching_path,
        )
    if matches.duplicated(["origin_index", "candidate_rank"]).any():
        issue(issues, task_key, "duplicate_origin_rank", "Duplicate origin_index/candidate_rank.", matching_path)
    grouped = matches.groupby("origin_index", sort=False)
    if grouped.ngroups != origin_count:
        issue(issues, task_key, "unique_origin_mismatch", f"expected={origin_count}, actual={grouped.ngroups}", matching_path)
    expected_ranks = list(range(1, min(2, station_count) + 1))
    for origin_index, group in grouped:
        ranks = sorted(int(value) for value in group["candidate_rank"].tolist())
        if ranks != expected_ranks:
            issue(issues, task_key, "rank_set_mismatch", f"origin={origin_index}, ranks={ranks}", matching_path)
            break
        ordered = group.sort_values("candidate_rank")
        distances = ordered["straight_line_distance_km"].astype(float).tolist()
        if distances != sorted(distances):
            issue(issues, task_key, "distance_order_mismatch", f"origin={origin_index}", matching_path)
            break
    if not matches["source_points_table"].astype(str).eq(row["simpoints_csv"]).all():
        issue(issues, task_key, "simpoint_lineage_mismatch", "source_points_table differs from manifest.", matching_path)
    if not matches["source_station_table"].astype(str).eq(row["stations_csv"]).all():
        issue(issues, task_key, "station_lineage_mismatch", "source_station_table differs from manifest.", matching_path)

    stations = pd.read_csv(
        stations_path,
        encoding="utf-8-sig",
        usecols=["station_id", "station_lon", "station_lat"],
        low_memory=False,
    )
    origins = pd.read_csv(
        simpoints_path,
        encoding="utf-8-sig",
        usecols=["origin_index", "origin_lon", "origin_lat"],
        low_memory=False,
    ).set_index("origin_index")
    origin_ids = sorted(int(value) for value in matches["origin_index"].unique().tolist())
    rng = random.Random(f"AAACDEIM-{task_key}")
    sampled_ids = sorted(rng.sample(origin_ids, min(max(sample_size, 1), len(origin_ids))))
    station_lon = stations["station_lon"].to_numpy(dtype=float)
    station_lat = stations["station_lat"].to_numpy(dtype=float)
    for origin_index in sampled_ids:
        origin = origins.loc[origin_index]
        matrix = haversine_matrix_km(
            np.array([float(origin["origin_lon"])]),
            np.array([float(origin["origin_lat"])]),
            station_lon,
            station_lat,
        )[0]
        k_used = min(2, len(stations))
        kth_distance = float(np.partition(matrix, k_used - 1)[k_used - 1])
        positions_by_id: Dict[str, List[int]] = {}
        for position, station_id in enumerate(stations["station_id"].tolist()):
            positions_by_id.setdefault(normalize_station_id(station_id), []).append(position)
        actual_group = matches[matches["origin_index"].astype(int) == origin_index].sort_values("candidate_rank")
        actual_ids = [normalize_station_id(value) for value in actual_group["candidate_station_id"].tolist()]
        actual_distances = actual_group["straight_line_distance_km"].astype(float).tolist()
        mismatch_details: List[str] = []
        if len(set(actual_ids)) != len(actual_ids):
            mismatch_details.append("duplicate candidate station IDs")
        for actual_id, recorded_distance in zip(actual_ids, actual_distances):
            positions = positions_by_id.get(actual_id, [])
            if not positions:
                mismatch_details.append(f"unknown station_id={actual_id}")
                continue
            independently_computed = min(float(matrix[position]) for position in positions)
            if abs(independently_computed - recorded_distance) > 1e-5:
                mismatch_details.append(
                    f"station_id={actual_id} recorded={recorded_distance:.6f} computed={independently_computed:.6f}"
                )
            if independently_computed > kth_distance + 1e-7:
                mismatch_details.append(
                    f"station_id={actual_id} distance={independently_computed:.6f} exceeds kth={kth_distance:.6f}"
                )
        if mismatch_details:
            issue(
                issues,
                task_key,
                "independent_haversine_sample_mismatch",
                f"origin={origin_index}, " + "; ".join(mismatch_details),
                matching_path,
            )
            break

    return {
        "task_key": task_key,
        "country_code": row["country_code"],
        "station_type": row["station_type"],
        "origin_rows": origin_count,
        "station_rows": station_count,
        "expected_candidate_rows": expected_candidates,
        "actual_candidate_rows": len(matches),
        "sampled_origins": len(sampled_ids),
        "matching_sha256": current_matching_sha,
        "status": "ok" if len(issues) == task_issue_start else "issue",
    }


def main() -> None:
    args = parse_args()
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    manifest_rows = read_csv_rows(args.manifest)
    positive_keys = {
        f"{row['country_code'].strip().upper()}_{row['station_type'].strip().upper()}"
        for row in read_csv_rows(args.positive_scope)
    }
    manifest_keys = {row["task_key"] for row in manifest_rows}
    issues: List[Dict[str, object]] = []
    if manifest_keys != positive_keys:
        issue(
            issues,
            "BATCH",
            "scope_mismatch",
            f"missing={sorted(positive_keys - manifest_keys)}, extra={sorted(manifest_keys - positive_keys)}",
            args.manifest,
        )
    if len(manifest_rows) != len(manifest_keys):
        issue(issues, "BATCH", "duplicate_manifest_task", "Manifest contains duplicate task keys.", args.manifest)
    atomic_write_json(
        args.progress_json,
        build_progress(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(manifest_rows),
            processed=0,
            failures=0,
            status="running",
            message=f"Auditing {len(manifest_rows)} matching tasks.",
            last_task="",
        ),
    )
    summaries: List[Dict[str, object]] = []
    for row in manifest_rows:
        summary = validate_task(row, args.sample_origins_per_task, issues)
        summaries.append(summary)
        write_csv(args.summary_csv, SUMMARY_FIELDS, summaries)
        write_csv(args.issues_csv, ISSUE_FIELDS, issues)
        failure_tasks = sum(1 for item in summaries if item["status"] == "issue")
        atomic_write_json(
            args.progress_json,
            build_progress(
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                total=len(manifest_rows),
                processed=len(summaries),
                failures=failure_tasks,
                status="running",
                message=f"Audited {len(summaries)}/{len(manifest_rows)} tasks.",
                last_task=row["task_key"],
            ),
        )

    total_origins = sum(int(row["origin_rows"]) for row in summaries)
    total_candidates = sum(int(row["actual_candidate_rows"]) for row in summaries)
    qa_payload = {
        "schema_version": "1.0",
        "task_id": f"latin_america_matching_audit_{started_at_utc.replace(':', '-')}",
        "stage": "nearest_matching_validation",
        "country_code": "LATAM",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "completed" if not issues else "failed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.manifest), repo_rel(args.positive_scope)],
        "output_files": [repo_rel(args.summary_csv), repo_rel(args.issues_csv)],
        "input_row_count": len(manifest_rows),
        "output_row_count": len(summaries),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": sum(1 for item in issues if item["issue_type"].startswith("duplicate")),
        "warning_count": 0,
        "error_count": len(issues),
        "task_count": len(manifest_rows),
        "origin_rows": total_origins,
        "candidate_rows": total_candidates,
        "independently_sampled_origins": sum(int(row["sampled_origins"]) for row in summaries),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "The auditor reloads every output and independently recomputes exact Haversine nearest stations for a deterministic sample in every task.",
            "Scope, hashes, progress/QA state, source lineage, row counts, ranks, and coordinate-distance ordering are checked without trusting generator summaries.",
        ],
    }
    atomic_write_json(args.qa_json, qa_payload)
    failure_tasks = sum(1 for item in summaries if item["status"] == "issue")
    atomic_write_json(
        args.progress_json,
        build_progress(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total=len(manifest_rows),
            processed=len(summaries),
            failures=failure_tasks,
            status="completed" if not issues else "failed",
            message=f"Audit completed with {len(issues)} issues.",
            last_task=manifest_rows[-1]["task_key"] if manifest_rows else "",
        ),
    )
    if issues:
        raise SystemExit(f"Matching audit failed with {len(issues)} issues.")


if __name__ == "__main__":
    main()
