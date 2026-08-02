"""Merge terminal scheduler states for retained, continuation, and repair tasks."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


AUTOMATION_ROOT = (
    REPO_ROOT / "pipeline_shared" / "route_automation" / "multi_region_20260730"
)
DEFAULT_MANIFEST = AUTOMATION_ROOT / "multi_region_route_composite_manifest.csv"
DEFAULT_BASE_STATE = (
    AUTOMATION_ROOT / "multi_region_google_route_scheduler_state.paused_server.csv"
)
DEFAULT_CONTINUATION_STATE = (
    AUTOMATION_ROOT / "valid_remainder_google_route_scheduler_state.server.csv"
)
DEFAULT_REPAIR_STATE = (
    AUTOMATION_ROOT / "road_repair_google_route_scheduler_state.server.csv"
)
DEFAULT_REPAIR_COUNTRIES = (
    AUTOMATION_ROOT / "multi_region_simpoint_repair_country_scope.csv"
)
DEFAULT_OUTPUT = AUTOMATION_ROOT / "multi_region_route_composite_state.csv"
DEFAULT_PROGRESS = DEFAULT_OUTPUT.with_suffix(".progress.json")
DEFAULT_QA = DEFAULT_OUTPUT.with_suffix(".qa.json")
EXEC_PLAN_PATH = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)
TOTAL_TASKS = 409
RETAINED_TASKS = 211
CONTINUATION_TASKS = 22
REPAIR_TASKS = 198


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--composite-manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--base-paused-state", type=Path, default=DEFAULT_BASE_STATE)
    parser.add_argument(
        "--continuation-state", type=Path, default=DEFAULT_CONTINUATION_STATE
    )
    parser.add_argument("--repair-state", type=Path, default=DEFAULT_REPAIR_STATE)
    parser.add_argument(
        "--repair-country-scope", type=Path, default=DEFAULT_REPAIR_COUNTRIES
    )
    parser.add_argument("--output-state", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def read_csv(path: Path) -> tuple[List[str], List[Dict[str, str]]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def int_field(row: Dict[str, str], key: str, default: int = -1) -> int:
    value = row.get(key)
    if value is None or value == "":
        return default
    return int(value)


def progress_payload(
    *,
    args: argparse.Namespace,
    task_id: str,
    started_at: str,
    started: float,
    processed: int,
    status: str,
    message: str,
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_composite_state",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.composite_manifest),
            repo_rel(args.base_paused_state),
            repo_rel(args.continuation_state),
            repo_rel(args.repair_state),
            repo_rel(args.repair_country_scope),
        ],
        "output_files": [repo_rel(args.output_state), repo_rel(args.qa_json)],
        "total_items": TOTAL_TASKS,
        "processed_items": processed,
        "success_count": processed if status != "failed" else 0,
        "failure_count": 1 if status == "failed" else 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed / elapsed * 60.0, 3)
        if processed and elapsed
        else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.output_state)]
        if args.output_state.exists()
        else [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def terminal_state_check(
    *,
    task: Dict[str, str],
    state: Dict[str, str],
    source: str,
) -> None:
    key = task["task_key"]
    if state.get("route_status") != "completed":
        raise RuntimeError(f"{source} state is nonterminal for {key}.")
    expected_candidates = int(task["candidate_rows"])
    processed = int_field(state, "processed_candidate_rows")
    success = int_field(state, "success_candidate_rows")
    failure = int_field(state, "failure_candidate_rows")
    total = int_field(state, "total_candidate_rows")
    if (
        processed != expected_candidates
        or total != expected_candidates
        or success < 0
        or failure < 0
        or success + failure != expected_candidates
    ):
        raise RuntimeError(f"{source} candidate accounting differs for {key}.")
    for field in (
        "matching_csv",
        "route_all_csv",
        "route_best_csv",
        "route_progress_json",
        "route_qa_json",
    ):
        if state.get(field) != task.get(field):
            raise RuntimeError(f"{source} state path {field} differs for {key}.")
    for field in ("matching_sha256", "current_matching_sha256"):
        if state.get(field) and state[field] != task["matching_sha256"]:
            raise RuntimeError(f"{source} state matching hash differs for {key}.")


def main() -> None:
    args = parse_args()
    for path in (args.output_state, args.progress_json, args.qa_json):
        if path.exists() and not args.overwrite:
            raise FileExistsError(
                f"Refusing to replace {repo_rel(path)} without --overwrite."
            )
    _, tasks = read_csv(args.composite_manifest)
    base_fields, base_rows = read_csv(args.base_paused_state)
    continuation_fields, continuation_rows = read_csv(args.continuation_state)
    repair_fields, repair_rows = read_csv(args.repair_state)
    _, repair_country_rows = read_csv(args.repair_country_scope)
    if base_fields != continuation_fields or base_fields != repair_fields:
        raise RuntimeError("Scheduler state schemas differ across route scenarios.")
    if len(tasks) != TOTAL_TASKS or len(base_rows) != TOTAL_TASKS:
        raise RuntimeError("Composite manifest or base paused state is not 409 rows.")
    if len(continuation_rows) != CONTINUATION_TASKS:
        raise RuntimeError("Continuation state is not exactly 22 rows.")
    if len(repair_rows) != REPAIR_TASKS:
        raise RuntimeError("Repair state is not exactly 198 rows.")

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"route_composite_state_{started_at.replace(':', '-')}"
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at=started_at,
            started=started,
            processed=0,
            status="running",
            message="Merging terminal state evidence for three route scenarios.",
        ),
    )

    base = {row["task_key"]: row for row in base_rows}
    continuation = {row["task_key"]: row for row in continuation_rows}
    repair = {row["task_key"]: row for row in repair_rows}
    if (
        len(base) != len(base_rows)
        or len(continuation) != len(continuation_rows)
        or len(repair) != len(repair_rows)
    ):
        raise RuntimeError("A scheduler state input contains duplicate task keys.")
    repair_countries = {
        (row["region_group"].strip(), row["country_code"].strip().upper())
        for row in repair_country_rows
    }

    output: List[Dict[str, str]] = []
    source_counts = {"base": 0, "continuation": 0, "repair": 0}
    for task in tasks:
        key = task["task_key"]
        country_key = (
            task["region_group"].strip(),
            task["country_code"].strip().upper(),
        )
        if country_key in repair_countries:
            state = repair.get(key)
            source = "repair"
        elif base.get(key, {}).get("route_status") == "completed":
            state = base[key]
            source = "base"
        else:
            state = continuation.get(key)
            source = "continuation"
        if state is None:
            raise RuntimeError(f"No selected terminal state exists for {key}.")
        terminal_state_check(task=task, state=state, source=source)
        merged = dict(state)
        notes = str(merged.get("notes") or "").strip(";")
        merged["notes"] = (
            f"{notes};composite_state_source={source}"
            if notes
            else f"composite_state_source={source}"
        )
        output.append(merged)
        source_counts[source] += 1

    if source_counts != {
        "base": RETAINED_TASKS - CONTINUATION_TASKS,
        "continuation": CONTINUATION_TASKS,
        "repair": REPAIR_TASKS,
    }:
        raise RuntimeError(f"Composite state source split changed: {source_counts}.")
    if len(output) != TOTAL_TASKS:
        raise RuntimeError("Composite scheduler state row count changed.")
    write_csv(args.output_state, base_fields, output)
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_composite_state",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.composite_manifest),
            repo_rel(args.base_paused_state),
            repo_rel(args.continuation_state),
            repo_rel(args.repair_state),
            repo_rel(args.repair_country_scope),
        ],
        "input_hashes_sha256": {
            repo_rel(path): sha256_file(path)
            for path in (
                args.composite_manifest,
                args.base_paused_state,
                args.continuation_state,
                args.repair_state,
                args.repair_country_scope,
            )
        },
        "output_files": [repo_rel(args.output_state)],
        "input_row_count": len(base_rows) + len(continuation_rows) + len(repair_rows),
        "output_row_count": len(output),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "state_source_counts": source_counts,
        "processed_candidate_rows": sum(
            int(row["processed_candidate_rows"]) for row in output
        ),
        "success_candidate_rows": sum(
            int(row["success_candidate_rows"]) for row in output
        ),
        "failure_candidate_rows": sum(
            int(row["failure_candidate_rows"]) for row in output
        ),
        "output_sha256": sha256_file(args.output_state),
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "189 retained road-valid tasks use the paused original terminal state.",
            "22 retained road-valid tasks use the isolated continuation terminal state.",
            "198 repaired-country tasks use the isolated road-repair terminal state.",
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
            processed=len(output),
            status="completed",
            message=f"Merged terminal state rows with sources {source_counts}.",
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
