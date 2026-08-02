"""Run Stage 4 through Stage 6 for the validated 20260730 multi-region route run."""

from __future__ import annotations

import argparse
import csv
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Sequence


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.refresh_multi_region_station_evidence import JOBS


AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
TASK_MANIFEST = AUTOMATION_ROOT / "multi_region_route_task_manifest.csv"
RETURN_STATE = (
    AUTOMATION_ROOT
    / "server_return/control/multi_region_google_route_scheduler_state.csv"
)
ROUTE_AUDIT_QA = AUTOMATION_ROOT / "multi_region_route_result_audit.qa.json"
POSTPROCESS_ROOT = AUTOMATION_ROOT / "postprocessing"
PROGRESS_JSON = POSTPROCESS_ROOT / "multi_region_postprocessing.progress.json"
QA_JSON = POSTPROCESS_ROOT / "multi_region_postprocessing.qa.json"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
REGION_ORDER = (
    "USA_Canada",
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
    "USSR_Mongolia",
    "Non_EU_European_countries",
    "Latin_America",
    "Sub-Saharan",
    "EU",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Postprocess all terminal route results into analysis, visuals, and browseable deliveries."
    )
    parser.add_argument("--task-manifest", type=Path, default=TASK_MANIFEST)
    parser.add_argument("--scheduler-state", type=Path, default=RETURN_STATE)
    parser.add_argument("--route-audit-qa", type=Path, default=ROUTE_AUDIT_QA)
    parser.add_argument("--postprocess-root", type=Path, default=POSTPROCESS_ROOT)
    parser.add_argument("--progress-json", type=Path, default=PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=QA_JSON)
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    parser.add_argument(
        "--delivery-name",
        default="route_results_station_refresh_20260730",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Reuse only phase outputs with terminal progress, clean QA, exact task counts, and current mtimes.",
    )
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def load_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def region_slug(region: str) -> str:
    return region.lower().replace("-", "_")


def build_progress(
    *,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    args: argparse.Namespace,
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    status: str,
    last_id: str,
    message: str,
    checkpoints: Sequence[str],
    errors_tail: Sequence[Dict[str, object]],
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started_monotonic, 0.0)
    rate = processed_items / elapsed * 60.0 if processed_items and elapsed else 0.0
    eta = (
        int((total_items - processed_items) / (processed_items / elapsed))
        if processed_items and elapsed
        else None
    )
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "route_results_postprocessing",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "updated_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.task_manifest),
            repo_rel(args.scheduler_state),
            repo_rel(args.route_audit_qa),
        ],
        "output_files": [repo_rel(args.postprocess_root), repo_rel(args.qa_json)],
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": success_count,
        "failure_count": failure_count,
        "skipped_count": 0,
        "last_processed_id": last_id,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(rate, 3),
        "estimated_remaining_sec": eta,
        "checkpoint_files": list(checkpoints),
        "errors_tail": list(errors_tail)[-10:],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def run_phase(
    *,
    command: Sequence[str],
    phase_id: str,
    log_path: Path,
    args: argparse.Namespace,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    total_phases: int,
    completed_phases: int,
    errors_tail: Sequence[Dict[str, object]],
    checkpoints: Sequence[str],
) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(REPO_ROOT)
    with log_path.open("w", encoding="utf-8", newline="") as log:
        process = subprocess.Popen(
            list(command),
            cwd=REPO_ROOT,
            env=environment,
            stdout=log,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        while process.poll() is None:
            time.sleep(10)
            atomic_write_json(
                args.progress_json,
                build_progress(
                    task_id=task_id,
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    args=args,
                    total_items=total_phases,
                    processed_items=completed_phases,
                    success_count=completed_phases,
                    failure_count=0,
                    status="running",
                    last_id=phase_id,
                    message=f"Running phase {phase_id}; see {repo_rel(log_path)}.",
                    checkpoints=checkpoints,
                    errors_tail=errors_tail,
                ),
            )
    if process.returncode != 0:
        tail = log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
        raise RuntimeError(f"Phase {phase_id} failed with exit {process.returncode}: {tail}")


def completed_phase_is_current(
    *,
    progress_path: Path,
    qa_path: Path,
    input_manifest: Path,
    expected_tasks: int | None = None,
    dependency_paths: Sequence[Path] = (),
) -> bool:
    if not progress_path.is_file() or not qa_path.is_file():
        return False
    try:
        phase_progress = json.loads(progress_path.read_text(encoding="utf-8"))
        phase_qa = json.loads(qa_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if phase_progress.get("status") != "completed" or int(phase_qa.get("error_count") or 0) != 0:
        return False
    if expected_tasks is not None:
        if int(phase_qa.get("input_row_count") or -1) != expected_tasks or int(phase_qa.get("output_row_count") or -1) != expected_tasks:
            return False
    freshness_inputs = [input_manifest, *dependency_paths]
    if any(not path.is_file() for path in freshness_inputs):
        return False
    newest_input = max(path.stat().st_mtime for path in freshness_inputs)
    return progress_path.stat().st_mtime >= newest_input and qa_path.stat().st_mtime >= newest_input


def prepare_manifests(
    *,
    args: argparse.Namespace,
) -> Dict[str, Path]:
    task_rows = load_csv(args.task_manifest)
    state_rows = load_csv(args.scheduler_state)
    if len(task_rows) != 409 or len(state_rows) != 409:
        raise RuntimeError(
            f"Expected 409 task/state rows, got tasks={len(task_rows)}, state={len(state_rows)}."
        )
    if {row["country_code"].upper() for row in task_rows} & {"USA", "PRK"}:
        raise RuntimeError("USA or PRK appears in postprocessing scope.")
    state_by_key = {row["task_key"]: row for row in state_rows}
    if len(state_by_key) != 409:
        raise RuntimeError("Duplicate scheduler task key.")
    if any(
        state_by_key.get(row["task_key"], {}).get("route_status") != "completed"
        for row in task_rows
    ):
        raise RuntimeError("At least one scheduler task is not completed.")

    fieldnames = list(task_rows[0])
    state_fields = [
        "route_status",
        "completion_detail",
        "processed_candidate_rows",
        "success_candidate_rows",
        "failure_candidate_rows",
        "total_candidate_rows",
    ]
    for name in state_fields:
        if name not in fieldnames:
            fieldnames.append(name)
    outputs: Dict[str, Path] = {}
    args.postprocess_root.mkdir(parents=True, exist_ok=True)
    for region in REGION_ORDER:
        subset: List[Dict[str, object]] = []
        for row in task_rows:
            if row["region_group"] != region:
                continue
            merged: Dict[str, object] = dict(row)
            state = state_by_key[row["task_key"]]
            for field in state_fields:
                merged[field] = state.get(field, "")
            subset.append(merged)
        if not subset:
            raise RuntimeError(f"No final tasks found for region {region}.")
        path = (
            args.postprocess_root
            / f"{region_slug(region)}_route_completed_manifest.csv"
        )
        if not path.is_file() or load_csv(path) != subset:
            write_csv(path, fieldnames, subset)
        outputs[region] = path
    if sum(len(load_csv(path)) for path in outputs.values()) != 409:
        raise RuntimeError("Regional postprocessing manifests do not sum to 409 tasks.")
    return outputs


def main() -> None:
    args = parse_args()
    route_audit = json.loads(args.route_audit_qa.read_text(encoding="utf-8"))
    if route_audit.get("status") != "completed" or int(route_audit.get("error_count") or 0):
        raise RuntimeError("Independent route result audit must complete with zero errors first.")
    audit_scope_rows = load_csv(args.task_manifest)
    expected_candidates = sum(int(row["candidate_rows"]) for row in audit_scope_rows)
    expected_origins = sum(int(row["origin_rows"]) for row in audit_scope_rows)
    if int(route_audit.get("route_candidate_rows") or 0) != expected_candidates:
        raise RuntimeError(
            "Route audit candidate total differs from the selected task manifest."
        )
    if int(route_audit.get("best_rows") or 0) != expected_origins:
        raise RuntimeError(
            "Route audit best-row total differs from the selected task manifest."
        )

    task_id = f"multi_region_route_postprocess_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.monotonic()
    total_phases = len(REGION_ORDER) * 3 + 1
    completed_phases = 0
    checkpoints: List[str] = []
    errors_tail: List[Dict[str, object]] = []
    args.postprocess_root.mkdir(parents=True, exist_ok=True)
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            args=args,
            total_items=total_phases,
            processed_items=0,
            success_count=0,
            failure_count=0,
            status="running",
            last_id="manifest_preparation",
            message="Preparing exact per-region postprocessing manifests.",
            checkpoints=[],
            errors_tail=[],
        ),
    )

    try:
        manifests = prepare_manifests(args=args)
        checkpoints.extend(repo_rel(path) for path in manifests.values())
        phase_records: List[Dict[str, object]] = []
        for region in REGION_ORDER:
            manifest = manifests[region]
            region_task_count = len(load_csv(manifest))
            slug = region_slug(region)
            results_root = REPO_ROOT / region / "Results"
            results_root.mkdir(parents=True, exist_ok=True)
            logs_root = args.postprocess_root / "logs"

            analysis_progress = args.postprocess_root / f"{slug}_time_analysis.progress.json"
            analysis_qa = args.postprocess_root / f"{slug}_time_analysis.qa.json"
            analysis_manifest = args.postprocess_root / f"{slug}_time_analysis_manifest.csv"
            analysis_cmd = [
                sys.executable,
                str(REPO_ROOT / "pipeline_shared/mena_time_analysis_batch.py"),
                "--manifest-csv",
                str(manifest),
                "--progress-json",
                str(analysis_progress),
                "--qa-json",
                str(analysis_qa),
                "--task-manifest-csv",
                str(analysis_manifest),
                "--region-group",
                region,
                "--status-column",
                "route_status",
                "--all-csv-column",
                "route_all_csv",
                "--best-csv-column",
                "route_best_csv",
                "--exec-plan-path",
                args.exec_plan_path,
            ]
            phase_id = f"{region}:time_analysis"
            resumed = args.resume and completed_phase_is_current(
                progress_path=analysis_progress,
                qa_path=analysis_qa,
                input_manifest=manifest,
                expected_tasks=region_task_count,
                dependency_paths=(
                    REPO_ROOT / "pipeline_shared/mena_time_analysis_batch.py",
                    REPO_ROOT / "pipeline_shared/analyze_routecal_time.py",
                ),
            )
            if not resumed:
                run_phase(
                    command=analysis_cmd,
                    phase_id=phase_id,
                    log_path=logs_root / f"{slug}_time_analysis.log",
                    args=args,
                    task_id=task_id,
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    total_phases=total_phases,
                    completed_phases=completed_phases,
                    errors_tail=errors_tail,
                    checkpoints=checkpoints,
                )
            completed_phases += 1
            checkpoints.extend(
                [repo_rel(analysis_manifest), repo_rel(analysis_qa)]
            )
            phase_records.append({"phase": phase_id, "status": "resumed_completed" if resumed else "completed"})

            standard_progress = results_root / "route_results_standardize.progress.json"
            standard_qa = results_root / "route_results_standardize.qa.json"
            standard_cmd = [
                sys.executable,
                str(REPO_ROOT / "pipeline_shared/mena_route_results_standardize.py"),
                "--manifest-csv",
                str(manifest),
                "--results-root",
                str(results_root),
                "--progress-json",
                str(standard_progress),
                "--qa-json",
                str(standard_qa),
                "--require-visuals",
                "--overwrite",
                "--region-group",
                region,
                "--status-column",
                "route_status",
                "--all-csv-column",
                "route_all_csv",
                "--best-csv-column",
                "route_best_csv",
                "--qa-json-column",
                "route_qa_json",
                "--progress-json-column",
                "route_progress_json",
                "--exec-plan-path",
                args.exec_plan_path,
            ]
            phase_id = f"{region}:results_standardization"
            resumed = args.resume and completed_phase_is_current(
                progress_path=standard_progress,
                qa_path=standard_qa,
                input_manifest=manifest,
                expected_tasks=region_task_count,
                dependency_paths=(
                    REPO_ROOT / "pipeline_shared/mena_route_results_standardize.py",
                    analysis_manifest,
                    analysis_qa,
                ),
            )
            if not resumed:
                run_phase(
                    command=standard_cmd,
                    phase_id=phase_id,
                    log_path=logs_root / f"{slug}_results_standardization.log",
                    args=args,
                    task_id=task_id,
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    total_phases=total_phases,
                    completed_phases=completed_phases,
                    errors_tail=errors_tail,
                    checkpoints=checkpoints,
                )
            completed_phases += 1
            checkpoints.append(repo_rel(standard_qa))
            phase_records.append({"phase": phase_id, "status": "resumed_completed" if resumed else "completed"})

            visual_progress = results_root / "regional_visuals.progress.json"
            visual_qa = results_root / "regional_visuals.qa.json"
            visual_cmd = [
                sys.executable,
                str(REPO_ROOT / "pipeline_shared/plot_mena_updated_visuals.py"),
                "--region-group",
                region,
                "--results-root",
                str(results_root),
                "--region-title",
                region.replace("_", " ").replace("-", " "),
                "--progress-json",
                str(visual_progress),
                "--qa-json",
                str(visual_qa),
                "--exec-plan-path",
                args.exec_plan_path,
                "--overwrite",
            ]
            phase_id = f"{region}:regional_visuals"
            resumed = args.resume and completed_phase_is_current(
                progress_path=visual_progress,
                qa_path=visual_qa,
                input_manifest=standard_qa,
                expected_tasks=None,
                dependency_paths=(
                    REPO_ROOT / "pipeline_shared/plot_mena_updated_visuals.py",
                    standard_qa,
                ),
            )
            if not resumed:
                run_phase(
                    command=visual_cmd,
                    phase_id=phase_id,
                    log_path=logs_root / f"{slug}_regional_visuals.log",
                    args=args,
                    task_id=task_id,
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    total_phases=total_phases,
                    completed_phases=completed_phases,
                    errors_tail=errors_tail,
                    checkpoints=checkpoints,
                )
            completed_phases += 1
            checkpoints.append(repo_rel(visual_qa))
            phase_records.append({"phase": phase_id, "status": "resumed_completed" if resumed else "completed"})

        delivery_cmd = [
            sys.executable,
            str(REPO_ROOT / "pipeline_shared/prepare_multi_region_results_delivery.py"),
            "--delivery-name",
            args.delivery_name,
            "--postprocess-root",
            str(args.postprocess_root),
            "--exec-plan-path",
            args.exec_plan_path,
            "--overwrite",
        ]
        for region in REGION_ORDER:
            delivery_cmd.extend(["--region-group", region])
        run_phase(
            command=delivery_cmd,
            phase_id="MULTI:final_delivery",
            log_path=args.postprocess_root / "logs/final_delivery.log",
            args=args,
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            total_phases=total_phases,
            completed_phases=completed_phases,
            errors_tail=errors_tail,
            checkpoints=checkpoints,
        )
        completed_phases += 1
        phase_records.append({"phase": "MULTI:final_delivery", "status": "completed"})

        delivery_task_total = 0
        delivery_file_total = 0
        for region in REGION_ORDER:
            qa_path = REPO_ROOT / region / "Results/final_delivery.qa.json"
            qa = json.loads(qa_path.read_text(encoding="utf-8"))
            if qa.get("status") != "completed" or int(qa.get("error_count") or 0):
                raise RuntimeError(f"Final delivery QA failed for {region}.")
            delivery_task_total += int(qa.get("task_count") or 0)
            delivery_file_total += int(qa.get("delivery_total_file_count") or 0)
        if delivery_task_total != 409:
            raise RuntimeError(
                f"Final delivery task count is {delivery_task_total}, expected 409."
            )
        qa_payload = {
            "schema_version": "1.0",
            "task_id": task_id,
            "stage": "route_results_postprocessing",
            "country_code": "MULTI",
            "region_group": "MULTI",
            "station_type": "MULTI",
            "status": "completed",
            "created_at_utc": timestamp_utc(),
            "updated_at_utc": timestamp_utc(),
            "input_files": [
                repo_rel(args.task_manifest),
                repo_rel(args.scheduler_state),
                repo_rel(args.route_audit_qa),
            ],
            "output_files": [
                repo_rel(args.postprocess_root),
                *[
                    repo_rel(
                        REPO_ROOT
                        / region
                        / "Delivery"
                        / args.delivery_name
                    )
                    for region in REGION_ORDER
                ],
            ],
            "input_row_count": 409,
            "output_row_count": 409,
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "phase_count": len(phase_records),
            "phases": phase_records,
            "delivery_task_count": delivery_task_total,
            "delivery_file_count": delivery_file_total,
            "compressed_archive_created": False,
            "exec_plan_path": args.exec_plan_path,
            "notes": [
                "All nine regions were analyzed, standardized, plotted, and copied into browseable delivery folders.",
                "USA and PRK were excluded by the frozen manifest and postprocessing preflight.",
            ],
        }
        atomic_write_json(args.qa_json, qa_payload)
        atomic_write_json(
            args.progress_json,
            build_progress(
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                args=args,
                total_items=total_phases,
                processed_items=completed_phases,
                success_count=completed_phases,
                failure_count=0,
                status="completed",
                last_id="MULTI:final_delivery",
                message="All route result postprocessing and browseable deliveries completed.",
                checkpoints=checkpoints,
                errors_tail=[],
            ),
        )
        print(json.dumps(qa_payload, ensure_ascii=False, indent=2))
    except Exception as exc:
        errors_tail.append({"phase": completed_phases, "error": str(exc)})
        atomic_write_json(
            args.progress_json,
            build_progress(
                task_id=task_id,
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                args=args,
                total_items=total_phases,
                processed_items=completed_phases,
                success_count=completed_phases,
                failure_count=1,
                status="failed",
                last_id="",
                message="Multi-region route result postprocessing failed.",
                checkpoints=checkpoints,
                errors_tail=errors_tail,
            ),
        )
        raise


if __name__ == "__main__":
    main()
