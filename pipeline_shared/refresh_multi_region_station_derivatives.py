"""Rebuild station evidence derivatives and browseable deliveries for nine regions."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

from pipeline_shared.refresh_multi_region_station_evidence import JOBS


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PLAN = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
DEFAULT_REGIONS = list(JOBS)


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def write_json(path: Path, payload: Dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    temporary.replace(path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region", action="append", choices=tuple(JOBS))
    parser.add_argument("--exec-plan-path", default=DEFAULT_PLAN)
    parser.add_argument("--delivery-name", default="station_acquisition_20260730")
    parser.add_argument(
        "--log-dir",
        default="pipeline_shared/logs/provider_family_reconcile_20260730",
    )
    return parser.parse_args()


def command_steps(
    regions: Sequence[str], plan: str, delivery_name: str
) -> List[Tuple[str, List[str]]]:
    python = sys.executable
    steps: List[Tuple[str, List[str]]] = [
        (
            "source_contribution_audit",
            [
                python,
                str(REPO_ROOT / "pipeline_shared/audit_station_source_contributions.py"),
                "--regions",
                *regions,
                "--exec-plan-path",
                plan,
                "--overwrite",
            ],
        ),
        (
            "source_priority_attribution",
            [
                python,
                str(
                    REPO_ROOT
                    / "pipeline_shared/audit_station_source_priority_attribution.py"
                ),
                "--regions",
                *regions,
                "--exclude-country",
                "PRK",
                "--exclude-country",
                "USA",
                "--exec-plan-path",
                plan,
                "--overwrite",
            ],
        ),
    ]
    for region in regions:
        job = JOBS[region]
        steps.append(
            (
                "{}_source_readiness".format(region),
                [
                    python,
                    str(
                        REPO_ROOT
                        / "pipeline_shared/refresh_source_readiness_from_evidence.py"
                    ),
                    "--region-group",
                    region,
                    "--exec-plan-path",
                    plan,
                    "--overwrite",
                ],
            )
        )
        inventory = [
            python,
            str(REPO_ROOT / "pipeline_shared/validate_region_source_inventory.py"),
            "--region-group",
            region,
            "--global-heading",
            str(job["heading"]),
            "--exec-plan-path",
            plan,
        ]
        if job.get("allow_global_subset"):
            inventory.append("--allow-global-subset")
        steps.append(("{}_source_inventory".format(region), inventory))
        steps.append(
            (
                "{}_downstream_staleness".format(region),
                [
                    python,
                    str(
                        REPO_ROOT
                        / "pipeline_shared/audit_station_downstream_staleness.py"
                    ),
                    "--region-group",
                    region,
                    "--exec-plan-path",
                    plan,
                    "--overwrite",
                ],
            )
        )
        steps.append(
            (
                "{}_delivery_prepare".format(region),
                [
                    python,
                    str(
                        REPO_ROOT
                        / "pipeline_shared/prepare_station_acquisition_delivery.py"
                    ),
                    "--region-group",
                    region,
                    "--delivery-name",
                    delivery_name,
                    "--exec-plan-path",
                    plan,
                    "--overwrite",
                ],
            )
        )
        steps.append(
            (
                "{}_delivery_validate".format(region),
                [
                    python,
                    str(
                        REPO_ROOT
                        / "pipeline_shared/validate_station_acquisition_delivery.py"
                    ),
                    "--region-group",
                    region,
                    "--delivery-name",
                    delivery_name,
                    "--exec-plan-path",
                    plan,
                ],
            )
        )
        table_name = Path(str(job["table"])).name
        package_inventory = [
            python,
            str(REPO_ROOT / "pipeline_shared/validate_region_source_inventory.py"),
            "--region-group",
            region,
            "--global-heading",
            str(job["heading"]),
            "--package-dir",
            "{}/Delivery/{}".format(region, delivery_name),
            "--package-member",
            "Sources/{}".format(table_name),
            "--audit-csv",
            "{}/Results/source_inventory_package_audit.csv".format(region),
            "--progress-json",
            "{}/Results/source_inventory_package_validation.progress.json".format(
                region
            ),
            "--qa-json",
            "{}/Results/source_inventory_package_validation.qa.json".format(region),
            "--exec-plan-path",
            plan,
        ]
        if job.get("allow_global_subset"):
            package_inventory.append("--allow-global-subset")
        steps.append(
            ("{}_source_inventory_package".format(region), package_inventory)
        )
    return steps


def main() -> int:
    args = parse_args()
    regions = args.region or DEFAULT_REGIONS
    log_dir = REPO_ROOT / args.log_dir
    progress_path = log_dir / "station_derivatives_refresh_batch.progress.json"
    qa_path = log_dir / "station_derivatives_refresh_batch.qa.json"
    steps = command_steps(regions, args.exec_plan_path, args.delivery_name)
    started = time.monotonic()
    progress: Dict[str, object] = {
        "schema_version": "1.0",
        "task_id": "multi_region_station_derivatives_refresh",
        "stage": "station_evidence_delivery_refresh_batch",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            "{}/Results/stations_standardized_merged.csv".format(region)
            for region in regions
        ],
        "output_files": [],
        "total_items": len(steps),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Refreshing source derivatives and browseable deliveries.",
        "exec_plan_path": args.exec_plan_path,
    }
    write_json(progress_path, progress)
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(REPO_ROOT)
    results: List[Dict[str, object]] = []
    for step_id, command in steps:
        child_log = log_dir / "{}.log".format(step_id)
        with child_log.open("w", encoding="utf-8") as handle:
            process = subprocess.Popen(
                command,
                cwd=REPO_ROOT,
                env=environment,
                stdout=handle,
                stderr=subprocess.STDOUT,
                text=True,
            )
            while process.poll() is None:
                time.sleep(15)
                progress["updated_at_utc"] = utc_now()
                progress["elapsed_sec"] = round(time.monotonic() - started, 3)
                progress["last_processed_id"] = "{}:running".format(step_id)
                write_json(progress_path, progress)
        result = {
            "step_id": step_id,
            "return_code": process.returncode,
            "log_path": str(child_log.relative_to(REPO_ROOT)).replace("\\", "/"),
            "status": "completed" if process.returncode == 0 else "failed",
        }
        results.append(result)
        progress["processed_items"] = int(progress["processed_items"]) + 1
        progress["last_processed_id"] = step_id
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        if process.returncode == 0:
            progress["success_count"] = int(progress["success_count"]) + 1
        else:
            progress["failure_count"] = int(progress["failure_count"]) + 1
            errors = list(progress["errors_tail"])
            progress["errors_tail"] = (errors + [result])[-10:]
        write_json(progress_path, progress)
        if process.returncode != 0:
            break
    progress["status"] = (
        "completed" if int(progress["failure_count"]) == 0 else "failed"
    )
    progress["updated_at_utc"] = utc_now()
    progress["message"] = "Station derivative and delivery refresh finished."
    write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": [
            str(qa_path.relative_to(REPO_ROOT)).replace("\\", "/")
        ],
        "input_row_count": len(steps),
        "output_row_count": int(progress["success_count"]),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": int(progress["failure_count"]),
        "notes": [
            "Every delivery is a browseable folder; no compressed archive was created.",
            "Package-aware source validation writes separate QA so the preliminary QA copied into the delivery is not made stale by its own validation.",
        ],
        "exec_plan_path": args.exec_plan_path,
        "step_results": results,
    }
    write_json(qa_path, qa)
    return 0 if int(progress["failure_count"]) == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
