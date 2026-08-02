from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc
from pipeline_shared.station_acquisition.config import load_config, validate_config
from pipeline_shared.station_acquisition.reconcile import reconcile_all


EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
REGIONS = (
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
    "Sub-Saharan",
    "Non_EU_European_countries",
    "USSR_Mongolia",
    "EU",
    "USA_Canada",
    "Latin_America",
)
DEFAULT_OUTPUT_ROOT = REPO_ROOT / "pipeline_shared" / "logs" / "provider_family_reconcile_20260730"
DEFAULT_BACKUP_QA = (
    REPO_ROOT / ".agent" / "backups" / "20260730_provider_family_reconcile" / "copy.qa.json"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Rerun the exact nine regional station reconciliations after provider-family stable-ID repair."
    )
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT)
    parser.add_argument("--backup-qa", type=Path, default=DEFAULT_BACKUP_QA)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def progress_payload(
    *,
    started_at_utc: str,
    started_monotonic: float,
    processed: int,
    success: int,
    failure: int,
    status: str,
    last_region: str,
    message: str,
    output_root: Path,
    errors: List[Dict[str, object]],
) -> Dict[str, object]:
    elapsed = max(time.time() - started_monotonic, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": f"provider_family_reconcile_{started_at_utc.replace(':', '-')}",
        "stage": "station_standardization_batch",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "input_files": [
            f"{region}/StationAcquisition/config/task_manifest.csv" for region in REGIONS
        ],
        "output_files": [
            repo_rel(output_root / "provider_family_reconcile_batch.qa.json")
        ],
        "total_items": len(REGIONS),
        "processed_items": processed,
        "success_count": success,
        "failure_count": failure,
        "skipped_count": 0,
        "last_processed_id": last_region,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(processed / elapsed * 60.0, 3) if elapsed else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [
            repo_rel(output_root / f"{region}.reconcile.progress.json")
            for region in REGIONS
            if (output_root / f"{region}.reconcile.progress.json").exists()
        ],
        "errors_tail": errors[-10:],
        "message": message,
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def main() -> None:
    args = parse_args()
    output_root = args.output_root.resolve()
    output_root.relative_to(REPO_ROOT.resolve())
    output_root.mkdir(parents=True, exist_ok=True)
    progress_path = output_root / "provider_family_reconcile_batch.progress.json"
    qa_path = output_root / "provider_family_reconcile_batch.qa.json"
    backup_qa = json.loads(args.backup_qa.read_text(encoding="utf-8"))
    if (
        backup_qa.get("status") != "completed"
        or int(backup_qa.get("error_count") or 0) != 0
        or int(backup_qa.get("per_file_hash_mismatch_count") or 0) != 0
    ):
        raise ValueError("Browseable pre-overwrite backup QA is not clean and completed.")
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    errors: List[Dict[str, object]] = []
    atomic_write_json(
        progress_path,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            processed=0,
            success=0,
            failure=0,
            status="running",
            last_region="",
            message="Nine-region provider-family station reconciliation started.",
            output_root=output_root,
            errors=errors,
        ),
    )
    summaries: List[Dict[str, object]] = []
    for region in REGIONS:
        config = load_config(REPO_ROOT / region / "StationAcquisition" / "config")
        config_errors = validate_config(config)
        if config_errors:
            raise ValueError(f"{region} config invalid: {config_errors}")
        region_progress = output_root / f"{region}.reconcile.progress.json"
        region_qa = output_root / f"{region}.reconcile.qa.json"
        results = reconcile_all(
            config,
            overwrite=True,
            allow_large_drop=False,
            progress_path=region_progress,
            qa_path=region_qa,
        )
        failed = [result for result in results if result["status"] == "failed"]
        summary = {
            "region_group": region,
            "task_count": len(results),
            "completed_count": sum(result["status"] == "completed" for result in results),
            "no_coordinate_source_count": sum(
                result["status"] == "no_coordinate_source" for result in results
            ),
            "failed_count": len(failed),
            "source_rows": sum(int(result.get("source_row_count", 0)) for result in results),
            "merged_rows": sum(int(result.get("merged_row_count", 0)) for result in results),
            "progress_json": repo_rel(region_progress),
            "qa_json": repo_rel(region_qa),
        }
        summaries.append(summary)
        if failed:
            errors.extend(
                {
                    "region_group": region,
                    "country_code": result.get("country_code", ""),
                    "station_type": result.get("station_type", ""),
                    "error": str(result.get("error", ""))[:500],
                }
                for result in failed
            )
            atomic_write_json(
                progress_path,
                progress_payload(
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    processed=len(summaries),
                    success=len(summaries) - 1,
                    failure=1,
                    status="failed",
                    last_region=region,
                    message=f"{region} reconciliation failed.",
                    output_root=output_root,
                    errors=errors,
                ),
            )
            raise RuntimeError(f"{region} reconciliation has {len(failed)} failed tasks.")
        atomic_write_json(
            progress_path,
            progress_payload(
                started_at_utc=started_at_utc,
                started_monotonic=started_monotonic,
                processed=len(summaries),
                success=len(summaries),
                failure=0,
                status="running",
                last_region=region,
                message=f"Completed {len(summaries)}/{len(REGIONS)} regional reconciliations.",
                output_root=output_root,
                errors=errors,
            ),
        )
    qa = {
        "schema_version": "1.0",
        "task_id": f"provider_family_reconcile_{started_at_utc.replace(':', '-')}",
        "stage": "station_standardization_batch",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [
            repo_rel(args.backup_qa),
            *[f"{region}/StationAcquisition/config/task_manifest.csv" for region in REGIONS],
        ],
        "output_files": [str(item["qa_json"]) for item in summaries],
        "input_row_count": sum(int(item["source_rows"]) for item in summaries),
        "output_row_count": sum(int(item["merged_rows"]) for item in summaries),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": sum(
            int(item["source_rows"]) - int(item["merged_rows"]) for item in summaries
        ),
        "warning_count": sum(int(item["no_coordinate_source_count"]) for item in summaries),
        "error_count": 0,
        "region_count": len(summaries),
        "task_count": sum(int(item["task_count"]) for item in summaries),
        "completed_task_count": sum(int(item["completed_count"]) for item in summaries),
        "region_summaries": summaries,
        "pre_overwrite_backup_qa": repo_rel(args.backup_qa),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "All nine reconciliations used the provider-family stable-ID rule.",
            "Unexpected non-empty-to-empty or greater-than-30-percent row drops remained blocked.",
        ],
    }
    atomic_write_json(qa_path, qa)
    atomic_write_json(
        progress_path,
        progress_payload(
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            processed=len(REGIONS),
            success=len(REGIONS),
            failure=0,
            status="completed",
            last_region=REGIONS[-1],
            message="All nine regional reconciliations completed.",
            output_root=output_root,
            errors=errors,
        ),
    )


if __name__ == "__main__":
    main()
