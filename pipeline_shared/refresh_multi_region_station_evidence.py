"""Refresh regional station-source evidence after a shared reconciliation change."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PLAN = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
JOBS = {
    "Southwest_Pacific": {
        "heading": "10. 西南太平洋地区（Southwest Pacific）",
        "table": "Southwest_Pacific/Sources/位置信息及来源.md",
    },
    "Southeast_Asia": {
        "heading": "8. 东南亚地区（Southeast Asia）",
        "table": "Southeast_Asia/Sources/位置信息及来源.md",
    },
    "South_Asia": {
        "heading": "7. 南亚地区（South Asia）",
        "table": "South_Asia/Sources/位置信息及来源.md",
    },
    "Sub-Saharan": {
        "heading": "6. 撒哈拉以南（Sub-Saharan Africa）",
        "table": "Sub-Saharan/Sources/位置信息及来源.md",
    },
    "Non_EU_European_countries": {
        "heading": "11. 非欧盟欧洲国家（Non-EU Europe）",
        "table": "Non_EU_European_countries/Sources/位置信息及来源.md",
    },
    "USSR_Mongolia": {
        "heading": "12. 前苏联及蒙古（Commonwealth of Independent States and Mongolia）",
        "table": "USSR_Mongolia/Sources/位置信息及来源.md",
    },
    "EU": {
        "heading": "3. 欧盟（European Union (EU)）",
        "table": "EU/Sources/位置信息及来源.md",
    },
    "USA_Canada": {
        "heading": "2. 美国及加拿大（USA & Canada）",
        "table": "USA_Canada/Sources/位置信息及来源.md",
        "allow_global_subset": True,
    },
    "Latin_America": {
        "heading": "4. 拉丁美洲（Latin America）",
        "table": "Latin_America/Sources/位置信息及来源1.md",
    },
}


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
    parser.add_argument(
        "--log-dir",
        default="pipeline_shared/logs/provider_family_reconcile_20260730",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    regions: List[str] = args.region or list(JOBS)
    log_dir = REPO_ROOT / args.log_dir
    progress_path = log_dir / "station_evidence_refresh_batch.progress.json"
    qa_path = log_dir / "station_evidence_refresh_batch.qa.json"
    started = time.monotonic()
    progress: Dict[str, object] = {
        "schema_version": "1.0",
        "task_id": "multi_region_station_evidence_refresh",
        "stage": "station_source_evidence_finalization_batch",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            "{}/StationAcquisition/config/task_manifest.csv".format(region)
            for region in regions
        ],
        "output_files": [],
        "total_items": len(regions),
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
        "message": "Refreshing regional station-source evidence sequentially.",
        "exec_plan_path": args.exec_plan_path,
    }
    write_json(progress_path, progress)
    results: List[Dict[str, object]] = []
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(REPO_ROOT)
    for region in regions:
        job = JOBS[region]
        command = [
            sys.executable,
            str(REPO_ROOT / "pipeline_shared/finalize_station_source_evidence.py"),
            "--region-group",
            region,
            "--global-heading",
            str(job["heading"]),
            "--global-master",
            "全球分区国家清单_整合版.md",
            "--source-table",
            str(job["table"]),
            "--provider-map",
            "{}/Sources/source_inventory_provider_map.json".format(region),
            "--exec-plan-path",
            args.exec_plan_path,
            "--sync-global",
            "--overwrite",
        ]
        if job.get("allow_global_subset"):
            command.append("--allow-global-subset")
        child_log = log_dir / "{}.station_evidence_refresh.log".format(region)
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
                progress["last_processed_id"] = "{}:running".format(region)
                progress["checkpoint_files"] = [
                    str(
                        (
                            REPO_ROOT
                            / region
                            / "Results/station_source_evidence.progress.json"
                        ).relative_to(REPO_ROOT)
                    ).replace("\\", "/")
                ]
                write_json(progress_path, progress)
        qa_file = REPO_ROOT / region / "Results/station_source_evidence.qa.json"
        child_ok = process.returncode == 0
        if child_ok:
            try:
                child_qa = json.loads(qa_file.read_text(encoding="utf-8"))
                child_ok = int(child_qa.get("error_count", 1)) == 0
            except (OSError, ValueError, TypeError):
                child_ok = False
        result = {
            "region_group": region,
            "return_code": process.returncode,
            "qa_path": str(qa_file.relative_to(REPO_ROOT)).replace("\\", "/"),
            "log_path": str(child_log.relative_to(REPO_ROOT)).replace("\\", "/"),
            "status": "completed" if child_ok else "failed",
        }
        results.append(result)
        progress["processed_items"] = int(progress["processed_items"]) + 1
        progress["last_processed_id"] = region
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        if child_ok:
            progress["success_count"] = int(progress["success_count"]) + 1
        else:
            progress["failure_count"] = int(progress["failure_count"]) + 1
            errors = list(progress["errors_tail"])
            progress["errors_tail"] = (errors + [result])[-10:]
        write_json(progress_path, progress)
        if not child_ok:
            break
    progress["status"] = (
        "completed" if int(progress["failure_count"]) == 0 else "failed"
    )
    progress["updated_at_utc"] = utc_now()
    progress["message"] = "Regional station-source evidence refresh finished."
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
        "input_row_count": len(regions),
        "output_row_count": int(progress["success_count"]),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": int(progress["failure_count"]),
        "notes": [
            "Global source master synchronization was sequential to avoid concurrent writes."
        ],
        "exec_plan_path": args.exec_plan_path,
        "region_results": results,
    }
    write_json(qa_path, qa)
    return 0 if int(progress["failure_count"]) == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
