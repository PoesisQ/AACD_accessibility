"""Audit static analysis, visualization, source, and delivery prerequisites."""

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
from pipeline_shared.mena_time_analysis_batch import detect_boundary_file
from pipeline_shared.postprocess_multi_region_route_results import REGION_ORDER
from pipeline_shared.prepare_multi_region_results_delivery import latest_readiness
from pipeline_shared.refresh_multi_region_station_evidence import JOBS


AUTO = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
EXEC_PLAN = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
FIELDS = [
    "region_group",
    "task_count",
    "country_count",
    "source_asset_count",
    "missing_source_asset_count",
    "invalid_unicode_asset_count",
    "adm0_missing_count",
    "adm1_missing_count",
    "station_missing_count",
    "station_hash_mismatch_count",
    "readiness_matrix",
    "status",
    "issues",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--task-manifest",
        type=Path,
        default=AUTO / "multi_region_route_composite_manifest.csv",
    )
    parser.add_argument(
        "--report-csv",
        type=Path,
        default=AUTO / "multi_region_postprocess_readiness_audit.csv",
    )
    parser.add_argument(
        "--progress-json",
        type=Path,
        default=AUTO / "multi_region_postprocess_readiness_audit.progress.json",
    )
    parser.add_argument(
        "--qa-json",
        type=Path,
        default=AUTO / "multi_region_postprocess_readiness_audit.qa.json",
    )
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def progress(
    args: argparse.Namespace,
    task_id: str,
    started_at: str,
    started: float,
    processed: int,
    status: str,
    message: str,
    errors: List[Dict[str, object]],
) -> Dict[str, object]:
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "multi_region_postprocess_readiness_audit",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.report_csv), repo_rel(args.qa_json)],
        "total_items": len(REGION_ORDER),
        "processed_items": processed,
        "success_count": processed - len(errors),
        "failure_count": len(errors),
        "skipped_count": 0,
        "last_processed_id": REGION_ORDER[processed - 1] if processed else "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(max(time.monotonic() - started, 0.0), 3),
        "rate_per_min": None,
        "estimated_remaining_sec": 0 if status in {"completed", "failed"} else None,
        "checkpoint_files": [repo_rel(args.report_csv)] if args.report_csv.exists() else [],
        "errors_tail": errors[-10:],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    for path in (args.report_csv, args.progress_json, args.qa_json):
        if path.exists() and not args.overwrite:
            raise FileExistsError(f"Refusing to replace {repo_rel(path)} without --overwrite.")
    rows = read_csv(args.task_manifest)
    if len(rows) != 409:
        raise RuntimeError(f"Expected 409 composite tasks, found {len(rows)}.")
    keys = [row.get("task_key", "") for row in rows]
    if any(not key for key in keys) or len(set(keys)) != len(keys):
        raise RuntimeError("Composite task keys are blank or duplicated.")
    if {row["country_code"].upper() for row in rows} & {"USA", "PRK"}:
        raise RuntimeError("USA or PRK appears in the final postprocessing scope.")
    if {row["region_group"] for row in rows} != set(REGION_ORDER) or set(REGION_ORDER) != set(JOBS):
        raise RuntimeError("Configured postprocessing, delivery, and manifest region sets differ.")

    started_at = timestamp_utc()
    started = time.monotonic()
    task_id = f"multi_region_postprocess_readiness_{started_at.replace(':', '-')}"
    errors: List[Dict[str, object]] = []
    report: List[Dict[str, object]] = []
    atomic_write_json(args.progress_json, progress(args, task_id, started_at, started, 0, "running", "Auditing static postprocessing prerequisites.", errors))

    global_master = REPO_ROOT / "全球分区国家清单_整合版.md"
    for index, region in enumerate(REGION_ORDER, start=1):
        region_rows = [row for row in rows if row["region_group"] == region]
        countries = sorted({row["country_code"] for row in region_rows})
        region_root = REPO_ROOT / region
        issues: List[str] = []
        try:
            readiness = latest_readiness(region_root)
        except Exception as exc:
            readiness = None
            issues.append(f"readiness_missing:{exc}")
        assets = [
            REPO_ROOT / JOBS[region]["table"],
            region_root / "Sources/source_inventory_provider_map.json",
            region_root / "Sources/MISSING_AND_EXCLUDED.md",
            region_root / "Sources/站点来源贡献统计.md",
            global_master,
        ]
        if readiness is not None:
            assets.append(readiness)
        missing_assets = [path for path in assets if not path.is_file() or path.stat().st_size <= 0]
        issues.extend(f"missing_source_asset:{repo_rel(path)}" for path in missing_assets)
        invalid_unicode_assets = []
        for path in assets:
            if not path.is_file() or path.suffix.lower() not in {".md", ".json", ".csv"}:
                continue
            try:
                text = path.read_text(encoding="utf-8-sig")
            except UnicodeError:
                invalid_unicode_assets.append(path)
                continue
            if "\ufffd" in text:
                invalid_unicode_assets.append(path)
        issues.extend(f"invalid_unicode_asset:{repo_rel(path)}" for path in invalid_unicode_assets)
        adm1_missing = [country for country in countries if detect_boundary_file(country, region) is None]
        adm0_missing = [
            country
            for country in countries
            if not list((region_root / country / "MapData/Basemap").glob("*.geojson"))
        ]
        issues.extend(f"adm1_missing:{country}" for country in adm1_missing)
        issues.extend(f"adm0_missing:{country}" for country in adm0_missing)
        station_missing: List[str] = []
        station_hash_mismatch: List[str] = []
        for row in region_rows:
            path = REPO_ROOT / row["stations_csv"]
            if not path.is_file() or path.stat().st_size <= 0:
                station_missing.append(row["task_key"])
            elif sha256_file(path) != row["stations_sha256"]:
                station_hash_mismatch.append(row["task_key"])
        issues.extend(f"station_missing:{key}" for key in station_missing)
        issues.extend(f"station_hash_mismatch:{key}" for key in station_hash_mismatch)
        report.append(
            {
                "region_group": region,
                "task_count": len(region_rows),
                "country_count": len(countries),
                "source_asset_count": len(assets),
                "missing_source_asset_count": len(missing_assets),
                "invalid_unicode_asset_count": len(invalid_unicode_assets),
                "adm0_missing_count": len(adm0_missing),
                "adm1_missing_count": len(adm1_missing),
                "station_missing_count": len(station_missing),
                "station_hash_mismatch_count": len(station_hash_mismatch),
                "readiness_matrix": repo_rel(readiness) if readiness else "",
                "status": "completed" if not issues else "failed",
                "issues": ";".join(issues),
            }
        )
        if issues:
            errors.append({"region_group": region, "issues": issues})
        write_csv(args.report_csv, FIELDS, report)
        atomic_write_json(args.progress_json, progress(args, task_id, started_at, started, index, "running", f"Audited {index}/{len(REGION_ORDER)} regions.", errors))

    status = "completed" if not errors else "failed"
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "multi_region_postprocess_readiness_audit",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.report_csv)],
        "input_row_count": len(rows),
        "output_row_count": len(report),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": len(errors),
        "region_count": len(report),
        "country_count": len({(row["region_group"], row["country_code"]) for row in rows}),
        "task_count": len(rows),
        "missing_source_asset_count": sum(int(row["missing_source_asset_count"]) for row in report),
        "invalid_unicode_asset_count": sum(int(row["invalid_unicode_asset_count"]) for row in report),
        "adm0_missing_count": sum(int(row["adm0_missing_count"]) for row in report),
        "adm1_missing_count": sum(int(row["adm1_missing_count"]) for row in report),
        "station_missing_count": sum(int(row["station_missing_count"]) for row in report),
        "station_hash_mismatch_count": sum(int(row["station_hash_mismatch_count"]) for row in report),
        "manifest_sha256": sha256_file(args.task_manifest),
        "report_sha256": sha256_file(args.report_csv),
        "errors": errors,
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "This is a static preflight; route-derived analysis and visual files are validated only after terminal route return.",
            "Chinese source filenames are opened as Unicode paths and are not inferred through console rendering.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(args.progress_json, progress(args, task_id, started_at, started, len(report), status, "Static postprocessing readiness audit finished.", errors))
    print(json.dumps(qa, ensure_ascii=False, indent=2))
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
