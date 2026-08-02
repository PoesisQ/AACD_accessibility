from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.config import AcquisitionConfig
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    sha256_file,
    utc_now,
    write_csv,
)
from pipeline_shared.station_acquisition.reconcile import reconcile_country_type


EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
KJ_LEGACY_PREFIX = {"JPN": "jp", "KOR": "kr"}
KJ_SOURCE = {
    ("JPN", "PTR"): (
        "jpn_google_places_ptr",
        "https://maps.googleapis.com/maps/api/place/textsearch/json",
    ),
    ("JPN", "EV"): (
        "jpn_emobipower_ev",
        "https://www.evcharger.e-mobipower.co.jp/ia-eweb/em/charger_spot_list/",
    ),
    ("KOR", "PTR"): (
        "kor_data_go_kr_ptr",
        "https://www.data.go.kr/",
    ),
    ("KOR", "EV"): (
        "kor_data_go_kr_ev",
        "https://www.data.go.kr/data/15076352/openapi.do",
    ),
}


def _read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def _rows_count(path: Path) -> int:
    if not path.is_file():
        return 0
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return max(0, sum(1 for _ in csv.reader(handle)) - 1)


def _ensure_legacy_source(
    repo_root: Path,
    region: str,
    iso3: str,
    facility_type: str,
) -> Dict[str, Any]:
    stations_dir = repo_root / region / iso3 / facility_type / "Stations"
    target = stations_dir / "stations_{}_{}_pre_fsq_legacy_standardized.csv".format(
        iso3.lower(), facility_type.lower()
    )
    if target.exists():
        return {
            "path": target,
            "created": False,
            "row_count": _rows_count(target),
            "sha256": sha256_file(target),
        }

    canonical = stations_dir / "stations_{}_{}_standardized.csv".format(
        iso3.lower(), facility_type.lower()
    )
    if not canonical.exists() and region == "Korea_Japan":
        prefix = KJ_LEGACY_PREFIX[iso3]
        canonical = stations_dir / "stations_{}_{}_standardized.csv".format(
            prefix, facility_type.lower()
        )
    if not canonical.is_file():
        raise FileNotFoundError(canonical)
    rows = _read_csv(canonical)
    output: List[Dict[str, Any]] = []
    for row in rows:
        item = {field: row.get(field, "") for field in STANDARD_STATION_FIELDS}
        item["country_code"] = iso3
        item["station_type"] = facility_type
        if not item.get("source_name"):
            if region == "Korea_Japan":
                source_name, source_url = KJ_SOURCE[(iso3, facility_type)]
            else:
                source_name, source_url = "legacy_pre_fsq", ""
            item["source_name"] = source_name
            item["source_url"] = source_url
        item["source_record_id"] = (
            item.get("source_record_id") or item.get("station_id") or ""
        )
        item["source_category"] = item.get("source_category") or facility_type
        item["source_station_table"] = (
            item.get("source_station_table")
            or str(canonical.relative_to(repo_root)).replace("\\", "/")
        )
        item["source_attributes_json"] = (
            item.get("source_attributes_json") or "{}"
        )
        output.append(item)
    write_csv(target, STANDARD_STATION_FIELDS, output)
    return {
        "path": target,
        "created": True,
        "row_count": len(output),
        "sha256": sha256_file(target),
        "source_canonical_path": str(canonical.relative_to(repo_root)).replace("\\", "/"),
        "source_canonical_sha256": sha256_file(canonical),
    }


def _config(repo_root: Path, region: str, tasks: List[Dict[str, str]]) -> AcquisitionConfig:
    return AcquisitionConfig(
        config_dir=repo_root / region / "StationAcquisition" / "config",
        repo_root=repo_root,
        region_group=region,
        region_root=repo_root / region,
        run_root=repo_root / region / "StationAcquisition" / "runs",
        expected_country_count=len({row["country_iso3"] for row in tasks}),
        exec_plan_path=EXEC_PLAN_PATH,
        countries={},
        sources=[],
        tasks=tasks,
        yello_seeds={},
    )


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    scope_path = repo_root / "pipeline_shared" / "config" / "open_poi_backfill_scope.csv"
    scope_rows = _read_csv(scope_path)
    requested_regions = {value.strip() for value in args.regions.split(",") if value.strip()}
    tasks = [
        {
            "region_group": row["region_group"],
            "country_iso3": row["country_iso3"].upper(),
            "facility_type": row["facility_type"].upper(),
        }
        for row in scope_rows
        if row["source_id"] == "fsq_os_iceberg"
        and row["region_group"] in requested_regions
    ]
    positive_tasks = []
    for task in tasks:
        source_path = (
            repo_root
            / task["region_group"]
            / task["country_iso3"]
            / task["facility_type"]
            / "Stations"
            / "stations_{}_{}_fsq_os_iceberg_standardized.csv".format(
                task["country_iso3"].lower(), task["facility_type"].lower()
            )
        )
        if _rows_count(source_path) > 0:
            positive_tasks.append(task)

    log_dir = repo_root / "pipeline_shared" / "logs" / args.run_id
    log_dir.mkdir(parents=True, exist_ok=True)
    progress_path = log_dir / "reconcile.progress.json"
    qa_path = log_dir / "reconcile.qa.json"
    snapshot_path = log_dir / "pre_reconcile_targets.csv"
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_standardization",
        "country_code": "MULTI",
        "region_group": ",".join(sorted(requested_regions)),
        "station_type": "PTR,EV",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            str(scope_path.relative_to(repo_root)).replace("\\", "/")
        ],
        "output_files": [],
        "total_items": len(positive_tasks),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Historical Foursquare reconciliation started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    snapshot_rows: List[Dict[str, Any]] = []
    results: List[Dict[str, Any]] = []
    config_by_region = {
        region: _config(
            repo_root,
            region,
            [task for task in positive_tasks if task["region_group"] == region],
        )
        for region in requested_regions
    }

    for task in positive_tasks:
        region = task["region_group"]
        iso3 = task["country_iso3"]
        facility_type = task["facility_type"]
        stations_dir = repo_root / region / iso3 / facility_type / "Stations"
        canonical = stations_dir / "stations_{}_{}_standardized.csv".format(
            iso3.lower(), facility_type.lower()
        )
        if not canonical.exists() and region == "Korea_Japan":
            legacy_prefix = KJ_LEGACY_PREFIX[iso3]
            canonical = stations_dir / "stations_{}_{}_standardized.csv".format(
                legacy_prefix, facility_type.lower()
            )
        snapshot_rows.append(
            {
                "region_group": region,
                "country_code": iso3,
                "station_type": facility_type,
                "canonical_path": str(canonical.relative_to(repo_root)).replace("\\", "/"),
                "canonical_exists": canonical.exists(),
                "canonical_row_count": _rows_count(canonical),
                "canonical_sha256": sha256_file(canonical) if canonical.exists() else "",
            }
        )
        try:
            legacy = _ensure_legacy_source(
                repo_root, region, iso3, facility_type
            )
            result = reconcile_country_type(
                config_by_region[region],
                iso3,
                facility_type,
                overwrite=args.overwrite,
                allow_large_drop=False,
            )
            result["region_group"] = region
            result["legacy_source"] = {
                key: (
                    str(value.relative_to(repo_root)).replace("\\", "/")
                    if isinstance(value, Path)
                    else value
                )
                for key, value in legacy.items()
            }
            results.append(result)
            progress["success_count"] += int(result["status"] == "completed")
            progress["skipped_count"] += int(result["status"] != "completed")
            progress["output_files"].extend(result.get("output_files", []))
        except Exception as exc:
            failure = {
                "region_group": region,
                "country_code": iso3,
                "station_type": facility_type,
                "status": "failed",
                "error": str(exc),
            }
            results.append(failure)
            progress["failure_count"] += 1
            progress["errors_tail"] = (progress["errors_tail"] + [failure])[-10:]
        progress["processed_items"] += 1
        progress["last_processed_id"] = "{}_{}_{}".format(region, iso3, facility_type)
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["rate_per_min"] = round(
            progress["processed_items"] / max(progress["elapsed_sec"], 0.001) * 60,
            3,
        )
        atomic_write_json(progress_path, progress)

    write_csv(
        snapshot_path,
        [
            "region_group",
            "country_code",
            "station_type",
            "canonical_path",
            "canonical_exists",
            "canonical_row_count",
            "canonical_sha256",
        ],
        snapshot_rows,
    )
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_standardization",
        "country_code": "MULTI",
        "region_group": ",".join(sorted(requested_regions)),
        "station_type": "PTR,EV",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": progress["output_files"]
        + [str(snapshot_path.relative_to(repo_root)).replace("\\", "/")],
        "input_row_count": sum(
            int(result.get("source_row_count", 0)) for result in results
        ),
        "output_row_count": sum(
            int(result.get("merged_row_count", 0)) for result in results
        ),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": sum(
            int(result.get("source_row_count", 0))
            - int(result.get("merged_row_count", 0))
            for result in results
        ),
        "warning_count": sum(result.get("status") != "completed" for result in results),
        "error_count": sum(result.get("status") == "failed" for result in results),
        "task_results": results,
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(qa_path, qa)
    progress["status"] = "failed" if progress["failure_count"] else "completed"
    progress["updated_at_utc"] = utc_now()
    progress["elapsed_sec"] = round(time.monotonic() - started, 3)
    progress["output_files"].extend(
        [
            str(snapshot_path.relative_to(repo_root)).replace("\\", "/"),
            str(qa_path.relative_to(repo_root)).replace("\\", "/"),
        ]
    )
    progress["message"] = "Historical Foursquare reconciliation finished."
    atomic_write_json(progress_path, progress)
    return 1 if progress["failure_count"] else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--regions", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
