from __future__ import annotations

import argparse
import csv
import json
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    normalize_text,
    utc_now,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SCOPE = (
    REPO_ROOT / "pipeline_shared" / "config" / "open_poi_backfill_scope.csv"
)
DEFAULT_OUTPUT = (
    REPO_ROOT / "pipeline_shared" / "logs" / "open_poi_backfill_coverage.csv"
)
DEFAULT_PROGRESS = (
    REPO_ROOT
    / "pipeline_shared"
    / "logs"
    / "open_poi_backfill_coverage.progress.json"
)
DEFAULT_QA = (
    REPO_ROOT
    / "pipeline_shared"
    / "logs"
    / "open_poi_backfill_coverage.qa.json"
)
DEFAULT_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)

SOURCE_ALIASES = {
    "fsq_os_iceberg": "fsq_os_iceberg",
    "foursquare_iceberg": "fsq_os_iceberg",
    "osm_geofabrik": "osm_geofabrik",
    "open_charge_map": "open_charge_map",
    "openchargemap": "open_charge_map",
    "ocm": "open_charge_map",
    "overture": "overture_places",
    "overture_places": "overture_places",
}
FILENAME_TOKENS = {
    "fsq_os_iceberg": ("fsq_os_iceberg", "foursquare_iceberg"),
    "osm_geofabrik": ("osm_geofabrik", "_osm_"),
    "open_charge_map": ("openchargemap", "open_charge_map", "_ocm_"),
    "overture_places": ("overture_places", "_overture_"),
}
SUCCESS_PREFIXES = ("completed", "partial")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scope", type=Path, default=DEFAULT_SCOPE)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--exec-plan-path", default=DEFAULT_PLAN)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--fail-on-gap", action="store_true")
    return parser.parse_args()


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def row_count(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return max(0, sum(1 for _ in csv.reader(handle)) - 1)


def atomic_csv(
    path: Path,
    fields: Sequence[str],
    rows: Iterable[Mapping[str, Any]],
    *,
    overwrite: bool,
) -> None:
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fields))
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def canonical_source(value: Any) -> str:
    return SOURCE_ALIASES.get(normalize_text(value).lower(), "")


def manifest_index(
    regions: Iterable[str],
) -> Dict[Tuple[str, str, str, str], List[Tuple[Path, Dict[str, Any]]]]:
    output: Dict[
        Tuple[str, str, str, str], List[Tuple[Path, Dict[str, Any]]]
    ] = defaultdict(list)
    for region in sorted(set(regions)):
        run_root = REPO_ROOT / region / "StationAcquisition" / "runs"
        if not run_root.is_dir():
            continue
        for path in run_root.rglob("source_manifest.json"):
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            source = canonical_source(
                payload.get("source_id") or payload.get("source_name")
            )
            iso3 = normalize_text(payload.get("country_iso3")).upper()
            station_type = normalize_text(payload.get("facility_type")).upper()
            if source and iso3 and station_type:
                output[(region, iso3, station_type, source)].append(
                    (path, payload)
                )
    for values in output.values():
        values.sort(key=lambda item: item[0].stat().st_mtime)
    return output


def source_tables(
    region: str, iso3: str, station_type: str, source_id: str
) -> List[Path]:
    station_dir = REPO_ROOT / region / iso3 / station_type / "Stations"
    if not station_dir.is_dir():
        return []
    canonical_name = "stations_{}_{}_standardized.csv".format(
        iso3.lower(), station_type.lower()
    )
    tokens = FILENAME_TOKENS[source_id]
    return sorted(
        path
        for path in station_dir.glob("*.csv")
        if path.name != canonical_name
        and "standardized" in path.name.lower()
        and any(token in path.name.lower() for token in tokens)
    )


def successful(
    values: Sequence[Tuple[Path, Mapping[str, Any]]]
) -> List[Tuple[Path, Mapping[str, Any]]]:
    return [
        item
        for item in values
        if normalize_text(item[1].get("status")).lower().startswith(
            SUCCESS_PREFIXES
        )
    ]


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def main() -> int:
    args = parse_args()
    scope_path = args.scope.resolve()
    output_path = args.output.resolve()
    progress_path = args.progress_json.resolve()
    qa_path = args.qa_json.resolve()
    scope = read_csv(scope_path)
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "open_poi_backfill_coverage",
        "stage": "station_source_acquisition_audit",
        "country_code": "MULTI",
        "region_group": "repository-wide",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [repo_rel(scope_path)],
        "output_files": [],
        "total_items": len(scope),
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
        "message": "Indexing source manifests.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    manifests = manifest_index(row["region_group"] for row in scope)
    results: List[Dict[str, Any]] = []
    state_counts: Counter[str] = Counter()
    for index, spec in enumerate(scope, start=1):
        key = (
            spec["region_group"],
            spec["country_iso3"].upper(),
            spec["facility_type"].upper(),
            spec["source_id"],
        )
        attempts = successful(manifests.get(key, []))
        latest_attempt = attempts[-1] if attempts else None
        positive_attempts = [
            item
            for item in attempts
            if int(item[1].get("accepted_coordinate_rows") or 0) > 0
        ]
        latest_positive = positive_attempts[-1] if positive_attempts else None
        tables = source_tables(*key)
        actual_rows = sum(row_count(path) for path in tables)
        positive_manifest_rows = (
            int(latest_positive[1].get("accepted_coordinate_rows") or 0)
            if latest_positive
            else 0
        )
        latest_attempt_rows = (
            int(latest_attempt[1].get("accepted_coordinate_rows") or 0)
            if latest_attempt
            else 0
        )
        if actual_rows and not latest_positive:
            state = "table_without_positive_manifest"
        elif actual_rows and positive_manifest_rows != actual_rows:
            state = "positive_manifest_table_count_mismatch"
        elif actual_rows:
            state = "positive_validated"
        elif latest_attempt and latest_attempt_rows == 0:
            state = "completed_zero_accepted"
        else:
            state = "missing_attempt_evidence"
        state_counts[state] += 1
        results.append(
            {
                **spec,
                "latest_attempt_manifest": (
                    repo_rel(latest_attempt[0]) if latest_attempt else ""
                ),
                "latest_attempt_status": (
                    latest_attempt[1].get("status", "") if latest_attempt else ""
                ),
                "latest_attempt_accepted_rows": latest_attempt_rows,
                "latest_positive_manifest": (
                    repo_rel(latest_positive[0]) if latest_positive else ""
                ),
                "positive_manifest_accepted_rows": positive_manifest_rows,
                "actual_source_table_paths": ";".join(
                    repo_rel(path) for path in tables
                ),
                "actual_source_table_rows": actual_rows,
                "evidence_state": state,
            }
        )
        if index % 100 == 0 or index == len(scope):
            elapsed = max(time.monotonic() - started, 0.001)
            progress.update(
                {
                    "updated_at_utc": utc_now(),
                    "processed_items": index,
                    "success_count": state_counts["positive_validated"]
                    + state_counts["completed_zero_accepted"],
                    "failure_count": index
                    - state_counts["positive_validated"]
                    - state_counts["completed_zero_accepted"],
                    "last_processed_id": "{}/{}/{}/{}".format(*key),
                    "elapsed_sec": round(elapsed, 3),
                    "rate_per_min": round(index / elapsed * 60, 3),
                    "message": "Auditing exact source/country/type evidence.",
                }
            )
            atomic_write_json(progress_path, progress)
    fields = list(scope[0]) + [
        "latest_attempt_manifest",
        "latest_attempt_status",
        "latest_attempt_accepted_rows",
        "latest_positive_manifest",
        "positive_manifest_accepted_rows",
        "actual_source_table_paths",
        "actual_source_table_rows",
        "evidence_state",
    ]
    atomic_csv(output_path, fields, results, overwrite=args.overwrite)
    gap_count = sum(
        count
        for state, count in state_counts.items()
        if state not in {"positive_validated", "completed_zero_accepted"}
    )
    progress.update(
        {
            "status": "completed",
            "updated_at_utc": utc_now(),
            "processed_items": len(scope),
            "output_files": [repo_rel(output_path), repo_rel(qa_path)],
            "message": "Open POI source coverage audit completed.",
        }
    )
    atomic_write_json(progress_path, progress)
    atomic_write_json(
        qa_path,
        {
            "schema_version": "1.0",
            "task_id": "open_poi_backfill_coverage",
            "stage": "station_source_acquisition_audit",
            "country_code": "MULTI",
            "region_group": "repository-wide",
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": [repo_rel(scope_path)],
            "output_files": [repo_rel(output_path)],
            "input_row_count": len(scope),
            "output_row_count": len(results),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": gap_count,
            "error_count": 0,
            "notes": [
                "Coverage is resolved from exact source_id/country/type manifests and actual source tables.",
                "Zero accepted rows require explicit successful attempt evidence.",
                "A source table without a positive manifest is not readiness evidence.",
            ],
            "state_counts": dict(sorted(state_counts.items())),
            "gap_count": gap_count,
            "exec_plan_path": args.exec_plan_path,
        },
    )
    print(
        json.dumps(
            {
                "scope_rows": len(scope),
                "state_counts": dict(sorted(state_counts.items())),
                "gap_count": gap_count,
                "output": repo_rel(output_path),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 1 if args.fail_on_gap and gap_count else 0


if __name__ == "__main__":
    raise SystemExit(main())
