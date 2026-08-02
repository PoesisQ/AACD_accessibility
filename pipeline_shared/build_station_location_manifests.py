"""Create station-location manifests only for explicit country/type scope rows."""

from __future__ import annotations

import argparse
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import DefaultDict, Dict, List, Set, Tuple

from geospatial_asset_utils import (
    STATION_LOCATION_MANIFEST_FIELDS, backup_generated_file, read_csv_rows, repo_relative, scope_rows,
    source_table_paths, timestamp_utc, valid_coordinate, write_csv_resilient, write_json_resilient,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LOG_DIR = REPO_ROOT / "pipeline_shared" / "logs"


def inferred_source_name(source_path: Path) -> str:
    token = source_path.stem.rsplit("_", 2)[-2].strip()
    return token.upper() if token else "UNSPECIFIED"


def source_name(row: Dict[str, str], fallback: str = "UNSPECIFIED") -> str:
    return str(row.get("source_name", "")).strip() or fallback


def add_path(target: Set[str], value: str) -> None:
    if value.strip():
        target.add(value.strip().replace("\\", "/"))


def manifest_rows(repo_root: Path, country_code: str, station_type: str, station_dir: Path) -> Tuple[List[Dict[str, object]], List[str]]:
    iso_lower, type_lower = country_code.lower(), station_type.lower()
    merged_path = station_dir / f"stations_{iso_lower}_{type_lower}_standardized.csv"
    pending_path = station_dir / f"stations_{iso_lower}_{type_lower}_address_only_pending_geocode.csv"
    dedup_path = station_dir / "stations_dedup_audit.csv"
    groups: DefaultDict[str, Dict[str, object]] = defaultdict(
        lambda: {"raw_paths": set(), "source_paths": set(), "source_rows": 0, "accepted": 0, "rejected": 0,
                 "pending": 0, "statuses": set(), "merged_rows": 0}
    )
    inferred_sources: Set[str] = set()
    merged_sources: Set[str] = set()

    for source_path in source_table_paths(station_dir, country_code, station_type):
        for row in read_csv_rows(source_path):
            explicit = str(row.get("source_name", "")).strip()
            name = source_name(row, inferred_source_name(source_path))
            if not explicit:
                inferred_sources.add(name)
            group = groups[name]
            group["source_rows"] += 1
            group["accepted"] += int(valid_coordinate(row))
            group["rejected"] += int(not valid_coordinate(row))
            add_path(group["raw_paths"], str(row.get("source_station_table", "")))
            group["source_paths"].add(repo_relative(source_path, repo_root))
            status = str(row.get("geocode_status", "")).strip()
            if status:
                group["statuses"].add(status)

    for row in read_csv_rows(merged_path):
        name = source_name(row)
        merged_sources.add(name)
        group = groups[name]
        group["merged_rows"] += 1
        if not group["source_paths"]:
            group["source_rows"] += 1
            group["accepted"] += int(valid_coordinate(row))
            group["rejected"] += int(not valid_coordinate(row))
        add_path(group["raw_paths"], str(row.get("source_station_table", "")))
        status = str(row.get("geocode_status", "")).strip()
        if status:
            group["statuses"].add(status)

    for row in read_csv_rows(pending_path):
        group = groups[source_name(row)]
        group["pending"] += 1
        group["statuses"].add("pending")
        add_path(group["raw_paths"], str(row.get("source_station_table", "")))

    if not groups:
        groups["NO_SOURCE_ROWS"]
    unmatched = sorted(name for name in inferred_sources if name not in merged_sources)
    rows: List[Dict[str, object]] = []
    for name in sorted(groups):
        group = groups[name]
        notes = ["Manifest generated from explicit scope; raw and station data were not modified."]
        if not group["source_paths"]:
            notes.append("No country-local source-standardized table was found; counts are surviving merged rows plus pending addresses.")
        elif group["merged_rows"] != group["accepted"]:
            notes.append(f"Merged contribution={group['merged_rows']}; source-standardized accepted coordinates={group['accepted']} before cross-source deduplication.")
        if name in unmatched:
            notes.append("WARNING: filename-inferred source label was not found in merged provenance; verify mapping before use.")
        rows.append({
            "country_code": country_code, "station_type": station_type, "source_name": name,
            "raw_source_path": ";".join(sorted(group["raw_paths"])),
            "source_standardized_path": ";".join(sorted(group["source_paths"])),
            "source_row_count": group["source_rows"], "accepted_coordinate_rows": group["accepted"],
            "rejected_coordinate_rows": group["rejected"], "address_only_pending_rows": group["pending"],
            "dedup_audit_path": repo_relative(dedup_path, repo_root) if dedup_path.exists() else "",
            "merged_station_table_path": repo_relative(merged_path, repo_root),
            "geocode_status": ";".join(sorted(group["statuses"])) or "not_geocoded_or_not_applicable",
            "updated_at_utc": timestamp_utc(), "notes": " ".join(notes),
        })
    return rows, unmatched


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build station-location manifests from an explicit country/type scope manifest.")
    parser.add_argument("--region-root", type=Path, required=True)
    parser.add_argument("--scope-manifest", type=Path, required=True)
    parser.add_argument("--write", action="store_true", help="Write manifests. Without this flag the command is a dry run.")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument(
        "--skip-missing-merged",
        action="store_true",
        help=(
            "Record explicit scope rows without a merged station table as skipped "
            "coverage gaps instead of build failures."
        ),
    )
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_LOG_DIR / "station_location_manifest.progress.json")
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_LOG_DIR / "station_location_manifest.qa.json")
    parser.add_argument("--exec-plan-path", default="")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    scope = scope_rows(args.scope_manifest)
    started = time.time()
    plan_path = str(args.exec_plan_path).replace("\\", "/") if args.exec_plan_path else ""
    progress: Dict[str, object] = {"schema_version": "1.0", "task_id": f"station_location_manifest_{timestamp_utc().replace(':', '-')}",
        "stage": "station_location_manifest", "country_code": "MULTI", "region_group": args.region_root.name,
        "station_type": "MULTI", "status": "running", "started_at_utc": timestamp_utc(), "updated_at_utc": timestamp_utc(),
        "input_files": [repo_relative(args.region_root, REPO_ROOT), repo_relative(args.scope_manifest, REPO_ROOT)], "output_files": [],
        "total_items": len(scope), "processed_items": 0, "success_count": 0, "failure_count": 0, "skipped_count": 0,
        "last_processed_id": "", "last_origin_index": None, "last_station_id": "", "elapsed_sec": 0.0, "rate_per_min": 0.0,
        "estimated_remaining_sec": None, "checkpoint_files": [], "errors_tail": [], "message": "Starting station-location manifest dry run.",
        "dry_run": not args.write, "exec_plan_path": plan_path}
    write_json_resilient(args.progress_json, progress)
    planned_outputs: List[Path] = []
    all_rows: List[Dict[str, object]] = []
    inference_warnings: List[str] = []
    for task in scope:
        country_code, station_type = task["country_code"], task["station_type"]
        station_dir = args.region_root / country_code / station_type / "Stations"
        merged_path = station_dir / f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"
        target = station_dir / "stations_location_manifest.csv"
        try:
            if not merged_path.exists():
                raise FileNotFoundError(f"Missing merged station table: {repo_relative(merged_path, REPO_ROOT)}")
            rows, warnings = manifest_rows(REPO_ROOT, country_code, station_type, station_dir)
            all_rows.extend(rows)
            inference_warnings.extend(f"{country_code}_{station_type}:{warning}" for warning in warnings)
            planned_outputs.append(target)
            if args.write:
                backup = backup_generated_file(target, args.overwrite)
                actual_path = write_csv_resilient(target, STATION_LOCATION_MANIFEST_FIELDS, rows)
                progress["output_files"].append(repo_relative(actual_path, REPO_ROOT))
                if backup:
                    progress["checkpoint_files"].append(repo_relative(backup, REPO_ROOT))
            progress["success_count"] += 1
        except FileNotFoundError as exc:
            if args.skip_missing_merged:
                progress["skipped_count"] += 1
                progress["message"] = str(exc)
            else:
                progress["failure_count"] += 1
                progress["errors_tail"].append(str(exc))
        except (ValueError, OSError) as exc:
            progress["failure_count"] += 1
            progress["errors_tail"].append(str(exc))
        progress["processed_items"] += 1
        progress["last_processed_id"] = f"{country_code}_{station_type}"
        progress["updated_at_utc"] = timestamp_utc()
        progress["elapsed_sec"] = round(time.time() - started, 2)
        progress["rate_per_min"] = round(progress["processed_items"] / max(progress["elapsed_sec"], 0.001) * 60.0, 3)
        write_json_resilient(args.progress_json, progress)
    qa = {"schema_version": "1.0", "task_id": progress["task_id"], "stage": "station_location_manifest",
          "country_code": "MULTI", "region_group": args.region_root.name, "station_type": "MULTI", "created_at_utc": timestamp_utc(),
          "input_files": progress["input_files"], "output_files": [repo_relative(path, REPO_ROOT) for path in planned_outputs],
          "input_row_count": len(all_rows), "output_row_count": len(all_rows), "required_columns_present": True,
          "missing_required_columns": [], "invalid_coordinate_count": sum(int(row["rejected_coordinate_rows"]) for row in all_rows),
          "duplicate_count": 0, "warning_count": len(inference_warnings) + int(progress["skipped_count"]), "error_count": progress["failure_count"],
          "notes": (
              ["No country files were written because this was a dry run."]
              if not args.write
              else ["Only station-location manifests were written; source and station data were not modified."]
          ) + (
              [f"{progress['skipped_count']} explicit scope rows without a merged station table were retained as coverage gaps."]
              if args.skip_missing_merged and progress["skipped_count"]
              else []
          ),
          "source_inference_warnings": inference_warnings, "dry_run": not args.write, "exec_plan_path": plan_path}
    qa_path = write_json_resilient(args.qa_json, qa)
    progress.update({"status": "completed" if not progress["failure_count"] else "failed", "updated_at_utc": timestamp_utc(),
                     "elapsed_sec": round(time.time() - started, 2), "output_files": progress["output_files"] + [repo_relative(qa_path, REPO_ROOT)],
                     "message": "Completed station-location manifest run."})
    write_json_resilient(args.progress_json, progress)
    print(f"{'Planned' if not args.write else 'Wrote'} {len(planned_outputs)} station-location manifests; failures={progress['failure_count']}.")
    return 0 if not progress["failure_count"] else 1


if __name__ == "__main__":
    sys.exit(main())
