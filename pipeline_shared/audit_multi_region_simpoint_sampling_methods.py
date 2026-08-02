"""Audit whether route-run simulated origins were sampled from roads, not only ADM0."""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
TASK_MANIFEST = AUTOMATION_ROOT / "multi_region_route_task_manifest.csv"
AUDIT_CSV = AUTOMATION_ROOT / "multi_region_simpoint_sampling_method_audit.csv"
PROGRESS_JSON = AUTOMATION_ROOT / "multi_region_simpoint_sampling_method_audit.progress.json"
QA_JSON = AUTOMATION_ROOT / "multi_region_simpoint_sampling_method_audit.qa.json"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
FALLBACK_TOKENS = {
    "adm0",
    "adm0_polygon",
    "adm0_polygon_fallback",
    "bbox",
    "bbox_fallback",
    "polygon",
    "polygon_fallback",
    "random",
    "uniform",
    "uniform_polygon",
}
FIELDS = [
    "region_group",
    "country_code",
    "simpoints_csv",
    "point_rows",
    "origin_road_type_values",
    "origin_road_type_fallback_rows",
    "source_pbf_values",
    "sample_domain_method_values",
    "qa_json",
    "qa_status",
    "qa_warning_count",
    "qa_error_count",
    "qa_sampling_method",
    "qa_coordinate_validation_method",
    "qa_point_count_final",
    "qa_osm_measured_road_length_km",
    "qa_osm_road_segment_count",
    "sampling_classification",
    "canonical_road_sampling_acceptable",
    "notes",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Audit road-derived versus polygon-fallback simulated origins."
    )
    parser.add_argument("--task-manifest", type=Path, default=TASK_MANIFEST)
    parser.add_argument("--audit-csv", type=Path, default=AUDIT_CSV)
    parser.add_argument("--progress-json", type=Path, default=PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=QA_JSON)
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def load_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def normalize(value: object) -> str:
    return str(value or "").strip().lower()


def values_text(counter: Counter[str]) -> str:
    return " | ".join(f"{key or '<blank>'}:{value}" for key, value in sorted(counter.items()))


def build_progress(
    *,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    args: argparse.Namespace,
    total_items: int,
    processed_items: int,
    acceptable: int,
    failed: int,
    status: str,
    last_id: str,
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started_monotonic, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simulated_point_sampling_method_audit",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at_utc,
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.audit_csv), repo_rel(args.qa_json)],
        "total_items": total_items,
        "processed_items": processed_items,
        "success_count": acceptable,
        "failure_count": failed,
        "skipped_count": 0,
        "last_processed_id": last_id,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed_items / elapsed * 60.0, 3) if processed_items and elapsed else 0.0,
        "estimated_remaining_sec": (
            int((total_items - processed_items) / (processed_items / elapsed))
            if processed_items and elapsed
            else None
        ),
        "checkpoint_files": [repo_rel(args.audit_csv)] if args.audit_csv.exists() else [],
        "errors_tail": [],
        "message": f"Audited {processed_items}/{total_items} country simulated-point sampling methods.",
        "exec_plan_path": args.exec_plan_path,
    }


def audit_country(region: str, country: str, relative: str) -> Dict[str, object]:
    path = REPO_ROOT / relative
    rows = load_csv(path)
    road_types = Counter(normalize(row.get("origin_road_type")) for row in rows)
    source_pbfs = Counter(normalize(row.get("source_pbf")) for row in rows)
    domains = Counter(normalize(row.get("sample_domain_method")) for row in rows)
    fallback_rows = sum(
        count for token, count in road_types.items() if token in FALLBACK_TOKENS or not token
    )
    qa_path = path.with_suffix(".qa.json")
    qa: Dict[str, object] = {}
    if qa_path.is_file():
        qa = json.loads(qa_path.read_text(encoding="utf-8"))
    qa_sampling = normalize(qa.get("sampling_method"))
    qa_coordinate = normalize(qa.get("coordinate_validation_method"))
    qa_segments = int(qa.get("osm_road_segment_count") or 0)
    qa_measured = float(qa.get("osm_measured_road_length_km") or 0)
    qa_output_rows = int(qa.get("output_row_count") or -1)
    qa_point_count = int(qa.get("point_count_final") or -1)
    row_count_consistent = (
        qa_output_rows == len(rows)
        and qa_point_count == len(rows)
    )

    evidence_fallback = (
        fallback_rows == len(rows)
        or qa_sampling in FALLBACK_TOKENS
        or any(token in FALLBACK_TOKENS for token in source_pbfs)
    )
    evidence_road = (
        bool(rows)
        and fallback_rows == 0
        and row_count_consistent
        and qa_segments > 0
        and qa_measured > 0
        and (
            qa_sampling in {"osm", "road", "roads", "road_network", "osm_road", "pbf_road"}
            or any(
                token
                and token not in FALLBACK_TOKENS
                and ("pbf" in token or "road" in token or "osm" in token)
                for token in source_pbfs
            )
        )
    )
    if evidence_fallback:
        classification = "polygon_or_bbox_fallback"
        acceptable = False
        notes = "Origins are inside ADM0 but are not evidenced as road-derived samples."
    elif evidence_road:
        classification = "road_network_sample"
        acceptable = True
        notes = "Origin road types and QA/source evidence support road-derived sampling."
    else:
        classification = "unknown_or_unproven"
        acceptable = False
        notes = (
            "Road-derived sampling could not be proven with exact intended/output row "
            "counts plus positive OSM length and segment evidence."
        )
    return {
        "region_group": region,
        "country_code": country,
        "simpoints_csv": relative,
        "point_rows": len(rows),
        "origin_road_type_values": values_text(road_types),
        "origin_road_type_fallback_rows": fallback_rows,
        "source_pbf_values": values_text(source_pbfs),
        "sample_domain_method_values": values_text(domains),
        "qa_json": repo_rel(qa_path) if qa_path.exists() else "",
        "qa_status": qa.get("status", ""),
        "qa_warning_count": qa.get("warning_count", ""),
        "qa_error_count": qa.get("error_count", ""),
        "qa_sampling_method": qa.get("sampling_method", ""),
        "qa_coordinate_validation_method": qa.get("coordinate_validation_method", ""),
        "qa_point_count_final": qa.get("point_count_final", ""),
        "qa_osm_measured_road_length_km": qa_measured,
        "qa_osm_road_segment_count": qa_segments,
        "sampling_classification": classification,
        "canonical_road_sampling_acceptable": acceptable,
        "notes": notes,
    }


def main() -> None:
    args = parse_args()
    task_rows = load_csv(args.task_manifest)
    countries: Dict[tuple[str, str], str] = {}
    for row in task_rows:
        key = (row["region_group"], row["country_code"])
        relative = row["simpoints_csv"]
        if key in countries and countries[key] != relative:
            raise RuntimeError(f"Multiple simulated-point tables for {key}: {countries[key]} vs {relative}")
        countries[key] = relative
    if len(countries) != 170:
        raise RuntimeError(f"Expected 170 route-scope countries, found {len(countries)}.")
    task_id = f"multi_region_simpoint_sampling_audit_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.monotonic()
    outputs: List[Dict[str, object]] = []
    atomic_write_json(
        args.progress_json,
        build_progress(
            task_id=task_id,
            started_at_utc=started_at_utc,
            started_monotonic=started_monotonic,
            args=args,
            total_items=len(countries),
            processed_items=0,
            acceptable=0,
            failed=0,
            status="running",
            last_id="",
        ),
    )
    for index, ((region, country), relative) in enumerate(sorted(countries.items()), start=1):
        outputs.append(audit_country(region, country, relative))
        if index % 25 == 0 or index == len(countries):
            write_csv(args.audit_csv, FIELDS, outputs)
            acceptable = sum(bool(row["canonical_road_sampling_acceptable"]) for row in outputs)
            atomic_write_json(
                args.progress_json,
                build_progress(
                    task_id=task_id,
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    args=args,
                    total_items=len(countries),
                    processed_items=index,
                    acceptable=acceptable,
                    failed=index - acceptable,
                    status="running",
                    last_id=f"{region}__{country}",
                ),
            )
    classifications = Counter(str(row["sampling_classification"]) for row in outputs)
    unacceptable = [
        row for row in outputs if not bool(row["canonical_road_sampling_acceptable"])
    ]
    status = "completed" if not unacceptable else "failed"
    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simulated_point_sampling_method_audit",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.task_manifest)],
        "output_files": [repo_rel(args.audit_csv)],
        "input_row_count": len(countries),
        "output_row_count": len(outputs),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(unacceptable),
        "error_count": len(unacceptable),
        "classification_counts": dict(classifications),
        "road_network_sample_country_count": classifications.get("road_network_sample", 0),
        "polygon_or_bbox_fallback_country_count": classifications.get("polygon_or_bbox_fallback", 0),
        "unknown_or_unproven_country_count": classifications.get("unknown_or_unproven", 0),
        "unacceptable_countries": [
            f"{row['region_group']}__{row['country_code']}" for row in unacceptable
        ],
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "ADM0 containment alone does not establish road-derived simulated origins.",
            "Polygon/bbox fallback points are retained as evidence but fail canonical road-accessibility sampling.",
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
            total_items=len(countries),
            processed_items=len(outputs),
            acceptable=len(outputs) - len(unacceptable),
            failed=len(unacceptable),
            status=status,
            last_id=f"{outputs[-1]['region_group']}__{outputs[-1]['country_code']}",
        ),
    )
    print(json.dumps(qa_payload, ensure_ascii=False, indent=2))
    if unacceptable:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
