"""Build an exact recovery manifest for non-road simulated-origin countries."""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import DefaultDict, Dict, List


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv


AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
DEFAULT_AUDIT = AUTOMATION_ROOT / "multi_region_simpoint_sampling_method_audit.csv"
DEFAULT_OUTPUT = AUTOMATION_ROOT / "multi_region_simpoint_road_recovery_manifest.csv"
DEFAULT_PROGRESS = DEFAULT_OUTPUT.with_suffix(".progress.json")
DEFAULT_QA = DEFAULT_OUTPUT.with_suffix(".qa.json")
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
SEARCH_REGIONS = (
    "EU",
    "Non_EU_European_countries",
    "South_Asia",
    "Sub-Saharan",
    "USA_Canada",
    "USSR_Mongolia",
)
SPECIAL_PBF_PATHS = {
    ("Non_EU_European_countries", "ALB"):
        "Non_EU_European_countries/MapData/OSM/snapshots/"
        "noneu_osm_server_20260729T01/albania-latest.osm.pbf",
    ("Non_EU_European_countries", "AND"):
        "Non_EU_European_countries/MapData/OSM/andorra-latest.osm.pbf",
    ("USA_Canada", "CAN"):
        "USA_Canada/MapData/OSM/canada-latest.osm.pbf",
}
SPECIAL_EXPECTED_SIZE_BYTES = {
    ("USA_Canada", "CAN"): 6_406_355_131,
}
SPECIAL_VERIFICATION_QA = {
    ("USA_Canada", "CAN"):
        "pipeline_shared/route_automation/multi_region_20260730/"
        "canada_pbf_transfer_verified.qa.json",
}
FIELDS = [
    "recovery_key",
    "region_group",
    "country_code",
    "simpoints_csv",
    "simpoints_qa_json",
    "current_point_rows",
    "current_sampling_classification",
    "recovery_pbf_path",
    "recovery_pbf_exists",
    "recovery_pbf_size_bytes",
    "pbf_verification_qa_json",
    "pbf_verification_status",
    "mapping_evidence_files",
    "mapping_candidate_paths",
    "recovery_status",
    "notes",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sampling-audit", type=Path, default=DEFAULT_AUDIT)
    parser.add_argument("--output-csv", type=Path, default=DEFAULT_OUTPUT)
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


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def truthy(value: object) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes"}


def special_verification_status(
    key: tuple[str, str],
    pbf_path: Path,
    actual_size: int,
) -> tuple[bool, str, str]:
    qa_relative = SPECIAL_VERIFICATION_QA.get(key, "")
    if not qa_relative:
        return True, "", "not_required"
    qa_path = REPO_ROOT / qa_relative
    if not qa_path.is_file():
        return False, qa_relative, "missing"
    try:
        qa = json.loads(qa_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False, qa_relative, "invalid_json"
    try:
        stat = pbf_path.stat()
    except OSError:
        return False, qa_relative, "pbf_missing"
    valid = bool(
        qa.get("status") == "completed"
        and int(qa.get("error_count") or 0) == 0
        and qa.get("remote_sha256_comparison_status") == "matched"
        and str(qa.get("local_sha256") or "")
        == str(qa.get("remote_sha256") or "")
        and int(qa.get("actual_size_bytes") or -1) == actual_size
        and int(qa.get("local_file_mtime_ns") or -1) == stat.st_mtime_ns
    )
    return valid, qa_relative, "matched" if valid else "stale_or_failed"


def normalize_candidate(raw: object) -> str:
    text = str(raw or "").strip().replace("\\", "/")
    if not text:
        return ""
    path = Path(text)
    if path.is_absolute():
        try:
            return repo_rel(path)
        except ValueError:
            return text
    return text


def collect_pbf_evidence() -> tuple[
    DefaultDict[tuple[str, str], set[str]],
    DefaultDict[tuple[str, str], set[str]],
]:
    paths: DefaultDict[tuple[str, str], set[str]] = defaultdict(set)
    evidence: DefaultDict[tuple[str, str], set[str]] = defaultdict(set)
    for region in SEARCH_REGIONS:
        run_root = REPO_ROOT / region / "StationAcquisition" / "runs"
        if not run_root.is_dir():
            continue
        for qa_path in run_root.glob("*/acquisition.qa.json"):
            try:
                payload = json.loads(qa_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            for result in payload.get("country_results", []):
                iso3 = str(result.get("country_iso3") or "").strip().upper()
                pbf = normalize_candidate(result.get("pbf_path"))
                if not iso3 or not pbf:
                    continue
                key = (region, iso3)
                paths[key].add(pbf)
                evidence[key].add(repo_rel(qa_path))
    return paths, evidence


def choose_candidate(
    key: tuple[str, str],
    candidates: set[str],
) -> str:
    special = SPECIAL_PBF_PATHS.get(key)
    if special:
        candidates.add(special)
    ranked = sorted(
        candidates,
        key=lambda value: (
            not (REPO_ROOT / value).is_file(),
            "/MapData/OSM/" not in f"/{value}",
            len(value),
            value,
        ),
    )
    return ranked[0] if ranked else ""


def progress_payload(
    *,
    args: argparse.Namespace,
    task_id: str,
    started_at_utc: str,
    started: float,
    total: int,
    processed: int,
    ready: int,
    missing: int,
    status: str,
    last_id: str,
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simpoint_road_recovery_inventory",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "ALL",
        "status": status,
        "started_at_utc": started_at_utc,
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.sampling_audit)],
        "output_files": [repo_rel(args.output_csv), repo_rel(args.qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": ready,
        "failure_count": missing,
        "skipped_count": 0,
        "last_processed_id": last_id,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed / elapsed * 60.0, 3) if processed and elapsed else 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.output_csv)] if args.output_csv.exists() else [],
        "errors_tail": [],
        "message": f"Inventoried road-source recovery readiness for {processed}/{total} countries.",
        "exec_plan_path": args.exec_plan_path,
    }


def main() -> None:
    args = parse_args()
    for output in (args.output_csv, args.progress_json, args.qa_json):
        if output.exists() and not args.overwrite:
            raise FileExistsError(f"Refusing to replace {repo_rel(output)} without --overwrite.")
    audit_rows = read_csv(args.sampling_audit)
    invalid = [
        row for row in audit_rows
        if not truthy(row.get("canonical_road_sampling_acceptable"))
    ]
    if len(invalid) != 79:
        raise RuntimeError(f"Expected 79 recovery countries from the frozen audit, found {len(invalid)}.")
    candidate_map, evidence_map = collect_pbf_evidence()
    started_at_utc = timestamp_utc()
    started = time.monotonic()
    task_id = f"simpoint_road_recovery_inventory_{started_at_utc.replace(':', '-')}"
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at_utc=started_at_utc,
            started=started,
            total=len(invalid),
            processed=0,
            ready=0,
            missing=0,
            status="running",
            last_id="",
        ),
    )
    outputs: List[Dict[str, object]] = []
    for index, row in enumerate(invalid, start=1):
        region = row["region_group"].strip()
        iso3 = row["country_code"].strip().upper()
        key = (region, iso3)
        candidates = set(candidate_map.get(key, set()))
        selected = choose_candidate(key, candidates)
        pbf_path = REPO_ROOT / selected if selected else Path()
        actual_size = pbf_path.stat().st_size if selected and pbf_path.is_file() else 0
        expected_size = SPECIAL_EXPECTED_SIZE_BYTES.get(key)
        verification_ok, verification_qa, verification_status = (
            special_verification_status(key, pbf_path, actual_size)
            if selected
            else (False, SPECIAL_VERIFICATION_QA.get(key, ""), "pbf_missing")
        )
        exists = bool(
            selected
            and pbf_path.is_file()
            and actual_size > 64 * 1024
            and (expected_size is None or actual_size == expected_size)
            and verification_ok
        )
        evidence = set(evidence_map.get(key, set()))
        if key in SPECIAL_PBF_PATHS:
            evidence.add("explicit_recovery_mapping")
        outputs.append(
            {
                "recovery_key": f"{region}__{iso3}",
                "region_group": region,
                "country_code": iso3,
                "simpoints_csv": row["simpoints_csv"],
                "simpoints_qa_json": row["qa_json"],
                "current_point_rows": row["point_rows"],
                "current_sampling_classification": row["sampling_classification"],
                "recovery_pbf_path": selected,
                "recovery_pbf_exists": exists,
                "recovery_pbf_size_bytes": actual_size,
                "pbf_verification_qa_json": verification_qa,
                "pbf_verification_status": verification_status,
                "mapping_evidence_files": " | ".join(sorted(evidence)),
                "mapping_candidate_paths": " | ".join(sorted(candidates)),
                "recovery_status": (
                    "ready_local_pbf"
                    if exists
                    else "incomplete_local_pbf"
                    if actual_size
                    else "missing_local_pbf"
                ),
                "notes": (
                    "Existing polygon/bbox origins must be backed up before road resampling."
                    if exists
                    else "PBF remote/local SHA-256 verification is missing or stale."
                    if actual_size and expected_size and actual_size == expected_size
                    and not verification_ok
                    else f"Local transfer is incomplete: {actual_size}/{expected_size} bytes."
                    if actual_size and expected_size
                    else "Road PBF must be recovered before this country can be regenerated."
                ),
            }
        )
        if index % 20 == 0 or index == len(invalid):
            write_csv(args.output_csv, FIELDS, outputs)
            ready = sum(row["recovery_status"] == "ready_local_pbf" for row in outputs)
            atomic_write_json(
                args.progress_json,
                progress_payload(
                    args=args,
                    task_id=task_id,
                    started_at_utc=started_at_utc,
                    started=started,
                    total=len(invalid),
                    processed=index,
                    ready=ready,
                    missing=index - ready,
                    status="running",
                    last_id=str(outputs[-1]["recovery_key"]),
                ),
            )
    ready = sum(row["recovery_status"] == "ready_local_pbf" for row in outputs)
    missing_rows = [row for row in outputs if row["recovery_status"] != "ready_local_pbf"]
    qa = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "simpoint_road_recovery_inventory",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "ALL",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(args.sampling_audit)],
        "output_files": [repo_rel(args.output_csv)],
        "input_row_count": len(invalid),
        "output_row_count": len(outputs),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(missing_rows),
        "error_count": 0,
        "ready_local_pbf_country_count": ready,
        "missing_local_pbf_country_count": len(missing_rows),
        "missing_local_pbf_countries": [
            str(row["recovery_key"]) for row in missing_rows
        ],
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "The inventory is exact-scope: only countries rejected by the frozen sampling-method audit enter.",
            "A missing local PBF is a recovery prerequisite, not permission to retain polygon origins.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            task_id=task_id,
            started_at_utc=started_at_utc,
            started=started,
            total=len(outputs),
            processed=len(outputs),
            ready=ready,
            missing=len(missing_rows),
            status="completed",
            last_id=str(outputs[-1]["recovery_key"]),
        ),
    )
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
