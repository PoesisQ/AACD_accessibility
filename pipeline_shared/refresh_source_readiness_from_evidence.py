"""Refresh a regional source-readiness matrix from current merged provenance.

Positive rows are derived only from the current post-dedup source-contribution
audit and provider map.  Older non-positive readiness rows are retained so
credential, access, and permission gaps do not disappear when a region is
reconciled.
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Set, Tuple

from pipeline_shared.geospatial_asset_utils import backup_generated_file


REPO_ROOT = Path(__file__).resolve().parents[1]
FIELDS = [
    "region_group",
    "source_id",
    "country_type_scope",
    "auth_mode",
    "readiness_state",
    "probe_or_run_status",
    "accepted_coordinate_scope",
    "latest_evidence_path",
    "current_reconciliation_status",
    "notes",
]
SOURCE_ALIASES = {
    "fsq_os_places": "fsq_os_iceberg",
    "foursquare_os_places": "fsq_os_iceberg",
}


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def read_csv(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_csv(path: Path, rows: Iterable[Mapping[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(path)


def write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    temp.replace(path)


def first_value(row: Mapping[str, str], *fields: str) -> str:
    for field in fields:
        value = str(row.get(field) or "").strip()
        if value:
            return value
    return ""


def normalized_source_id(value: str) -> str:
    source_id = value.strip()
    return SOURCE_ALIASES.get(source_id, source_id)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region-group", required=True)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started = time.monotonic()
    region_root = REPO_ROOT / args.region_group
    sources_root = region_root / "Sources"
    results_root = region_root / "Results"
    provider_map_path = sources_root / "source_inventory_provider_map.json"
    exceptions_path = sources_root / "source_readiness_exceptions.json"
    contribution_path = results_root / "station_source_contribution_counts.csv"
    output_path = (
        REPO_ROOT / args.output
        if args.output
        else sources_root / "source_readiness_matrix_20260729.csv"
    )
    progress_path = results_root / "source_readiness_refresh.progress.json"
    qa_path = results_root / "source_readiness_refresh.qa.json"
    prior_paths = sorted(
        path
        for path in sources_root.glob("source_readiness_matrix*.csv")
        if path.resolve() != output_path.resolve() and ".backup_" not in path.name
    )
    base: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "{}_source_readiness_refresh".format(
            args.region_group.lower()
        ),
        "stage": "source_readiness_refresh",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            repo_rel(provider_map_path),
            repo_rel(contribution_path),
        ]
        + ([repo_rel(exceptions_path)] if exceptions_path.exists() else [])
        + [repo_rel(path) for path in prior_paths],
        "output_files": [repo_rel(output_path), repo_rel(qa_path)],
        "total_items": 0,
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
        "message": "Refreshing current source-readiness evidence.",
        "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
    }
    write_json(progress_path, {**base, "status": "running"})

    errors: List[str] = []
    try:
        providers = json.loads(
            provider_map_path.read_text(encoding="utf-8")
        ).get("station_source_mappings") or {}
        token_labels: Dict[str, str] = {}
        for label, config in providers.items():
            for token in config.get("source_name_tokens") or []:
                if token in token_labels:
                    errors.append("Duplicate provider token: {}".format(token))
                token_labels[str(token)] = str(label)

        contributions = read_csv(contribution_path)
        by_token: Dict[str, Dict[str, Any]] = defaultdict(
            lambda: {"inclusive": 0, "tasks": set()}
        )
        for row in contributions:
            token = normalized_source_id(
                first_value(row, "source_name", "source_id")
            )
            if not token:
                continue
            by_token[token]["inclusive"] += int(
                first_value(row, "inclusive_station_count") or "0"
            )
            by_token[token]["tasks"].add(
                "{}/{}".format(
                    first_value(row, "country_code", "country_iso3"),
                    first_value(row, "station_type", "facility_type"),
                )
            )

        missing_positive = sorted(set(by_token) - set(token_labels))
        if missing_positive:
            errors.append(
                "Current positive provenance lacks provider mappings: {}".format(
                    missing_positive
                )
            )
        provider_only_tokens = sorted(set(token_labels) - set(by_token))
        if errors:
            raise ValueError("; ".join(errors))

        rows: List[Dict[str, str]] = []
        positive_tokens: Set[str] = set(by_token)
        for token in sorted(positive_tokens):
            info = by_token[token]
            tasks = sorted(info["tasks"])
            rows.append(
                {
                    "region_group": args.region_group,
                    "source_id": token,
                    "country_type_scope": ";".join(tasks),
                    "auth_mode": "see_private_config_or_public_source",
                    "readiness_state": "ready",
                    "probe_or_run_status": "completed_positive",
                    "accepted_coordinate_scope": (
                        "{} inclusive provenance rows across {} country/type tasks"
                    ).format(info["inclusive"], len(tasks)),
                    "latest_evidence_path": repo_rel(contribution_path),
                    "current_reconciliation_status": "survived_current_merge",
                    "notes": (
                        "{}; positive only because at least one accepted row "
                        "survives the current merged station table"
                    ).format(token_labels[token]),
                }
            )

        for token in provider_only_tokens:
            rows.append(
                {
                    "region_group": args.region_group,
                    "source_id": token,
                    "country_type_scope": "",
                    "auth_mode": "see_private_config_or_public_source",
                    "readiness_state": "unresolved",
                    "probe_or_run_status": "completed_zero_or_not_accepted",
                    "accepted_coordinate_scope": "0 current positive provenance rows",
                    "latest_evidence_path": repo_rel(contribution_path),
                    "current_reconciliation_status": "not_positive_in_current_merge",
                    "notes": (
                        "{} is mapped for traceability but contributes no "
                        "accepted row to the current merged station table"
                    ).format(token_labels[token]),
                }
            )

        preserved: Dict[str, Dict[str, str]] = {}
        for path in prior_paths:
            for prior in read_csv(path):
                source_id = normalized_source_id(
                    first_value(prior, "source_id", "source_name")
                )
                if not source_id or source_id in positive_tokens:
                    continue
                preserved[source_id] = {
                    "region_group": args.region_group,
                    "source_id": source_id,
                    "country_type_scope": first_value(
                        prior, "country_type_scope", "country_scope"
                    ),
                    "auth_mode": first_value(
                        prior,
                        "auth_mode",
                        "credential_or_permission",
                        "credential_requirement",
                    ),
                    "readiness_state": first_value(
                        prior, "readiness_state", "state"
                    )
                    or "unresolved",
                    "probe_or_run_status": first_value(
                        prior,
                        "probe_or_run_status",
                        "probe_status",
                        "attempt_state",
                    )
                    or "not_currently_positive",
                    "accepted_coordinate_scope": "0 current positive provenance rows",
                    "latest_evidence_path": first_value(
                        prior,
                        "latest_evidence_path",
                        "latest_successful_source_manifest_path",
                        "latest_evidence",
                    ),
                    "current_reconciliation_status": "not_positive_in_current_merge",
                    "notes": first_value(prior, "notes"),
                }
        rows.extend(preserved[token] for token in sorted(preserved))
        exception_count = 0
        if exceptions_path.exists():
            exception_rows = json.loads(
                exceptions_path.read_text(encoding="utf-8")
            ).get("rows") or []
            for exception in exception_rows:
                source_id = normalized_source_id(
                    str(exception.get("source_id") or "")
                )
                if not source_id:
                    raise ValueError(
                        "Readiness exception row is missing source_id"
                    )
                if source_id in positive_tokens:
                    raise ValueError(
                        "Positive source cannot also be a readiness exception: "
                        + source_id
                    )
                rows = [
                    row for row in rows if row["source_id"] != source_id
                ]
                rows.append(
                    {
                        field: str(exception.get(field) or "")
                        for field in FIELDS
                    }
                )
                rows[-1]["region_group"] = args.region_group
                rows[-1]["source_id"] = source_id
                exception_count += 1
        rows.sort(key=lambda row: row["source_id"])

        backup = backup_generated_file(output_path, args.overwrite)
        write_csv(output_path, rows)
        qa: Dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": base["task_id"],
            "stage": base["stage"],
            "country_code": "MULTI",
            "region_group": args.region_group,
            "station_type": "MULTI",
            "status": "completed",
            "created_at_utc": utc_now(),
            "input_files": base["input_files"],
            "output_files": [repo_rel(output_path)],
            "input_row_count": len(contributions),
            "output_row_count": len(rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": len(preserved) + len(provider_only_tokens),
            "error_count": 0,
            "positive_source_count": len(positive_tokens),
            "mapped_non_positive_source_count": len(provider_only_tokens),
            "preserved_non_positive_source_count": len(preserved),
            "explicit_exception_count": exception_count,
            "backup_path": repo_rel(backup) if backup else "",
            "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
        }
        write_json(qa_path, qa)
        elapsed = round(time.monotonic() - started, 3)
        write_json(
            progress_path,
            {
                **base,
                "status": "completed",
                "updated_at_utc": utc_now(),
                "total_items": len(rows),
                "processed_items": len(rows),
                "success_count": len(positive_tokens),
                "skipped_count": len(preserved),
                "last_processed_id": rows[-1]["source_id"] if rows else "",
                "elapsed_sec": elapsed,
                "message": "Current source-readiness evidence refreshed.",
            },
        )
        print(
            "{}: {} positive sources, {} preserved non-positive sources".format(
                args.region_group, len(positive_tokens), len(preserved)
            )
        )
        return 0
    except Exception as exc:
        errors.append(str(exc))
        elapsed = round(time.monotonic() - started, 3)
        write_json(
            progress_path,
            {
                **base,
                "status": "failed",
                "updated_at_utc": utc_now(),
                "failure_count": 1,
                "elapsed_sec": elapsed,
                "errors_tail": errors[-5:],
                "message": "Source-readiness refresh failed.",
            },
        )
        write_json(
            qa_path,
            {
                "schema_version": "1.0",
                "task_id": base["task_id"],
                "stage": base["stage"],
                "country_code": "MULTI",
                "region_group": args.region_group,
                "station_type": "MULTI",
                "status": "failed",
                "created_at_utc": utc_now(),
                "input_files": base["input_files"],
                "output_files": [],
                "input_row_count": 0,
                "output_row_count": 0,
                "required_columns_present": False,
                "missing_required_columns": [],
                "invalid_coordinate_count": 0,
                "duplicate_count": 0,
                "warning_count": 0,
                "error_count": len(errors),
                "errors": errors,
                "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
            },
        )
        print("ERROR: {}".format(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
