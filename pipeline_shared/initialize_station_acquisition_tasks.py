from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping

import yaml

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.adapters import FSQOpenSourceAdapter
from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.credentials import credential_inventory
from pipeline_shared.station_acquisition.io_utils import atomic_write_json


REPO_ROOT = Path(__file__).resolve().parents[1]
TYPES = ("PTR", "EV", "CNG", "HYD")


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def write_csv(
    path: Path,
    fields: Iterable[str],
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


def initialize(config_dir: Path, *, overwrite: bool) -> Dict[str, Any]:
    config_dir = (REPO_ROOT / config_dir).resolve()
    countries_payload = yaml.safe_load(
        (config_dir / "countries.yaml").read_text(encoding="utf-8")
    )
    sources_payload = yaml.safe_load(
        (config_dir / "sources.yaml").read_text(encoding="utf-8")
    )
    region = str(countries_payload["region_group"])
    country_rows = list(countries_payload["countries"])
    task_path = config_dir / "task_manifest.csv"
    readiness_path = (
        REPO_ROOT
        / region
        / "Sources"
        / "source_readiness_matrix_20260728.csv"
    )
    progress_path = (
        REPO_ROOT / region / "StationAcquisition" / "initialization.progress.json"
    )
    qa_path = REPO_ROOT / region / "StationAcquisition" / "initialization.qa.json"
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "{}_station_acquisition_initialization".format(region.lower()),
        "stage": "station_acquisition_initialization",
        "country_code": "MULTI",
        "region_group": region,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            (config_dir / "countries.yaml").relative_to(REPO_ROOT).as_posix(),
            (config_dir / "sources.yaml").relative_to(REPO_ROOT).as_posix(),
        ],
        "output_files": [],
        "total_items": len(country_rows) * len(TYPES),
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
        "message": "Materializing explicit country/type and readiness manifests.",
        "exec_plan_path": str(countries_payload["exec_plan_path"]),
    }
    atomic_write_json(progress_path, progress)
    tasks = [
        {"country_iso3": country["iso3"], "facility_type": facility}
        for country in country_rows
        for facility in TYPES
    ]
    write_csv(
        task_path,
        ["country_iso3", "facility_type"],
        tasks,
        overwrite=overwrite,
    )
    private = credential_inventory(REPO_ROOT)
    readiness: List[Dict[str, Any]] = []
    for source in sources_payload["sources"]:
        source_id = str(source["source_id"])
        enabled = bool(source.get("enabled", True))
        auth = str(source.get("auth_mode", "none"))
        if source_id == "openchargemap":
            state = "ready" if private["ocm_api_key_count"] else "missing"
        elif source_id == "fsq_places_api":
            state = "ready" if private["fsq_places_api_key_count"] else "missing"
        elif source_id == "fsq_os_places":
            if FSQOpenSourceAdapter.credential_configured():
                state = "ready"
            elif private["fsq_os_iceberg_token_count"]:
                state = "denied"
            else:
                state = "missing"
        elif not enabled:
            state = "endpoint_blocked" if source_id == "overture_places" else "missing"
        else:
            state = "ready"
        readiness.append(
            {
                "region_group": region,
                "source_id": source_id,
                "country_type_scope": "{} x {}".format(
                    ",".join(source.get("countries") or []),
                    ",".join(source.get("facility_types") or []),
                ),
                "auth_mode": auth,
                "readiness_state": state,
                "probe_or_run_status": "not_started",
                "accepted_coordinate_scope": "",
                "latest_evidence_path": "",
                "notes": (
                    "Iceberg token is present, but no usable portal connection "
                    "snippet/table entitlement is configured."
                    if source_id == "fsq_os_places" and state == "denied"
                    else (
                        "Configured but disabled pending a bounded regional strategy."
                        if not enabled
                        else ""
                    )
                ),
            }
        )
    write_csv(
        readiness_path,
        [
            "region_group",
            "source_id",
            "country_type_scope",
            "auth_mode",
            "readiness_state",
            "probe_or_run_status",
            "accepted_coordinate_scope",
            "latest_evidence_path",
            "notes",
        ],
        readiness,
        overwrite=overwrite,
    )
    config = load_config(config_dir)
    if len(config.tasks) != len(country_rows) * len(TYPES):
        raise ValueError("Task manifest count does not match country/type cross product")
    missing_boundaries = [
        country.iso3
        for country in config.countries.values()
        if not country.boundary_path.is_file()
    ]
    progress.update(
        {
            "status": "completed",
            "updated_at_utc": utc_now(),
            "processed_items": len(tasks),
            "success_count": len(tasks),
            "last_processed_id": tasks[-1]["country_iso3"] + "_" + tasks[-1]["facility_type"],
            "output_files": [
                task_path.relative_to(REPO_ROOT).as_posix(),
                readiness_path.relative_to(REPO_ROOT).as_posix(),
            ],
            "message": "Explicit task and readiness manifests completed.",
        }
    )
    atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": region,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": progress["output_files"],
        "input_row_count": len(country_rows),
        "output_row_count": len(tasks),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": sum(1 for row in readiness if row["readiness_state"] != "ready"),
        "error_count": len(missing_boundaries),
        "country_count": len(country_rows),
        "task_count": len(tasks),
        "source_count": len(readiness),
        "missing_boundary_countries": missing_boundaries,
        "credential_inventory_counts": private,
        "readiness_state_counts": {
            state: sum(1 for row in readiness if row["readiness_state"] == state)
            for state in sorted({row["readiness_state"] for row in readiness})
        },
        "exec_plan_path": str(countries_payload["exec_plan_path"]),
        "notes": [
            "Credential values are never written; only availability counts are recorded.",
            "FSQ Places service API and FSQ OS bulk readiness are separate.",
        ],
    }
    atomic_write_json(qa_path, qa)
    if missing_boundaries:
        raise ValueError("Missing ADM0 boundaries: {}".format(missing_boundaries))
    return qa


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config-dir", type=Path, required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    initialize(args.config_dir, overwrite=args.overwrite)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
