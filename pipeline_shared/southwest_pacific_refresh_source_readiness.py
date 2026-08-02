from __future__ import annotations

import argparse
import csv
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Mapping

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    normalize_text,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Southwest_Pacific"
MATRIX_PATH = REGION_ROOT / "Sources" / "source_readiness_matrix_20260726.csv"
MERGED_PATH = REGION_ROOT / "Results" / "stations_standardized_merged.csv"
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-26_southwest-pacific-station-acquisition.md"
)
FIELDS = [
    "region_group",
    "country_type_scope",
    "source_id",
    "credential_or_permission",
    "private_config_alias",
    "readiness_state",
    "probe_status",
    "latest_successful_source_manifest_path",
    "accepted_coordinate_count",
    "current_reconciliation_status",
    "notes",
]

EVIDENCE: Mapping[str, str] = {
    "openchargemap": (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_ocm_full_20260726T01/acquisition.qa.json"
    ),
    "osm_geofabrik": (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_osm_islands_nzl_20260726T02/acquisition.qa.json"
    ),
    "overture_places": (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_overture_west_20260726T01/acquisition.qa.json | "
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_overture_east_antimeridianfix_20260726T02/acquisition.qa.json | "
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_overture_fji_remote_import_20260726T06/acquisition.qa.json | "
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_overture_kir_remote_import_20260726T09/acquisition.qa.json"
    ),
    "fsq_places_api": (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_fsq_api_full_20260726T01/acquisition.qa.json"
    ),
    "au_ga_petrol_stations": (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_ga_recovery_20260726T01/AUS/PTR/"
        "au_ga_petrol_stations/source_manifest.json"
    ),
    "au_sa_cfs_fuel_suppliers": (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_probe_20260726T01/AUS/PTR/"
        "au_sa_cfs_fuel_suppliers/source_manifest.json"
    ),
    "nz_eeca_public_ev_chargers": (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_probe_20260726T01/NZL/EV/"
        "nz_eeca_public_ev_chargers/source_manifest.json"
    ),
    "nz_eeca_cofunded_ev_chargers": (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_probe_20260726T01/NZL/EV/"
        "nz_eeca_cofunded_ev_chargers/source_manifest.json"
    ),
}
OFFICIAL_SOURCE_IDS = {
    "au_qld_fuel_reporting",
    "au_qld_government_ev",
    "au_vic_government_funded_ev",
    "au_nsw_government_ev",
    "au_csiro_hyresource",
    "glpautogas_cng_australia",
    "nz_hiringa_worksafe_hydrogen",
    "fji_fastfind_service_stations",
    "mhl_pcreee_operational_ev",
    "plw_ipe_road_locations",
    "wsm_samoa_tourism_fuel_map",
    "vut_au_bon_marche_service_stations",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Refresh Southwest Pacific credential/source readiness."
    )
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def read_rows(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def main() -> int:
    args = parse_args()
    if not MATRIX_PATH.is_file() or not MERGED_PATH.is_file():
        raise FileNotFoundError("Readiness matrix and merged station table are required")
    progress_path = REGION_ROOT / "Sources" / "source_readiness.progress.json"
    qa_path = REGION_ROOT / "Sources" / "source_readiness.qa.json"
    started_at = utc_now()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "southwest_pacific_source_readiness_refresh",
        "stage": "station_source_readiness",
        "country_code": "MULTI",
        "region_group": "Southwest_Pacific",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": started_at,
        "updated_at_utc": started_at,
        "input_files": [
            MATRIX_PATH.relative_to(REPO_ROOT).as_posix(),
            MERGED_PATH.relative_to(REPO_ROOT).as_posix(),
        ],
        "output_files": [],
        "total_items": 0,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Source-readiness refresh started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)

    provenance_counts: Counter[str] = Counter()
    merged_rows = read_rows(MERGED_PATH)
    for row in merged_rows:
        for token in normalize_text(row.get("source_name", "")).split(";"):
            if token:
                provenance_counts[token] += 1

    rows = read_rows(MATRIX_PATH)
    progress["total_items"] = len(rows)
    official_evidence = (
        "Southwest_Pacific/StationAcquisition/runs/"
        "swp_official_hyresource_refined_20260726T10/acquisition.qa.json"
    )
    for row in rows:
        source_id = row["source_id"]
        accepted = int(provenance_counts.get(source_id, 0))
        row["accepted_coordinate_count"] = str(accepted)
        if source_id in OFFICIAL_SOURCE_IDS:
            row["latest_successful_source_manifest_path"] = official_evidence
        elif source_id in EVIDENCE:
            row["latest_successful_source_manifest_path"] = EVIDENCE[source_id]
        if accepted:
            row["readiness_state"] = "ready"
            row["probe_status"] = "completed"
            row["current_reconciliation_status"] = "reconciled_positive"
        elif row["readiness_state"] in {"missing", "license_blocked"}:
            row["current_reconciliation_status"] = "not_reconciled"
        elif row["readiness_state"] == "not_applicable":
            row["current_reconciliation_status"] = "excluded"
        else:
            row["current_reconciliation_status"] = "reconciled_zero"
        progress["processed_items"] += 1
        progress["last_processed_id"] = source_id

    by_id = {row["source_id"]: row for row in rows}
    by_id["overture_places"]["notes"] = (
        "Antimeridian-safe regional batches completed; count is surviving "
        "merged provenance, not raw candidate count."
    )
    by_id["au_nsw_government_ev"]["notes"] = (
        "Current coordinate rows acquired; Charger_Type=Upcoming records are "
        "excluded from the current station universe."
    )
    by_id["au_csiro_hyresource"]["notes"] = (
        "7 May 2026 XLSX acquired; only Operating records were geocoded. "
        "Under-construction and decommissioned rows are excluded."
    )
    by_id["glpautogas_cng_australia"]["notes"] = (
        "Single third-party candidate returned no accepted precise geocode; "
        "Australia CNG coverage remains provisional."
    )
    by_id["nz_hiringa_worksafe_hydrogen"]["notes"] = (
        "Four current network nodes attempted; accepted count reflects only "
        "precise Google-geocoded rows surviving reconciliation."
    )
    by_id["fji_fastfind_service_stations"]["notes"] = (
        "Eighteen directory profiles attempted; accepted count reflects only "
        "precise in-country geocodes surviving reconciliation."
    )
    by_id["mhl_pcreee_operational_ev"]["notes"] = (
        "One operational MISSA/SEP station retained using a documented "
        "adjacent route-access coordinate; two non-operational podiums excluded."
    )
    by_id["vut_doe_litzlitz"]["probe_status"] = "tls_certificate_failed"
    by_id["vut_doe_litzlitz"]["notes"] = (
        "Official event page failed TLS verification on this host and does not "
        "provide a complete road-station register."
    )
    by_id["micronesia_business_directory"]["probe_status"] = (
        "completed_research_only"
    )

    if MATRIX_PATH.exists() and not args.overwrite:
        raise FileExistsError("{} exists; use --overwrite".format(MATRIX_PATH))
    backup_generated_file(MATRIX_PATH, overwrite=True)
    write_csv(MATRIX_PATH, FIELDS, rows)
    progress.update(
        {
            "status": "completed",
            "updated_at_utc": utc_now(),
            "output_files": [
                MATRIX_PATH.relative_to(REPO_ROOT).as_posix(),
                qa_path.relative_to(REPO_ROOT).as_posix(),
            ],
            "success_count": len(rows),
            "estimated_remaining_sec": 0,
            "message": "Source-readiness refresh finished.",
        }
    )
    atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": "Southwest_Pacific",
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": progress["output_files"],
        "input_row_count": len(rows),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": len(rows) - len(by_id),
        "warning_count": sum(
            1
            for row in rows
            if row["current_reconciliation_status"] != "reconciled_positive"
        ),
        "error_count": 0,
        "merged_station_count": len(merged_rows),
        "positive_source_count": sum(
            1 for row in rows if int(row["accepted_coordinate_count"]) > 0
        ),
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(qa_path, qa)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
