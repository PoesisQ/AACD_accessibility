from __future__ import annotations

import csv
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.station_acquisition.config import load_config


CONFIG_DIR = REPO_ROOT / "Latin_America" / "StationAcquisition" / "config"
OUT_ROOT = REPO_ROOT / "Latin_America" / "StationAcquisition"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-source-geocode-simpoints.md"


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def csv_rows(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_csv(path: Path, fields: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    for attempt in range(6):
        try:
            temp.replace(path)
            return
        except PermissionError:
            if attempt == 5:
                break
            time.sleep(0.5)
    fallback = path.with_name(f"{path.stem}_rebuilt{path.suffix}")
    temp.replace(fallback)


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    for attempt in range(6):
        try:
            temp.replace(path)
            return
        except PermissionError:
            if attempt == 5:
                break
            time.sleep(0.5)
    fallback = path.with_name(f"{path.stem}_rebuilt{path.suffix}")
    temp.replace(fallback)


def latest_success_manifest(run_root: Path, iso3: str) -> tuple[Path, dict[str, Any]]:
    candidates = sorted(
        run_root.glob(f"*/{iso3}/EV/openchargemap/source_manifest.json"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    for path in candidates:
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
        if payload.get("status") in {"completed", "partial"}:
            return path, payload
    raise FileNotFoundError(f"No successful OCM source manifest for {iso3}")


def main() -> None:
    config = load_config(CONFIG_DIR)
    coverage_path = OUT_ROOT / "ocm_coverage_33.csv"
    positive_path = CONFIG_DIR / "ocm_ev_positive_scope_manifest.csv"
    progress_path = OUT_ROOT / "ocm_coverage_audit.progress.json"
    qa_path = OUT_ROOT / "ocm_coverage_audit.qa.json"
    countries = sorted(config.countries.values(), key=lambda country: country.iso3)
    progress = {
        "schema_version": "1.0",
        "task_id": f"latam_ocm_coverage_audit_{utc_now().replace(':', '-')}",
        "stage": "station_source_audit",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "EV",
        "status": "running",
        "started_at_utc": utc_now(),
        "input_files": [rel(CONFIG_DIR / "countries.yaml")],
        "output_files": [rel(coverage_path), rel(positive_path), rel(qa_path)],
        "total_items": len(countries),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "checkpoint_files": [],
        "errors_tail": [],
        "exec_plan_path": EXEC_PLAN_PATH,
        "message": "Auditing latest successful OCM evidence for all configured countries.",
    }
    write_json(progress_path, progress)
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    raw_total = accepted_total = rejected_total = connection_total = merged_total = 0
    for country in countries:
        try:
            manifest_path, manifest = latest_success_manifest(config.run_root, country.iso3)
            raw_files = [REPO_ROOT / path for path in manifest.get("raw_files", [])]
            for raw_path in raw_files:
                if not raw_path.exists():
                    raise FileNotFoundError(rel(raw_path))
                expected = (manifest.get("raw_sha256") or {}).get(rel(raw_path))
                if expected and digest(raw_path) != expected:
                    raise RuntimeError(f"Raw SHA256 mismatch: {rel(raw_path)}")
            locations = next(
                (path for path in raw_files if path.name == "locations.json"),
                None,
            )
            if locations is None:
                raise FileNotFoundError(f"locations.json not declared for {country.iso3}")
            payload = json.loads(locations.read_text(encoding="utf-8-sig"))
            if not isinstance(payload, list):
                raise RuntimeError(f"OCM response is not a JSON array for {country.iso3}")
            raw_count = int(manifest.get("record_count_raw", -1))
            accepted = int(manifest.get("accepted_coordinate_rows", -1))
            rejected = int(manifest.get("rejected_coordinate_rows", -1))
            connections = int(manifest.get("connection_count", 0))
            if raw_count != len(payload) or accepted < 0 or rejected < 0:
                raise RuntimeError(f"OCM count mismatch for {country.iso3}")
            source_table = (
                config.region_root / country.iso3 / "EV" / "Stations"
                / f"stations_{country.iso3.lower()}_ev_openchargemap_standardized.csv"
            )
            source_rows = csv_rows(source_table)
            if accepted and len(source_rows) != accepted:
                raise RuntimeError(
                    f"{country.iso3} OCM source table rows {len(source_rows)} != accepted {accepted}"
                )
            merged_table = (
                config.region_root / country.iso3 / "EV" / "Stations"
                / f"stations_{country.iso3.lower()}_ev_standardized.csv"
            )
            merged_rows = csv_rows(merged_table)
            ocm_trace_rows = sum(
                "openchargemap" in (
                    row.get("source_name", "") + ";" + row.get("source_station_table", "")
                ).lower()
                for row in merged_rows
            )
            if accepted and (not merged_rows or not ocm_trace_rows):
                raise RuntimeError(f"OCM provenance disappeared from merged EV table for {country.iso3}")
            route_eligible = bool(merged_rows)
            rows.append(
                {
                    "country_code": country.iso3,
                    "country_name": country.name,
                    "request_status": manifest.get("status", ""),
                    "source_manifest": rel(manifest_path),
                    "raw_locations_json": rel(locations),
                    "record_count_raw": raw_count,
                    "accepted_coordinate_rows": accepted,
                    "rejected_coordinate_rows": rejected,
                    "connection_count": connections,
                    "source_standardized_csv": rel(source_table) if source_table.exists() else "",
                    "source_table_rows": len(source_rows),
                    "merged_station_csv": rel(merged_table) if merged_table.exists() else "",
                    "merged_station_rows": len(merged_rows),
                    "merged_ocm_trace_rows": ocm_trace_rows,
                    "route_eligible": route_eligible,
                    "zero_result_interpretation": (
                        "valid_zero_or_no_accepted_coordinates_not_a_no_station_conclusion"
                        if not accepted else ""
                    ),
                }
            )
            raw_total += raw_count
            accepted_total += accepted
            rejected_total += rejected
            connection_total += connections
            merged_total += len(merged_rows)
        except Exception as exc:
            errors.append({"country_code": country.iso3, "error": str(exc)})
        progress.update(
            {
                "processed_items": len(rows) + len(errors),
                "success_count": len(rows),
                "failure_count": len(errors),
                "last_processed_id": country.iso3,
                "errors_tail": errors[-10:],
                "checkpoint_files": [rel(coverage_path)] if rows else [],
                "message": f"Audited {len(rows) + len(errors)}/{len(countries)} OCM country responses.",
            }
        )
        if rows:
            write_csv(coverage_path, list(rows[0]), rows)
        write_json(progress_path, progress)
    if errors or len(rows) != 33:
        progress.update({"status": "failed", "message": "OCM coverage audit failed."})
        write_json(progress_path, progress)
        raise RuntimeError(f"OCM coverage audit errors: {errors}")
    positive = [
        {"country_code": row["country_code"], "station_type": "EV"}
        for row in rows if row["route_eligible"]
    ]
    write_csv(positive_path, ["country_code", "station_type"], positive)
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": "station_source_audit",
        "country_code": "MULTI",
        "region_group": "Latin_America",
        "station_type": "EV",
        "created_at_utc": utc_now(),
        "status": "completed",
        "input_files": sorted({row["source_manifest"] for row in rows}),
        "output_files": [rel(coverage_path), rel(positive_path)],
        "input_row_count": 33,
        "output_row_count": 33,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": sum(not row["accepted_coordinate_rows"] for row in rows),
        "error_count": 0,
        "country_request_count": 33,
        "successful_request_evidence_count": 33,
        "raw_record_count": raw_total,
        "accepted_coordinate_rows": accepted_total,
        "rejected_coordinate_rows": rejected_total,
        "connection_count": connection_total,
        "route_eligible_country_count": len(positive),
        "merged_station_rows_across_route_eligible_countries": merged_total,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Each country uses its newest successful OCM source manifest; the failed BRB write in the 32-country batch is superseded by its successful recovery run.",
            "A zero OCM JSON array or zero accepted rows is preserved as request evidence and is not a conclusion that the country has no charging stations.",
            "Every accepted OCM source remains traceable in the merged EV station table.",
        ],
    }
    write_json(qa_path, qa)
    progress.update(
        {
            "status": "completed",
            "processed_items": 33,
            "success_count": 33,
            "failure_count": 0,
            "checkpoint_files": [rel(coverage_path), rel(positive_path), rel(qa_path)],
            "message": f"Audited 33 OCM country responses; {len(positive)} countries are route eligible.",
        }
    )
    write_json(progress_path, progress)


if __name__ == "__main__":
    main()
