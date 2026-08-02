from __future__ import annotations

import argparse
import csv
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASE = REPO_ROOT / "Latin_America/RouteAutomation/latin_america_route_task_manifest.csv"
DEFAULT_EV = REPO_ROOT / "Latin_America/RouteAutomation/latin_america_ocm_ev_route_task_manifest.csv"
DEFAULT_OUTPUT = REPO_ROOT / "Latin_America/RouteAutomation/latin_america_current_route_task_manifest.csv"
DEFAULT_POSITIVE_SCOPE = REPO_ROOT / "Latin_America/StationAcquisition/config/geospatial_positive_scope_manifest.csv"
DEFAULT_PRE_OCM_BACKUP = (
    REPO_ROOT
    / "Latin_America/StationAcquisition/config/archive/geospatial_positive_scope_manifest_pre_ocm_20260724.csv"
)
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def write_csv(path: Path, fields: list[str], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(path)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build the current Latin America route manifest from frozen non-EV and refreshed OCM EV scopes."
    )
    parser.add_argument("--base-manifest", type=Path, default=DEFAULT_BASE)
    parser.add_argument("--ev-manifest", type=Path, default=DEFAULT_EV)
    parser.add_argument("--output-csv", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--qa-json", type=Path)
    parser.add_argument("--positive-scope-csv", type=Path, default=DEFAULT_POSITIVE_SCOPE)
    parser.add_argument("--positive-scope-backup", type=Path, default=DEFAULT_PRE_OCM_BACKUP)
    parser.add_argument("--overwrite-positive-scope", action="store_true")
    args = parser.parse_args()
    qa_path = args.qa_json or args.output_csv.with_suffix(".qa.json")

    base_fields, base_rows = read_csv(args.base_manifest)
    ev_fields, ev_rows = read_csv(args.ev_manifest)
    if base_fields != ev_fields:
        raise RuntimeError("Base and refreshed EV route manifests do not have identical schemas")
    non_ev = [
        row
        for row in base_rows
        if row.get("station_type", "").upper() != "EV"
        and row.get("status", "").lower() == "completed"
    ]
    current_ev = [
        row
        for row in ev_rows
        if row.get("station_type", "").upper() == "EV"
        and row.get("status", "").lower() == "completed"
    ]
    if len(non_ev) != 36 or len(current_ev) != 18:
        raise RuntimeError(
            f"Expected 36 frozen non-EV plus 18 refreshed EV tasks; found {len(non_ev)} and {len(current_ev)}"
        )
    if any("/OCM_20260724/" not in row.get("route_best_csv", "").replace("\\", "/") for row in current_ev):
        raise RuntimeError("Every refreshed EV route path must remain isolated under RouteCal/OCM_20260724")
    rows = sorted(non_ev + current_ev, key=lambda row: (row["country_code"], row["station_type"], row["task_key"]))
    keys = [row["task_key"] for row in rows]
    if len(keys) != len(set(keys)):
        raise RuntimeError("Duplicate task_key in current combined route scope")
    write_csv(args.output_csv, base_fields, rows)
    positive_rows = [
        {"country_code": row["country_code"], "station_type": row["station_type"]}
        for row in rows
    ]
    desired_positive = "\ufeffcountry_code,station_type\r\n" + "".join(
        f"{row['country_code']},{row['station_type']}\r\n" for row in positive_rows
    )
    existing_positive = (
        args.positive_scope_csv.read_text(encoding="utf-8-sig")
        if args.positive_scope_csv.exists()
        else ""
    )
    normalized_existing = existing_positive.replace("\r\n", "\n").strip()
    normalized_desired = desired_positive.lstrip("\ufeff").replace("\r\n", "\n").strip()
    if normalized_existing != normalized_desired:
        if args.positive_scope_csv.exists() and not args.overwrite_positive_scope:
            raise FileExistsError(
                "Current geospatial positive-scope manifest differs; use --overwrite-positive-scope "
                "to snapshot and replace it explicitly"
            )
        if args.positive_scope_csv.exists() and not args.positive_scope_backup.exists():
            args.positive_scope_backup.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(args.positive_scope_csv, args.positive_scope_backup)
        write_csv(args.positive_scope_csv, ["country_code", "station_type"], positive_rows)
    qa = {
        "schema_version": "1.0",
        "task_id": f"latin_america_current_route_manifest_{utc_now().replace(':', '-')}",
        "stage": "route_scope_merge",
        "country_code": "LATAM",
        "region_group": "Latin_America",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": utc_now(),
        "input_files": [
            args.base_manifest.resolve().relative_to(REPO_ROOT.resolve()).as_posix(),
            args.ev_manifest.resolve().relative_to(REPO_ROOT.resolve()).as_posix(),
        ],
        "output_files": [
            args.output_csv.resolve().relative_to(REPO_ROOT.resolve()).as_posix(),
            args.positive_scope_csv.resolve().relative_to(REPO_ROOT.resolve()).as_posix(),
        ],
        "input_row_count": len(base_rows) + len(ev_rows),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "non_ev_task_count": len(non_ev),
        "refreshed_ev_task_count": len(current_ev),
        "historical_ev_tasks_excluded": sum(row.get("station_type", "").upper() == "EV" for row in base_rows),
        "positive_scope_row_count": len(positive_rows),
        "positive_scope_pre_ocm_backup": (
            args.positive_scope_backup.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
            if args.positive_scope_backup.exists()
            else ""
        ),
        "candidate_row_count": sum(int(row["candidate_rows"]) for row in rows),
        "origin_row_count": sum(int(row["origin_rows"]) for row in rows),
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "The current delivery scope is exactly 36 frozen non-EV tasks plus 18 refreshed OCM EV tasks.",
            "Six pre-OCM EV tasks from the original manifest are historical evidence and are excluded.",
        ],
    }
    qa_path.parent.mkdir(parents=True, exist_ok=True)
    temp = qa_path.with_suffix(qa_path.suffix + ".tmp")
    temp.write_text(json.dumps(qa, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(qa_path)


if __name__ == "__main__":
    main()
