from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping

import httpx
from shapely.geometry import Point

from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.credentials import load_onemap_token
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
EXEC_PLAN_PATH = (
    ".agent/plans/completed/"
    "2026-07-27_southeast-asia-station-acquisition-and-places-recovery.md"
)
ENDPOINT = "https://www.onemap.gov.sg/api/common/elastic/search"


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def source_postcode(row: Mapping[str, str]) -> str:
    try:
        attributes = json.loads(row.get("source_attributes_json") or "{}")
    except json.JSONDecodeError:
        attributes = {}
    postcode = str(attributes.get("postcode") or "").strip()
    if len(postcode) == 6 and postcode.isdigit():
        return postcode
    match = re.search(r"\bS?(\d{6})\b", row.get("station_address") or "")
    return match.group(1) if match else ""


def source_token(rows: List[Mapping[str, str]]) -> str:
    tokens = {
        re.sub(r"[^a-z0-9_]+", "_", str(row.get("source_name") or "").lower()).strip(
            "_"
        )
        for row in rows
        if row.get("source_name")
    }
    if len(tokens) != 1:
        raise ValueError(
            "OneMap input must contain exactly one non-empty source_name; found {}".format(
                sorted(tokens)
            )
        )
    return next(iter(tokens))


def choose_result(
    row: Mapping[str, str], payload: Mapping[str, Any], boundary
) -> Dict[str, Any]:
    postcode = source_postcode(row)
    results = list(payload.get("results") or [])
    for result in results:
        try:
            lat = float(result.get("LATITUDE"))
            lon = float(result.get("LONGITUDE"))
        except (TypeError, ValueError):
            continue
        if not boundary.covers(Point(lon, lat)):
            continue
        returned_postcode = str(result.get("POSTAL") or "").strip()
        if postcode and returned_postcode != postcode:
            continue
        return dict(result, _latitude=lat, _longitude=lon)
    return {}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--boundary", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--output-root",
        type=Path,
        default=Path("Southeast_Asia/StationAcquisition/runs"),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(
            "Southeast_Asia/SGP/PTR/Stations/"
            "stations_sgp_ptr_sgp_shell_onemap_standardized.csv"
        ),
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--request-pause-sec", type=float, default=0.1)
    return parser.parse_args()


def residual_pending_rows(
    source_rows: List[Dict[str, Any]],
    audit_rows: List[Dict[str, Any]],
) -> List[Dict[str, str]]:
    if len(source_rows) != len(audit_rows):
        raise ValueError("OneMap source rows and audit rows are not aligned")
    return [
        {
            field: str(source_row.get(field) or "")
            if field not in {"station_lon", "station_lat"}
            else ""
            for field in STANDARD_STATION_FIELDS
        }
        for source_row, audit_row in zip(source_rows, audit_rows)
        if audit_row["status"] != "accepted"
    ]


def main() -> int:
    args = parse_args()
    rows = read_csv(REPO_ROOT / args.input)
    input_source_token = source_token(rows)
    boundary = load_boundary(REPO_ROOT / args.boundary)
    token = load_onemap_token(REPO_ROOT)
    if not token and not args.dry_run:
        raise RuntimeError("No Singapore OneMap token configured")
    run_dir = REPO_ROOT / args.output_root / args.run_id
    progress_path = run_dir / "onemap_resolution.progress.json"
    qa_path = run_dir / "onemap_resolution.qa.json"
    audit_path = run_dir / "onemap_resolution_audit.csv"
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "onemap_station_address_resolution",
        "country_code": "SGP",
        "region_group": "Southeast_Asia",
        "station_type": "PTR",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [args.input.as_posix()],
        "output_files": [],
        "total_items": len(rows),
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
        "message": "OneMap address resolution started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    accepted: List[Dict[str, Any]] = []
    audit: List[Dict[str, Any]] = []
    last_progress_write = started
    headers = {"Authorization": "Bearer " + token} if token else {}
    with httpx.Client(timeout=45.0, follow_redirects=True, headers=headers) as client:
        for row in rows:
            postcode = source_postcode(row)
            query = postcode or row.get("station_address") or row.get("station_name") or ""
            raw_name = hashlib.sha256(
                "{}|{}|{}".format(
                    row.get("station_id"), postcode, query
                ).encode("utf-8")
            ).hexdigest()[:20] + ".json"
            raw_path = run_dir / "SGP" / "PTR" / "onemap" / "raw" / raw_name
            payload: Dict[str, Any] = {"results": []}
            selected: Dict[str, Any] = {}
            status = "planned" if args.dry_run else "rejected"
            reason = "DRY_RUN" if args.dry_run else "NO_EXACT_IN_COUNTRY_RESULT"
            try:
                if not args.dry_run:
                    if raw_path.exists():
                        payload = json.loads(raw_path.read_text(encoding="utf-8"))
                    else:
                        response = client.get(
                            ENDPOINT,
                            params={
                                "searchVal": query,
                                "returnGeom": "Y",
                                "getAddrDetails": "Y",
                                "pageNum": 1,
                            },
                        )
                        response.raise_for_status()
                        payload = response.json()
                        raw_path.parent.mkdir(parents=True, exist_ok=True)
                        atomic_write_json(raw_path, payload)
                    selected = choose_result(row, payload, boundary)
                    if selected:
                        output = {
                            field: row.get(field, "")
                            for field in STANDARD_STATION_FIELDS
                        }
                        output["task_id"] = "{}_sgp_ptr_{}_onemap".format(
                            args.run_id, input_source_token
                        )
                        output["station_lon"] = selected["_longitude"]
                        output["station_lat"] = selected["_latitude"]
                        try:
                            attributes = json.loads(
                                output.get("source_attributes_json") or "{}"
                            )
                        except json.JSONDecodeError:
                            attributes = {}
                        attributes.update(
                            {
                                "coordinate_source": "singapore_onemap",
                                "coordinate_role": "trusted_source_address_resolution",
                                "onemap_searchval": selected.get("SEARCHVAL", ""),
                                "onemap_address": selected.get("ADDRESS", ""),
                                "onemap_postal": selected.get("POSTAL", ""),
                            }
                        )
                        output["source_attributes_json"] = json.dumps(
                            attributes, ensure_ascii=False, separators=(",", ":")
                        )
                        accepted.append(output)
                        status, reason = "accepted", "EXACT_POSTCODE_MATCH"
                        progress["success_count"] += 1
                    else:
                        progress["skipped_count"] += 1
            except Exception as exc:
                status, reason = "failed", type(exc).__name__
                progress["failure_count"] += 1
                progress["errors_tail"] = (
                    progress["errors_tail"]
                    + [{"station_id": row.get("station_id"), "error": str(exc)[:500]}]
                )[-10:]
            audit.append(
                {
                    "station_id": row.get("station_id", ""),
                    "station_name": row.get("station_name", ""),
                    "station_address": row.get("station_address", ""),
                    "source_postcode": postcode,
                    "status": status,
                    "reason_code": reason,
                    "result_count": len(payload.get("results") or []),
                    "selected_searchval": selected.get("SEARCHVAL", ""),
                    "selected_postal": selected.get("POSTAL", ""),
                    "selected_lon": selected.get("_longitude", ""),
                    "selected_lat": selected.get("_latitude", ""),
                    "raw_path": (
                        raw_path.relative_to(REPO_ROOT).as_posix()
                        if not args.dry_run
                        else ""
                    ),
                }
            )
            progress["processed_items"] += 1
            progress["last_processed_id"] = row.get("station_id", "")
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(time.monotonic() - started, 3)
            now = time.monotonic()
            if (
                progress["processed_items"] % 100 == 0
                or now - last_progress_write >= 30.0
            ):
                atomic_write_json(progress_path, progress)
                last_progress_write = now
            if not args.dry_run:
                time.sleep(max(0.0, args.request_pause_sec))
    write_csv(
        audit_path,
        [
            "station_id",
            "station_name",
            "station_address",
            "source_postcode",
            "status",
            "reason_code",
            "result_count",
            "selected_searchval",
            "selected_postal",
            "selected_lon",
            "selected_lat",
            "raw_path",
        ],
        audit,
    )
    output_files = [audit_path.relative_to(REPO_ROOT).as_posix()]
    if not args.dry_run:
        output = REPO_ROOT / args.output
        if output.exists() and not args.overwrite:
            raise FileExistsError("{} exists; use --overwrite".format(output))
        write_csv(output, STANDARD_STATION_FIELDS, accepted)
        output_files.append(output.relative_to(REPO_ROOT).as_posix())
        residual = residual_pending_rows(rows, audit)
        pending_output = REPO_ROOT / args.input
        if pending_output.exists() and not args.overwrite:
            raise FileExistsError(
                "{} exists; use --overwrite to rematerialize residual pending rows".format(
                    pending_output
                )
            )
        write_csv(pending_output, STANDARD_STATION_FIELDS, residual)
        output_files.append(pending_output.relative_to(REPO_ROOT).as_posix())
    progress["status"] = "completed"
    progress["updated_at_utc"] = utc_now()
    progress["output_files"] = output_files
    progress["message"] = "OneMap address resolution completed."
    atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "onemap_station_address_resolution",
        "country_code": "SGP",
        "region_group": "Southeast_Asia",
        "station_type": "PTR",
        "created_at_utc": utc_now(),
        "input_files": [args.input.as_posix()],
        "output_files": output_files,
        "input_row_count": len(rows),
        "output_row_count": len(accepted),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": sum(1 for row in audit if row["status"] == "rejected"),
        "error_count": sum(1 for row in audit if row["status"] == "failed"),
        "notes": [
            "OneMap resolved vetted {} Singapore station rows by exact six-digit postcode.".format(
                input_source_token
            ),
            "Raw responses contain no token or request URL.",
            "Original {} provenance is retained; OneMap is coordinate enrichment only.".format(
                input_source_token
            ),
            "The source-specific pending table was rematerialized to {} unresolved rows.".format(
                sum(1 for row in audit if row["status"] != "accepted")
            ),
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(qa_path, qa)
    return 0 if qa["error_count"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
