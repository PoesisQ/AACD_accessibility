from __future__ import annotations

import argparse
import hashlib
import json
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import httpx

from pipeline_shared.station_acquisition.io_utils import atomic_write_json, write_csv


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Southwest_Pacific"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-26_southwest-pacific-station-acquisition.md"

PROBES = (
    {
        "source_id": "au_wa_fuelwatch",
        "url": "https://www.fuelwatch.wa.gov.au/fuelwatch/fuelWatchRSS?Product=1&Region=1",
        "format": "xml",
        "expected_limitation": "QUERY_LIMITED_TOP_N",
    },
    {
        "source_id": "au_nt_myfuel",
        "url": "https://data.nt.gov.au/api/3/action/package_search?q=MyFuel%20NT",
        "format": "json",
        "expected_limitation": "STALE_SOURCE",
    },
    {
        "source_id": "au_csiro_hyresource",
        "url": "https://research.csiro.au/hyresource/projects/hydrogen-refuelling-stations/",
        "format": "html",
        "expected_limitation": "HTTP_OR_ACCESS_BLOCK",
    },
    {
        "source_id": "au_csiro_hyresource_xlsx",
        "url": "https://research.csiro.au/hyresource/wp-content/uploads/sites/378/2026/05/HRSMaster-final-draft-07-05-26.xlsx",
        "format": "xlsx",
        "expected_limitation": "REQUIRES_OPERATIONAL_STATUS_FILTER",
    },
    {
        "source_id": "fiji_totalenergies_locator",
        "url": "https://totalenergies.com.fj/service-stations/find-service-station",
        "format": "html",
        "expected_limitation": "DYNAMIC_OR_NO_REUSABLE_PAYLOAD",
    },
    {
        "source_id": "vut_doe_litzlitz",
        "url": "https://doe.gov.vu/index.php/news-events/news/58-pacific-petroleum-launches-fuel-station-on-malekula",
        "format": "html",
        "expected_limitation": "EVENT_PAGE_NOT_STATION_REGISTER",
    },
    {
        "source_id": "vut_pacific_energy_tanna",
        "url": "https://p.energy/tanna-inauguration/?lang=en",
        "format": "html",
        "expected_limitation": "AGGREGATE_COUNT_WITHOUT_LOCATIONS",
    },
    {
        "source_id": "glpautogas_cng_new_zealand",
        "url": "https://www.glpautogas.info/en/cng-stations-new-zealand.html",
        "format": "html",
        "expected_limitation": "ZERO_STATION_ROWS",
    },
    {
        "source_id": "micronesia_business_directory",
        "url": "https://micronesiabusinessdirectory.com/",
        "format": "html",
        "expected_limitation": "LOW_DATA_QUALITY_LICENSE_REVIEW",
    },
)


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Preserve auditable probes for guided Southwest Pacific source gaps."
    )
    parser.add_argument("--run-id", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    run_dir = REGION_ROOT / "StationAcquisition" / "runs" / args.run_id
    raw_root = run_dir / "_shared" / "gap_source_probes" / "raw"
    progress_path = run_dir / "acquisition.progress.json"
    qa_path = run_dir / "acquisition.qa.json"
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_gap_probe",
        "country_code": "MULTI",
        "region_group": "Southwest_Pacific",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [],
        "output_files": [],
        "total_items": len(PROBES),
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
        "message": "Guided source-gap probes started.",
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(progress_path, progress)
    rows: List[Dict[str, Any]] = []
    with httpx.Client(
        timeout=httpx.Timeout(60.0),
        follow_redirects=True,
        headers={"User-Agent": "AAACDEIM-Southwest-Pacific-gap-probe/1.0"},
    ) as client:
        for probe in PROBES:
            source_id = probe["source_id"]
            path = raw_root / source_id / "response.{}".format(probe["format"])
            row: Dict[str, Any] = {
                "source_id": source_id,
                "url": probe["url"],
                "expected_limitation": probe["expected_limitation"],
                "attempted_at_utc": utc_now(),
                "http_status": "",
                "content_type": "",
                "response_bytes": 0,
                "sha256": "",
                "parsed_record_count": 0,
                "probe_status": "failed",
                "reason_code": "HTTP_ERROR",
                "raw_path": path.relative_to(REPO_ROOT).as_posix(),
                "notes": "",
            }
            try:
                response = client.get(probe["url"])
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(response.content)
                row["http_status"] = response.status_code
                row["content_type"] = response.headers.get("content-type", "")
                row["response_bytes"] = len(response.content)
                row["sha256"] = hashlib.sha256(response.content).hexdigest()
                atomic_write_json(
                    path.with_suffix(path.suffix + ".headers.json"),
                    {
                        "requested_url": probe["url"],
                        "final_url": str(response.url),
                        "status_code": response.status_code,
                        "content_type": response.headers.get("content-type", ""),
                        "retrieved_at_utc": utc_now(),
                        "sha256": row["sha256"],
                    },
                )
                if source_id == "au_wa_fuelwatch" and response.status_code == 200:
                    root = ET.fromstring(response.content)
                    row["parsed_record_count"] = len(root.findall(".//item"))
                    row["reason_code"] = "QUERY_LIMITED_TOP_N"
                    row["probe_status"] = "completed_limited"
                elif source_id == "au_nt_myfuel" and response.status_code == 200:
                    payload = response.json()
                    row["parsed_record_count"] = int(
                        payload.get("result", {}).get("count", 0)
                    )
                    row["reason_code"] = "STALE_SOURCE"
                    row["probe_status"] = "completed_stale_catalog"
                elif 200 <= response.status_code < 300:
                    row["reason_code"] = probe["expected_limitation"]
                    row["probe_status"] = "completed_research_only"
                else:
                    row["reason_code"] = "HTTP_{}".format(response.status_code)
                    row["probe_status"] = "blocked_or_unavailable"
                progress["success_count"] += 1
            except Exception as exc:
                progress["failure_count"] += 1
                row["notes"] = "{}: {}".format(type(exc).__name__, str(exc))[:1000]
                progress["errors_tail"] = (
                    progress["errors_tail"]
                    + [{"source_id": source_id, "error": row["notes"]}]
                )[-10:]
            rows.append(row)
            progress["processed_items"] += 1
            progress["last_processed_id"] = source_id
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(time.monotonic() - started, 3)
            atomic_write_json(progress_path, progress)

    report_path = run_dir / "source_gap_probe_results.csv"
    fields = [
        "source_id",
        "url",
        "expected_limitation",
        "attempted_at_utc",
        "http_status",
        "content_type",
        "response_bytes",
        "sha256",
        "parsed_record_count",
        "probe_status",
        "reason_code",
        "raw_path",
        "notes",
    ]
    write_csv(report_path, fields, rows)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_gap_probe",
        "country_code": "MULTI",
        "region_group": "Southwest_Pacific",
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": [],
        "output_files": [report_path.relative_to(REPO_ROOT).as_posix()],
        "input_row_count": len(PROBES),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(rows),
        "error_count": progress["failure_count"],
        "source_results": rows,
        "notes": [
            "These are gap/readiness probes, not positive coordinate source tables.",
            "A successful HTTP response does not make the source eligible for the regional positive source inventory.",
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(qa_path, qa)
    progress["status"] = "completed_with_warnings"
    progress["output_files"] = qa["output_files"]
    progress["updated_at_utc"] = utc_now()
    progress["message"] = "Guided source-gap probes finished."
    atomic_write_json(progress_path, progress)
    print(json.dumps(qa, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
