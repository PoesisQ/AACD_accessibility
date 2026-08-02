"""Probe configured Geofabrik PBF URLs before a long regional extraction."""

from __future__ import annotations

import argparse
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence

import httpx
import yaml

from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    sanitize_url,
    write_csv,
)


FIELDS = [
    "country_iso3",
    "source_url",
    "source_index_url",
    "status_code",
    "final_url",
    "content_type",
    "content_length",
    "range_supported",
    "pbf_header_present",
    "probe_status",
    "error_type",
    "error_message",
]


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def configured_rows(
    payload: Mapping[str, Any], selected: Iterable[str]
) -> List[Dict[str, str]]:
    selected_set = {value.upper() for value in selected}
    rows: List[Dict[str, str]] = []
    for country in payload.get("countries", []):
        iso3 = str(country.get("iso3", "")).upper()
        if selected_set and iso3 not in selected_set:
            continue
        urls = country.get("source_urls") or [country.get("source_url")]
        indexes = country.get("source_index_urls") or [
            country.get("source_index_url")
        ]
        urls = [str(value or "") for value in urls]
        indexes = [str(value or "") for value in indexes]
        if len(indexes) == 1 and len(urls) > 1:
            indexes *= len(urls)
        if not iso3 or len(urls) != len(indexes) or any(not url for url in urls):
            raise ValueError(
                "Invalid Geofabrik URL configuration for {}".format(
                    iso3 or "<blank>"
                )
            )
        for url, index_url in zip(urls, indexes):
            rows.append(
                {
                    "country_iso3": iso3,
                    "source_url": url,
                    "source_index_url": index_url,
                }
            )
    unknown = selected_set - {row["country_iso3"] for row in rows}
    if unknown:
        raise ValueError("Unknown selected countries: {}".format(sorted(unknown)))
    return rows


def probe(row: Mapping[str, str]) -> Dict[str, Any]:
    output: Dict[str, Any] = dict(row)
    output.update(
        {
            "status_code": "",
            "final_url": "",
            "content_type": "",
            "content_length": "",
            "range_supported": False,
            "pbf_header_present": False,
            "probe_status": "failed",
            "error_type": "",
            "error_message": "",
        }
    )
    try:
        with httpx.Client(
            timeout=httpx.Timeout(60.0),
            follow_redirects=True,
            headers={"User-Agent": "AAACDEIM-station-acquisition/1.0"},
        ) as client:
            with client.stream(
                "GET",
                row["source_url"],
                headers={"Range": "bytes=0-255"},
            ) as response:
                output["status_code"] = response.status_code
                output["final_url"] = sanitize_url(str(response.url))
                output["content_type"] = response.headers.get(
                    "content-type", ""
                )
                output["content_length"] = response.headers.get(
                    "content-range",
                    response.headers.get("content-length", ""),
                )
                output["range_supported"] = response.status_code == 206
                response.raise_for_status()
                header = b""
                for chunk in response.iter_bytes():
                    header += chunk
                    if len(header) >= 256:
                        break
                output["pbf_header_present"] = b"OSMHeader" in header[:256]
                output["probe_status"] = (
                    "ready"
                    if output["pbf_header_present"]
                    else "html_or_non_pbf"
                )
    except Exception as exc:
        output["error_type"] = type(exc).__name__
        output["error_message"] = str(exc)[:500]
    return output


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--country", action="append", default=[])
    parser.add_argument("--output-csv", type=Path, required=True)
    parser.add_argument("--progress-json", type=Path, required=True)
    parser.add_argument("--qa-json", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=6)
    args = parser.parse_args()

    payload = yaml.safe_load(args.config.read_text(encoding="utf-8"))
    rows = configured_rows(payload, args.country)
    exec_plan_path = str(payload.get("exec_plan_path", ""))
    started = time.monotonic()
    started_at = utc_now()
    progress = {
        "schema_version": "1.0",
        "task_id": args.output_csv.stem,
        "stage": "geofabrik_url_preflight",
        "country_code": "MULTI",
        "region_group": str(
            payload.get("region_group") or payload.get("region_root", "")
        ),
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": started_at,
        "updated_at_utc": started_at,
        "input_files": [args.config.as_posix()],
        "output_files": [],
        "total_items": len(rows),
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
        "message": "Geofabrik URL preflight started.",
        "exec_plan_path": exec_plan_path,
    }
    atomic_write_json(args.progress_json, progress)

    results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max(1, min(args.workers, 12))) as pool:
        futures = {pool.submit(probe, row): row for row in rows}
        for future in as_completed(futures):
            result = future.result()
            results.append(result)
            progress["processed_items"] += 1
            progress["last_processed_id"] = result["country_iso3"]
            if result["probe_status"] == "ready":
                progress["success_count"] += 1
            else:
                progress["failure_count"] += 1
                progress["errors_tail"] = (
                    progress["errors_tail"]
                    + [
                        {
                            "country_iso3": result["country_iso3"],
                            "error": result["error_message"]
                            or result["probe_status"],
                        }
                    ]
                )[-10:]
            elapsed = max(time.monotonic() - started, 0.001)
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(elapsed, 3)
            progress["rate_per_min"] = round(
                progress["processed_items"] / elapsed * 60, 3
            )
            progress["message"] = "Probed {}/{} configured URLs.".format(
                progress["processed_items"], progress["total_items"]
            )
            atomic_write_json(args.progress_json, progress)

    results.sort(key=lambda row: (row["country_iso3"], row["source_url"]))
    write_csv(args.output_csv, FIELDS, results)
    failed = [row for row in results if row["probe_status"] != "ready"]
    qa = {
        "schema_version": "1.0",
        "task_id": args.output_csv.stem,
        "stage": "geofabrik_url_preflight",
        "country_code": "MULTI",
        "region_group": progress["region_group"],
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": [args.config.as_posix()],
        "output_files": [args.output_csv.as_posix()],
        "input_row_count": len(rows),
        "output_row_count": len(results),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": len(failed),
        "notes": [
            "{}: {}".format(
                row["country_iso3"],
                row["error_message"] or row["probe_status"],
            )
            for row in failed
        ],
        "ready_url_count": len(results) - len(failed),
        "failed_url_count": len(failed),
        "exec_plan_path": exec_plan_path,
    }
    atomic_write_json(args.qa_json, qa)
    progress["status"] = "failed" if failed else "completed"
    progress["updated_at_utc"] = utc_now()
    progress["output_files"] = [
        args.output_csv.as_posix(),
        args.qa_json.as_posix(),
    ]
    progress["message"] = "Geofabrik URL preflight finished."
    atomic_write_json(args.progress_json, progress)
    print(json.dumps(qa, ensure_ascii=False, indent=2))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
