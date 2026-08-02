"""Extract exact station categories from checkpointed Overture Places partitions.

This helper is intentionally independent of the regional repository tree so a
network-near worker can execute the remote Parquet scan. The returned directory
contains the exact SQL, schema, progress, QA, and candidate CSV needed for local
country-boundary validation and canonical materialization.
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Sequence

import duckdb


ALLOWLIST = (
    "charging_station",
    "electric_vehicle_charging_station",
    "ev_charging_station",
    "fuel_station",
    "gas_station",
    "petrol_station",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def load_inputs(selected_path: Path, bboxes_path: Path) -> tuple[List[str], List[List[float]]]:
    selected = json.loads(selected_path.read_text(encoding="utf-8"))
    bbox_payload = json.loads(bboxes_path.read_text(encoding="utf-8"))
    urls = [str(row["href"]) for row in selected if row.get("href")]
    country_bboxes = bbox_payload.get("country_bboxes") or {}
    bboxes = [
        [float(value) for value in bbox]
        for iso_bboxes in country_bboxes.values()
        for bbox in iso_bboxes
    ]
    if not urls or not bboxes:
        raise ValueError("Selected-item URLs and query bboxes must both be non-empty.")
    if any(len(bbox) != 4 or bbox[2] - bbox[0] > 180 for bbox in bboxes):
        raise ValueError("Every query bbox must have four values and span at most 180 degrees.")
    return urls, bboxes


def build_query(urls: Sequence[str], bboxes: Sequence[Sequence[float]]) -> str:
    urls_sql = "[" + ",".join("'{}'".format(url.replace("'", "''")) for url in urls) + "]"
    bbox_sql = " OR\n    ".join(
        "(bbox.xmin BETWEEN {0} AND {2} AND bbox.ymin BETWEEN {1} AND {3})".format(*bbox)
        for bbox in bboxes
    )
    allowlist_sql = ", ".join("'{}'".format(value) for value in ALLOWLIST)
    return """
SELECT
  id,
  names.primary AS name,
  categories.primary AS category_primary,
  taxonomy.primary AS taxonomy_primary,
  basic_category,
  confidence,
  operating_status,
  bbox.xmin AS longitude,
  bbox.ymin AS latitude,
  CASE WHEN len(addresses) > 0 THEN addresses[1].freeform ELSE NULL END AS address,
  CASE WHEN len(addresses) > 0 THEN addresses[1].locality ELSE NULL END AS locality,
  CASE WHEN len(addresses) > 0 THEN addresses[1].region ELSE NULL END AS region,
  CASE WHEN len(addresses) > 0 THEN addresses[1].postcode ELSE NULL END AS postcode,
  CASE WHEN len(addresses) > 0 THEN addresses[1].country ELSE NULL END AS country,
  to_json(sources) AS sources_json
FROM read_parquet({urls}, union_by_name=true)
WHERE (
    {bbox_sql}
  )
  AND (
    lower(coalesce(categories.primary, '')) IN ({allowlist})
    OR lower(coalesce(taxonomy.primary, '')) IN ({allowlist})
    OR lower(coalesce(basic_category, '')) IN ({allowlist})
  )
""".format(urls=urls_sql, bbox_sql=bbox_sql, allowlist=allowlist_sql).strip()


def execute_query(query: str, output_csv: Path, schema_path: Path) -> None:
    connection = duckdb.connect()
    connection.execute("INSTALL httpfs")
    connection.execute("LOAD httpfs")
    connection.execute("SET http_retries=10")
    connection.execute("SET http_retry_wait_ms=1000")
    connection.execute("SET http_retry_backoff=2.0")
    connection.execute("SET http_timeout=120000")
    description = connection.execute("DESCRIBE ({})".format(query)).fetchall()
    write_json(
        schema_path,
        [{"column": row[0], "type": row[1], "nullable": row[2]} for row in description],
    )
    output_sql = str(output_csv.resolve()).replace("\\", "/").replace("'", "''")
    connection.execute(
        "COPY ({}) TO '{}' (HEADER, DELIMITER ',', QUOTE '\"', ESCAPE '\"')".format(
            query, output_sql
        )
    )
    connection.close()


def count_rows(path: Path) -> int:
    with path.open("r", encoding="utf-8", newline="") as handle:
        return max(0, sum(1 for _ in csv.reader(handle)) - 1)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--selected-items", type=Path, required=True)
    parser.add_argument("--query-bboxes", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--task-id", required=True)
    args = parser.parse_args()

    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    output_csv = output_dir / "candidate_categories.csv"
    schema_path = output_dir / "schema.json"
    query_path = output_dir / "query.sql"
    progress_path = output_dir / "progress.json"
    qa_path = output_dir / "qa.json"
    started = time.monotonic()
    started_utc = utc_now()

    urls, bboxes = load_inputs(args.selected_items, args.query_bboxes)
    query = build_query(urls, bboxes)
    query_path.write_text(query + "\n", encoding="utf-8")

    def progress(status: str, message: str) -> None:
        write_json(
            progress_path,
            {
                "schema_version": "1.0",
                "task_id": args.task_id,
                "stage": "overture_remote_parquet_extract",
                "status": status,
                "started_at_utc": started_utc,
                "updated_at_utc": utc_now(),
                "elapsed_sec": round(time.monotonic() - started, 3),
                "total_items": len(urls),
                "processed_items": len(urls) if status == "completed" else 0,
                "success_count": len(urls) if status == "completed" else 0,
                "failure_count": 1 if status == "failed" else 0,
                "message": message,
                "input_files": [str(args.selected_items), str(args.query_bboxes)],
                "output_files": [str(output_csv), str(schema_path), str(query_path)],
                "exec_plan_path": ".agent/plans/active/2026-07-26_southwest-pacific-station-acquisition.md",
            },
        )

    progress("running", "Remote Overture Parquet extraction started.")
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(execute_query, query, output_csv, schema_path)
            while True:
                try:
                    future.result(timeout=30)
                    break
                except FutureTimeoutError:
                    progress("running", "Remote Overture Parquet extraction is running.")
        row_count = count_rows(output_csv)
        qa = {
            "schema_version": "1.0",
            "task_id": args.task_id,
            "status": "completed",
            "asset_count": len(urls),
            "query_bbox_count": len(bboxes),
            "candidate_row_count": row_count,
            "allowlist": list(ALLOWLIST),
            "antimeridian_safe": all(bbox[2] - bbox[0] <= 180 for bbox in bboxes),
            "completed_at_utc": utc_now(),
            "exec_plan_path": ".agent/plans/active/2026-07-26_southwest-pacific-station-acquisition.md",
        }
        write_json(qa_path, qa)
        progress("completed", "Remote Overture Parquet extraction completed.")
        print(json.dumps(qa, ensure_ascii=False))
        return 0
    except Exception as exc:
        write_json(
            qa_path,
            {
                "schema_version": "1.0",
                "task_id": args.task_id,
                "status": "failed",
                "error_type": type(exc).__name__,
                "error_message": str(exc)[:1000],
                "completed_at_utc": utc_now(),
            },
        )
        progress("failed", "{}: {}".format(type(exc).__name__, str(exc)[:500]))
        raise


if __name__ == "__main__":
    raise SystemExit(main())
