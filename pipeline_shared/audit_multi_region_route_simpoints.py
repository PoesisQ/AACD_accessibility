"""Independently audit frozen route-scope origins against preferred ADM0."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.crawler_common import atomic_write_json, write_csv
from pipeline_shared.station_acquisition.io_utils import load_boundary


REPO_ROOT = Path(__file__).resolve().parents[1]
AUTOMATION_ROOT = (
    REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
)
DEFAULT_SCOPE = AUTOMATION_ROOT / "multi_region_route_input_scope.csv"
DEFAULT_PROGRESS = AUTOMATION_ROOT / "multi_region_simpoints_adm0.progress.json"
DEFAULT_QA = AUTOMATION_ROOT / "multi_region_simpoints_adm0.qa.json"
DEFAULT_AUDIT = AUTOMATION_ROOT / "multi_region_simpoints_adm0_audit.csv"
EXEC_PLAN_PATH = (
    ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
)
EXCLUDED = {"PRK", "USA"}
AUDIT_FIELDS = [
    "region_group",
    "country_code",
    "simpoints_csv",
    "simpoints_sha256",
    "boundary_path",
    "origin_rows",
    "inside_rows",
    "outside_rows",
    "invalid_coordinate_rows",
    "status",
    "outside_examples",
]


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def preferred_adm0(region: str, iso3: str) -> Path:
    root = REPO_ROOT / region / iso3 / "MapData/Basemap"
    exact = root / "geoboundaries_gbopen_{}_adm0.geojson".format(iso3.lower())
    if exact.is_file():
        return exact
    candidates: List[Path] = []
    for pattern in ("*adm0*.geojson", "*ADM0*.geojson", "*adm0*.shp", "*ADM0*.shp"):
        candidates.extend(root.glob(pattern))
    files = sorted({path.resolve() for path in candidates if path.is_file()})
    if len(files) != 1:
        raise FileNotFoundError(
            "Expected one preferred ADM0 boundary for {}/{}; found {}".format(
                region, iso3, [repo_rel(path) for path in files]
            )
        )
    return files[0]


def frozen_countries(scope_path: Path) -> List[Dict[str, str]]:
    rows = read_csv(scope_path)
    if not rows:
        raise ValueError("Frozen route scope is empty")
    by_country: Dict[Tuple[str, str], Dict[str, str]] = {}
    for row in rows:
        region = row["region_group"].strip()
        iso3 = row["country_code"].strip().upper()
        if iso3 in EXCLUDED:
            raise ValueError("{} entered the route simpoint audit scope".format(iso3))
        key = (region, iso3)
        current = {
            "region_group": region,
            "country_code": iso3,
            "simpoints_csv": row["simpoints_csv"].strip(),
            "simpoints_sha256": row["simpoints_sha256"].strip(),
            "origin_rows": row["origin_rows"].strip(),
        }
        prior = by_country.get(key)
        if prior and prior != current:
            raise ValueError(
                "Inconsistent frozen simpoint identity for {}/{}".format(region, iso3)
            )
        by_country[key] = current
    return [by_country[key] for key in sorted(by_country)]


def progress_payload(
    *,
    args: argparse.Namespace,
    started_at: str,
    started_monotonic: float,
    total: int,
    processed: int,
    success: int,
    failure: int,
    status: str,
    last_country: str,
    message: str,
) -> Dict[str, object]:
    elapsed = max(time.monotonic() - started_monotonic, 0.0)
    return {
        "schema_version": "1.0",
        "task_id": "multi_region_route_simpoints_adm0_{}".format(
            started_at.replace(":", "-")
        ),
        "stage": "simpoints_adm0_audit",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": status,
        "started_at_utc": started_at,
        "updated_at_utc": utc_now(),
        "input_files": [repo_rel(args.scope_manifest)],
        "output_files": [repo_rel(args.audit_csv), repo_rel(args.qa_json)],
        "total_items": total,
        "processed_items": processed,
        "success_count": success,
        "failure_count": failure,
        "skipped_count": 0,
        "last_processed_id": last_country,
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": round(elapsed, 3),
        "rate_per_min": round(processed / max(elapsed, 0.001) * 60.0, 3),
        "estimated_remaining_sec": None,
        "checkpoint_files": [repo_rel(args.audit_csv)] if args.audit_csv.exists() else [],
        "errors_tail": [],
        "message": message,
        "exec_plan_path": args.exec_plan_path,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scope-manifest", type=Path, default=DEFAULT_SCOPE)
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--audit-csv", type=Path, default=DEFAULT_AUDIT)
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    countries = frozen_countries(args.scope_manifest)
    started_at = utc_now()
    started_monotonic = time.monotonic()
    audit_rows: List[Dict[str, object]] = []
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            started_at=started_at,
            started_monotonic=started_monotonic,
            total=len(countries),
            processed=0,
            success=0,
            failure=0,
            status="running",
            last_country="",
            message="Auditing frozen simulated origins against preferred ADM0.",
        ),
    )
    for country_index, item in enumerate(countries, start=1):
        region = item["region_group"]
        iso3 = item["country_code"]
        simpoints = REPO_ROOT / item["simpoints_csv"]
        expected_hash = item["simpoints_sha256"]
        current_hash = sha256_file(simpoints)
        if current_hash != expected_hash:
            raise ValueError(
                "Simpoint hash drift for {}/{}: frozen={}, current={}".format(
                    region, iso3, expected_hash, current_hash
                )
            )
        boundary_path = preferred_adm0(region, iso3)
        geometry = load_boundary(boundary_path)
        prepared = prep(geometry)
        inside = outside = invalid = 0
        examples: List[str] = []
        seen_origins: set[int] = set()
        with simpoints.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            for row_index, row in enumerate(reader, start=1):
                try:
                    origin_index = int(float(row["origin_index"]))
                    lon = float(row["origin_lon"])
                    lat = float(row["origin_lat"])
                except (KeyError, TypeError, ValueError):
                    invalid += 1
                    continue
                if origin_index in seen_origins:
                    raise ValueError(
                        "Duplicate origin_index {} in {}".format(
                            origin_index, repo_rel(simpoints)
                        )
                    )
                seen_origins.add(origin_index)
                point = Point(lon, lat)
                if prepared.covers(point):
                    inside += 1
                else:
                    outside += 1
                    if len(examples) < 10:
                        examples.append(
                            "{}:{:.7f},{:.7f}".format(origin_index, lon, lat)
                        )
                if row_index % 100 == 0:
                    atomic_write_json(
                        args.progress_json,
                        progress_payload(
                            args=args,
                            started_at=started_at,
                            started_monotonic=started_monotonic,
                            total=len(countries),
                            processed=country_index - 1,
                            success=country_index - 1,
                            failure=0,
                            status="running",
                            last_country="{}/{}:{}".format(
                                region, iso3, origin_index
                            ),
                            message="ADM0 audit is processing {}.".format(iso3),
                        ),
                    )
        total = inside + outside + invalid
        expected_rows = int(item["origin_rows"])
        status = (
            "completed"
            if total == expected_rows and outside == 0 and invalid == 0
            else "failed"
        )
        audit_rows.append(
            {
                "region_group": region,
                "country_code": iso3,
                "simpoints_csv": repo_rel(simpoints),
                "simpoints_sha256": current_hash,
                "boundary_path": repo_rel(boundary_path),
                "origin_rows": total,
                "inside_rows": inside,
                "outside_rows": outside,
                "invalid_coordinate_rows": invalid,
                "status": status,
                "outside_examples": ";".join(examples),
            }
        )
        write_csv(args.audit_csv, AUDIT_FIELDS, audit_rows)
        failures = sum(row["status"] != "completed" for row in audit_rows)
        atomic_write_json(
            args.progress_json,
            progress_payload(
                args=args,
                started_at=started_at,
                started_monotonic=started_monotonic,
                total=len(countries),
                processed=country_index,
                success=country_index - failures,
                failure=failures,
                status="running",
                last_country="{}/{}".format(region, iso3),
                message="Audited {}/{} frozen countries.".format(
                    country_index, len(countries)
                ),
            ),
        )
    failure_count = sum(row["status"] != "completed" for row in audit_rows)
    total_origins = sum(int(row["origin_rows"]) for row in audit_rows)
    outside_total = sum(int(row["outside_rows"]) for row in audit_rows)
    invalid_total = sum(
        int(row["invalid_coordinate_rows"]) for row in audit_rows
    )
    qa = {
        "schema_version": "1.0",
        "task_id": "multi_region_route_simpoints_adm0_{}".format(
            started_at.replace(":", "-")
        ),
        "stage": "simpoints_adm0_audit",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "completed" if failure_count == 0 else "failed",
        "created_at_utc": utc_now(),
        "input_files": [repo_rel(args.scope_manifest)]
        + [str(row["simpoints_csv"]) for row in audit_rows]
        + [str(row["boundary_path"]) for row in audit_rows],
        "output_files": [repo_rel(args.audit_csv)],
        "input_row_count": total_origins,
        "output_row_count": total_origins - outside_total - invalid_total,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": invalid_total,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": failure_count,
        "country_count": len(countries),
        "outside_adm0_count": outside_total,
        "excluded_countries": sorted(EXCLUDED),
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Country scope is deduplicated from the frozen positive route task manifest.",
            "USA and PRK are hard exclusions and cannot enter this audit.",
            "Any outside-ADM0 or invalid origin is a hard failure before matching.",
        ],
    }
    atomic_write_json(args.qa_json, qa)
    atomic_write_json(
        args.progress_json,
        progress_payload(
            args=args,
            started_at=started_at,
            started_monotonic=started_monotonic,
            total=len(countries),
            processed=len(countries),
            success=len(countries) - failure_count,
            failure=failure_count,
            status="completed" if failure_count == 0 else "failed",
            last_country=(
                "{}/{}".format(
                    countries[-1]["region_group"], countries[-1]["country_code"]
                )
                if countries
                else ""
            ),
            message="Frozen route simpoint ADM0 audit finished.",
        ),
    )
    return 0 if failure_count == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
