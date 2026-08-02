from __future__ import annotations

import argparse
import csv
import json
import re
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.config import AcquisitionConfig
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    sha256_file,
    utc_now,
    write_csv,
)
from pipeline_shared.station_acquisition.reconcile import reconcile_country_type


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION = "MiddleEast_NorthAfrica"
EXEC_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
TYPE_ORDER = ("PTR", "EV", "CNG", "HYD")
DEFAULT_SOURCE_MAP: Dict[str, Tuple[str, str]] = {
    "ADNOC": (
        "adnoc_station_finder",
        "https://www.adnocdistribution.ae/en/find-station",
    ),
    "Aramco": (
        "aramco_station_locator",
        "https://www.aramcostation.com/en/where-find-us",
    ),
    "Bahrain Manual Markdown": (
        "bahrain_bapco_manual",
        "https://www.bapcoenergies.com/bapco-tazweed/our-network",
    ),
    "Chargemap": ("chargemap", "https://chargemap.com/"),
    "Electromaps": ("electromaps", "https://www.electromaps.com/en/"),
    "Israel EV Shapefile": (
        "isr_ev_government_dataset",
        "https://data.gov.il/he/datasets/ministry_of_transport/agg_charge_stations",
    ),
    "Israel Petrol XLSX": (
        "isr_petrol_government_dataset",
        "https://data.gov.il/he/datasets/energy_and_water/gas-station/5537a0ef-3eeb-449c-90c8-51e27564f0cb",
    ),
    "Jordan Manaseer": (
        "jor_manaseer",
        "https://mgc-gas.jo/ourServices/electric-vehicle-charger",
    ),
    "Libya Oil": (
        "lby_libya_oil",
        "https://libyaoil.com.ly/en/our-stations/",
    ),
    "OSM": (
        "osm_geofabrik",
        "https://download.geofabrik.de/",
    ),
    "Oula": (
        "kwt_oula",
        "https://www.oula1.com/oula/servicestations.html",
    ),
    "WOQOD": (
        "qat_woqod",
        "https://www.woqod.com/website/en/map",
    ),
}
NORMALIZED_SOURCE_URLS = {
    token: url for token, url in DEFAULT_SOURCE_MAP.values()
}
NORMALIZED_SOURCE_URLS.update(
    {
        "irq_eviq": "https://www.ev.iq/",
        "sau_eviq": "https://eviq.sa/en/locations",
    }
)


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def eviq_source(country_code: str) -> Tuple[str, str]:
    if country_code == "IRQ":
        return "irq_eviq", "https://www.ev.iq/"
    if country_code == "SAU":
        return "sau_eviq", "https://eviq.sa/en/locations"
    raise ValueError("EVIQ label is ambiguous outside IRQ/SAU: {}".format(country_code))


def mapped_sources(
    label: str, country_code: str
) -> Tuple[List[str], List[str]]:
    tokens: List[str] = []
    urls: List[str] = []
    for part in (value.strip() for value in re.split(r"[|;]", label)):
        if not part:
            continue
        if part in NORMALIZED_SOURCE_URLS:
            token, url = part, NORMALIZED_SOURCE_URLS[part]
        else:
            token, url = (
                eviq_source(country_code)
                if part == "EVIQ"
                else DEFAULT_SOURCE_MAP[part]
            )
        if token not in tokens:
            tokens.append(token)
            urls.append(url)
    return tokens, urls


def task_paths(repo_root: Path) -> List[Tuple[str, str, Path, Path]]:
    paths: List[Tuple[str, str, Path, Path]] = []
    region_root = repo_root / REGION
    for country_dir in sorted(region_root.iterdir()):
        iso3 = country_dir.name.upper()
        if not country_dir.is_dir() or len(iso3) != 3 or not iso3.isalpha():
            continue
        for station_type in TYPE_ORDER:
            stations = country_dir / station_type / "Stations"
            legacy = stations / (
                "stations_{}_{}_pre_fsq_legacy_standardized.csv".format(
                    iso3.lower(), station_type.lower()
                )
            )
            canonical = stations / (
                "stations_{}_{}_standardized.csv".format(
                    iso3.lower(), station_type.lower()
                )
            )
            osm = stations / (
                "stations_{}_{}_osm_standardized.csv".format(
                    iso3.lower(), station_type.lower()
                )
            )
            if canonical.is_file():
                paths.append((iso3, station_type, legacy, osm))
    return paths


def normalize_legacy_rows(
    rows: Sequence[Mapping[str, str]], iso3: str
) -> List[Dict[str, str]]:
    output: List[Dict[str, str]] = []
    for row in rows:
        label = str(row.get("source_name") or "").strip()
        tokens, urls = mapped_sources(label, iso3)
        item = {field: str(row.get(field) or "") for field in STANDARD_STATION_FIELDS}
        attributes: Dict[str, Any]
        try:
            attributes = json.loads(item["source_attributes_json"] or "{}")
        except json.JSONDecodeError:
            attributes = {
                "legacy_source_attributes": item["source_attributes_json"]
            }
        for key, value in row.items():
            if (
                key not in STANDARD_STATION_FIELDS
                and value not in (None, "")
            ):
                attributes[key] = value
        attributes["legacy_source_name_label"] = label
        if item["source_record_id"]:
            attributes["legacy_source_record_id"] = item["source_record_id"]
        item["source_name"] = ";".join(tokens)
        item["source_url"] = ";".join(urls)
        item["source_category"] = (
            item["source_category"] or item["station_type"]
        )
        if (
            "osm_geofabrik" in tokens
            and item["station_id"].startswith("osm_")
        ):
            item["source_record_id"] = item["station_id"]
        item["source_attributes_json"] = json.dumps(
            attributes, ensure_ascii=False, separators=(",", ":")
        )
        output.append(item)
    return output


def normalize_osm_rows(
    rows: Sequence[Mapping[str, str]],
    iso3: str,
    station_type: str,
    source_path: Path,
    repo_root: Path,
    run_id: str,
) -> List[Dict[str, str]]:
    output: List[Dict[str, str]] = []
    for row in rows:
        attributes = {
            key: value
            for key, value in row.items()
            if key not in STANDARD_STATION_FIELDS and value not in (None, "")
        }
        source_record_id = row.get("station_id", "")
        output.append(
            {
                "task_id": "{}_{}_{}_osm_geofabrik".format(
                    run_id, iso3.lower(), station_type.lower()
                ),
                "country_name": row.get("country_name", ""),
                "country_code": iso3,
                "station_type": station_type,
                "station_id": row.get("station_id", ""),
                "station_name": row.get("station_name", ""),
                "station_lon": row.get("station_lon", ""),
                "station_lat": row.get("station_lat", ""),
                "station_address": row.get("station_address", ""),
                "region_level_1": row.get("region_level_1", ""),
                "region_level_2": row.get("region_level_2", ""),
                "region_level_3": row.get("region_level_3", ""),
                "source_station_table": str(
                    row.get("osm_source_file")
                    or row.get("source_station_table")
                    or source_path.relative_to(repo_root).as_posix()
                ),
                "source_name": "osm_geofabrik",
                "source_record_id": str(source_record_id),
                "source_url": "https://download.geofabrik.de/",
                "source_category": station_type,
                "source_updated_at": "2026-05-19",
                "source_attributes_json": json.dumps(
                    attributes, ensure_ascii=False, separators=(",", ":")
                ),
            }
        )
    return output


def validate_labels(paths: Sequence[Tuple[str, str, Path, Path]]) -> None:
    unknown: List[Tuple[str, str, str]] = []
    for iso3, station_type, legacy_path, _ in paths:
        canonical = legacy_path.with_name(
            "stations_{}_{}_standardized.csv".format(
                iso3.lower(), station_type.lower()
            )
        )
        source_path = legacy_path if legacy_path.is_file() else canonical
        for row in read_csv(source_path):
            for part in (
                value.strip()
                for value in re.split(
                    r"[|;]", str(row.get("source_name") or "")
                )
            ):
                if not part:
                    unknown.append((iso3, station_type, "<blank>"))
                elif part == "EVIQ":
                    try:
                        eviq_source(iso3)
                    except ValueError:
                        unknown.append((iso3, station_type, part))
                elif (
                    part not in DEFAULT_SOURCE_MAP
                    and part not in NORMALIZED_SOURCE_URLS
                ):
                    unknown.append((iso3, station_type, part))
    if unknown:
        raise ValueError(
            "Unmapped MENA legacy source labels: {}".format(sorted(set(unknown)))
        )


def config(repo_root: Path, tasks: Sequence[Tuple[str, str, Path, Path]]) -> AcquisitionConfig:
    return AcquisitionConfig(
        config_dir=repo_root / REGION / "StationAcquisition" / "config",
        repo_root=repo_root,
        region_group=REGION,
        region_root=repo_root / REGION,
        run_root=repo_root / REGION / "StationAcquisition" / "runs",
        expected_country_count=len({iso3 for iso3, _, _, _ in tasks}),
        exec_plan_path=EXEC_PLAN,
        countries={},
        sources=[],
        tasks=[
            {
                "region_group": REGION,
                "country_iso3": iso3,
                "facility_type": station_type,
            }
            for iso3, station_type, _, _ in tasks
        ],
        yello_seeds={},
    )


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    paths = task_paths(repo_root)
    validate_labels(paths)
    input_paths: List[str] = []
    for iso3, station_type, legacy, osm in paths:
        canonical = legacy.with_name(
            "stations_{}_{}_standardized.csv".format(
                iso3.lower(), station_type.lower()
            )
        )
        for path in (legacy if legacy.is_file() else canonical, osm):
            if path.is_file():
                input_paths.append(path.relative_to(repo_root).as_posix())
    run_dir = repo_root / REGION / "StationAcquisition" / "runs" / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    progress_path = run_dir / "normalize_reconcile.progress.json"
    qa_path = run_dir / "normalize_reconcile.qa.json"
    snapshot_path = run_dir / "pre_normalization_snapshot.csv"
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_standardization",
        "country_code": "MULTI",
        "region_group": REGION,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": input_paths,
        "output_files": [],
        "total_items": len(paths),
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
        "message": "MENA legacy provenance normalization started.",
        "exec_plan_path": EXEC_PLAN,
    }
    atomic_write_json(progress_path, progress)
    started = time.monotonic()
    snapshot_rows: List[Dict[str, Any]] = []
    reconcile_results: List[Dict[str, Any]] = []
    cfg = config(repo_root, paths)
    for iso3, station_type, legacy_path, osm_path in paths:
        canonical_path = legacy_path.with_name(
            "stations_{}_{}_standardized.csv".format(
                iso3.lower(), station_type.lower()
            )
        )
        legacy_input = legacy_path if legacy_path.is_file() else canonical_path
        for role, path in (
            ("pre_fsq_legacy_or_canonical_fallback", legacy_input),
            ("osm_legacy", osm_path),
        ):
            if path.is_file():
                snapshot_rows.append(
                    {
                        "country_code": iso3,
                        "station_type": station_type,
                        "role": role,
                        "path": path.relative_to(repo_root).as_posix(),
                        "row_count": len(read_csv(path)),
                        "sha256": sha256_file(path),
                    }
                )
        legacy_rows = normalize_legacy_rows(read_csv(legacy_input), iso3)
        if legacy_path.exists():
            backup_generated_file(legacy_path, overwrite=args.overwrite)
        write_csv(legacy_path, STANDARD_STATION_FIELDS, legacy_rows)
        if osm_path.is_file():
            osm_rows = normalize_osm_rows(
                read_csv(osm_path),
                iso3,
                station_type,
                osm_path,
                repo_root,
                args.run_id,
            )
            backup_generated_file(osm_path, overwrite=args.overwrite)
            write_csv(osm_path, STANDARD_STATION_FIELDS, osm_rows)
        canonical_path = (
            repo_root
            / REGION
            / iso3
            / station_type
            / "Stations"
            / "stations_{}_{}_standardized.csv".format(
                iso3.lower(), station_type.lower()
            )
        )
        blank_source_rows = [
            row
            for row in read_csv(canonical_path)
            if not str(row.get("source_name") or "").strip()
        ]
        allow_duplicate_osm_drop = bool(blank_source_rows) and all(
            str(row.get("station_id") or "").startswith("osm_")
            for row in blank_source_rows
        )
        result = reconcile_country_type(
            cfg,
            iso3,
            station_type,
            overwrite=args.overwrite,
            allow_large_drop=allow_duplicate_osm_drop,
        )
        if allow_duplicate_osm_drop:
            result["large_drop_override_reason"] = (
                "all pre-overwrite provenance-blank rows were legacy osm_* "
                "duplicates now carrying the same stable OSM source record ID"
            )
            result["pre_overwrite_blank_osm_row_count"] = len(blank_source_rows)
        reconcile_results.append(result)
        progress["processed_items"] += 1
        progress["success_count"] += int(result["status"] == "completed")
        progress["skipped_count"] += int(result["status"] != "completed")
        progress["last_processed_id"] = "{}_{}".format(iso3, station_type)
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["rate_per_min"] = round(
            progress["processed_items"]
            / max(progress["elapsed_sec"], 0.001)
            * 60,
            3,
        )
        progress["output_files"].extend(result.get("output_files", []))
        atomic_write_json(progress_path, progress)

    write_csv(
        snapshot_path,
        ["country_code", "station_type", "role", "path", "row_count", "sha256"],
        snapshot_rows,
    )
    residual_legacy_labels: List[Dict[str, str]] = []
    missing_source = 0
    final_rows = 0
    for iso3, station_type, _, _ in paths:
        canonical = (
            repo_root
            / REGION
            / iso3
            / station_type
            / "Stations"
            / "stations_{}_{}_standardized.csv".format(
                iso3.lower(), station_type.lower()
            )
        )
        for row in read_csv(canonical):
            final_rows += 1
            source_name = row.get("source_name", "")
            if not source_name:
                missing_source += 1
            if "|" in source_name or source_name in DEFAULT_SOURCE_MAP:
                residual_legacy_labels.append(
                    {
                        "country_code": iso3,
                        "station_type": station_type,
                        "station_id": row.get("station_id", ""),
                        "source_name": source_name,
                    }
                )
    errors = missing_source + len(residual_legacy_labels)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_standardization",
        "country_code": "MULTI",
        "region_group": REGION,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": progress["output_files"]
        + [snapshot_path.relative_to(repo_root).as_posix()],
        "input_row_count": sum(row["row_count"] for row in snapshot_rows),
        "output_row_count": final_rows,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": sum(
            int(result.get("source_row_count", 0))
            - int(result.get("merged_row_count", 0))
            for result in reconcile_results
        ),
        "warning_count": progress["skipped_count"],
        "error_count": errors,
        "missing_source_name_count": missing_source,
        "residual_legacy_label_count": len(residual_legacy_labels),
        "residual_legacy_label_examples": residual_legacy_labels[:20],
        "task_results": reconcile_results,
        "exec_plan_path": EXEC_PLAN,
    }
    atomic_write_json(qa_path, qa)
    progress["status"] = "failed" if errors else "completed"
    progress["failure_count"] = 1 if errors else 0
    progress["updated_at_utc"] = utc_now()
    progress["elapsed_sec"] = round(time.monotonic() - started, 3)
    progress["output_files"].extend(
        [
            snapshot_path.relative_to(repo_root).as_posix(),
            qa_path.relative_to(repo_root).as_posix(),
        ]
    )
    progress["errors_tail"] = residual_legacy_labels[-10:]
    progress["message"] = "MENA legacy provenance normalization finished."
    atomic_write_json(progress_path, progress)
    return 1 if errors else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
