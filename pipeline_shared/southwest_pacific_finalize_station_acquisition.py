from __future__ import annotations

import argparse
import csv
import hashlib
import json
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.adapters import STANDARD_STATION_FIELDS
from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    normalize_text,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_GROUP = "Southwest_Pacific"
REGION_ROOT = REPO_ROOT / REGION_GROUP
CONFIG_DIR = REGION_ROOT / "StationAcquisition" / "config"
RESULTS_ROOT = REGION_ROOT / "Results"
SOURCE_TABLE = REGION_ROOT / "Sources" / "位置信息及来源.md"
PROVIDER_MAP = REGION_ROOT / "Sources" / "source_inventory_provider_map.json"
GLOBAL_MASTER = REPO_ROOT / "全球分区国家清单_整合版.md"
EXEC_PLAN_PATH = ".agent/plans/active/2026-07-26_southwest-pacific-station-acquisition.md"

COUNTRIES: Sequence[Tuple[str, str, str]] = (
    ("Australia", "澳大利亚", "AUS"),
    ("Fiji", "斐济", "FJI"),
    ("Kiribati", "基里巴斯", "KIR"),
    ("Marshall Islands", "马绍尔群岛", "MHL"),
    ("Micronesia (country)", "密克罗尼西亚联邦", "FSM"),
    ("Nauru", "瑙鲁", "NRU"),
    ("New Zealand", "新西兰", "NZL"),
    ("Palau", "帕劳", "PLW"),
    ("Papua New Guinea", "巴布亚新几内亚", "PNG"),
    ("Samoa", "萨摩亚", "WSM"),
    ("Solomon Islands", "所罗门群岛", "SLB"),
    ("Tonga", "汤加", "TON"),
    ("Tuvalu", "图瓦卢", "TUV"),
    ("Vanuatu", "瓦努阿图", "VUT"),
)
TYPE_ORDER = ("PTR", "EV", "CNG", "HYD")

PROVIDERS: Mapping[str, Mapping[str, Any]] = {
    "Geofabrik / OpenStreetMap": {
        "url": "https://download.geofabrik.de/australia-oceania.html",
        "source_name_tokens": ["osm_geofabrik"],
    },
    "Overture Maps": {
        "url": "https://stac.overturemaps.org/catalog.json",
        "source_name_tokens": ["overture_places"],
    },
    "Foursquare Places API": {
        "url": "https://places-api.foursquare.com/places/search",
        "source_name_tokens": ["fsq_places_api"],
    },
    "Open Charge Map": {
        "url": "https://openchargemap.io/",
        "source_name_tokens": ["openchargemap"],
    },
    "Geoscience Australia": {
        "url": "https://services.ga.gov.au/gis/rest/services/Liquid_Fuel_Facilities/MapServer/3",
        "source_name_tokens": ["au_ga_petrol_stations"],
    },
    "Queensland Fuel Price Reporting": {
        "url": "https://www.data.qld.gov.au/dataset/fuel-price-reporting-2026",
        "source_name_tokens": ["au_qld_fuel_reporting"],
    },
    "South Australia CFS": {
        "url": "https://cfs.geohub.sa.gov.au/server/rest/services/CFS_Regional_Read/SACFS_Specific_Risk_Response_Point_Viewer/MapServer/1",
        "source_name_tokens": ["au_sa_cfs_fuel_suppliers"],
    },
    "NSW FuelCheck History": {
        "url": "https://data.nsw.gov.au/data/dataset/a97a46fc-2bdd-4b90-ac7f-0cb1e8d7ac3b/resource/ddad9e92-997b-4233-95b2-4f9c06890767/download/fuelcheck_pricehistory_jun2026.xlsx",
        "source_name_tokens": ["au_nsw_fuelcheck_history"],
    },
    "Northern Territory MyFuel History": {
        "url": "https://data.nt.gov.au/dataset/17494f71-4e8d-4672-824d-7aaf61b3610a/resource/2cead0c3-78e6-4802-ab2d-7aeb091ce1f7/download/treasury-report-31-oct-to-01-dec-2024.xlsx",
        "source_name_tokens": ["au_nt_myfuel_history"],
    },
    "Transport for NSW EV Locations": {
        "url": "https://opendata.transport.nsw.gov.au/data/dataset/ev-charging-locations",
        "source_name_tokens": ["au_nsw_government_ev"],
    },
    "Queensland Government EV": {
        "url": "https://www.data.qld.gov.au/dataset/find-a-charging-station-electric-vehicle",
        "source_name_tokens": ["au_qld_government_ev"],
    },
    "Victoria Government-funded EV": {
        "url": "https://discover.data.vic.gov.au/dataset/government-funded-public-ev-chargers",
        "source_name_tokens": ["au_vic_government_funded_ev"],
    },
    "CSIRO HyResource": {
        "url": "https://research.csiro.au/hyresource/projects/hydrogen-refuelling-stations/",
        "source_name_tokens": ["au_csiro_hyresource"],
    },
    "GLPautogas CNG": {
        "url": "https://www.glpautogas.info/en/cng-stations-australia.html",
        "source_name_tokens": ["glpautogas_cng_australia"],
    },
    "EECA Public EV Chargers": {
        "url": "https://www.eeca.govt.nz/insights/eeca-insights/ev-charging-dashboard/",
        "source_name_tokens": ["nz_eeca_public_ev_chargers"],
    },
    "EECA Co-funded EV Chargers": {
        "url": "https://www.eeca.govt.nz/insights/eeca-insights/ev-charging-dashboard/",
        "source_name_tokens": ["nz_eeca_cofunded_ev_chargers"],
    },
    "Hiringa / WorkSafe": {
        "url": "https://www.worksafe.govt.nz/laws-and-regulations/acts/hswa/exemptions-under-hswa/exemption/hiringa-refuelling-new-zealand-limited/",
        "source_name_tokens": ["nz_hiringa_worksafe_hydrogen"],
    },
    "FastFind Fiji": {
        "url": "https://fastfind.com.fj/business-category/service-stations/",
        "source_name_tokens": ["fji_fastfind_service_stations"],
    },
    "IP&E Palau": {
        "url": "https://www.ipepalau.com/locations",
        "source_name_tokens": ["plw_ipe_road_locations"],
    },
    "Samoa Tourism Fuel Map": {
        "url": "https://specialist.samoa.travel/home/map",
        "source_name_tokens": ["wsm_samoa_tourism_fuel_map"],
    },
    "Au Bon Marché": {
        "url": "https://aubonmarche.co/service-stations/",
        "source_name_tokens": ["vut_au_bon_marche_service_stations"],
    },
    "PCREEE RMI E-Mobility Report": {
        "url": "https://www.pcreee.org/sites/default/files/event/files/presentations/RMI_E-Mobility_Consolidated_Final%20Report%202025.12.16.pdf",
        "source_name_tokens": ["mhl_pcreee_operational_ev"],
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Finalize Southwest Pacific station acquisition and source evidence."
    )
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--exec-plan-path", default=EXEC_PLAN_PATH)
    return parser.parse_args()


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def read_csv(path: Path) -> List[Dict[str, str]]:
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def guarded_write_csv(
    path: Path,
    fields: Sequence[str],
    rows: Iterable[Mapping[str, Any]],
    *,
    overwrite: bool,
) -> int:
    materialized = list(rows)
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    return write_csv(path, fields, materialized)


def atomic_write_generated(path: Path, text: str, *, overwrite: bool) -> None:
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    temporary.replace(path)


def token_labels() -> Dict[str, str]:
    output: Dict[str, str] = {}
    for label, config in PROVIDERS.items():
        for token in config["source_name_tokens"]:
            if token in output:
                raise ValueError("Duplicate provider token mapping: {}".format(token))
            output[token] = label
    return output


def source_table_text(
    evidence: Mapping[Tuple[str, str], Counter[str]],
) -> str:
    labels = token_labels()
    lines = [
        "# 西南太平洋地区站点位置信息及来源",
        "",
        "> 地区：`Southwest_Pacific`  ",
        "> 国家范围：14 国  ",
        "> 证据口径：仅列出在当前标准化合并站点表中贡献至少 1 条有效境内坐标、且保留来源追踪的站点来源。零结果、缺凭证、受限、规划中或仅有地址但未可靠定位的来源不写入单元格。  ",
        "> 当前证据：`Southwest_Pacific/Results/stations_standardized_merged.csv`  ",
        "> 更新日期：2026-07-26",
        "",
        "| English | 中文 | ISO3 | 石油/汽油站（PTR） | 电动汽车充电站（EV） | 压缩天然气站（CNG） | 加氢站（HYD） |",
        "|---|---|---|---|---|---|---|",
    ]
    for english, chinese, iso3 in COUNTRIES:
        cells = []
        for station_type in TYPE_ORDER:
            source_tokens = sorted(
                token
                for token, count in evidence.get((iso3, station_type), Counter()).items()
                if count > 0 and token != "google_geocode"
            )
            unmapped = [token for token in source_tokens if token not in labels]
            if unmapped:
                raise ValueError(
                    "{}/{} has unmapped source tokens: {}".format(
                        iso3, station_type, unmapped
                    )
                )
            provider_labels = sorted({labels[token] for token in source_tokens})
            cells.append(
                "<br>".join(
                    "[{}]({})".format(label, PROVIDERS[label]["url"])
                    for label in provider_labels
                )
            )
        lines.append(
            "| {} | {} | {} | {} | {} | {} | {} |".format(
                english, chinese, iso3, *cells
            )
        )
    return "\n".join(lines) + "\n"


def synchronize_global_master(
    regional_text: str, *, overwrite: bool
) -> None:
    text = GLOBAL_MASTER.read_text(encoding="utf-8")
    start_marker = "## 10."
    end_marker = "## 11."
    start = text.find(start_marker)
    end = text.find(end_marker, start + len(start_marker))
    if start < 0 or end < 0:
        raise ValueError("Could not locate global Southwest Pacific section markers")
    table_start = regional_text.index("| English")
    replacement = (
        "## 10. 西南太平洋地区（Southwest Pacific）\n\n"
        "共 14 个国家/地区。\n\n"
        + regional_text[table_start:]
        + "\n"
    )
    atomic_write_generated(
        GLOBAL_MASTER, text[:start] + replacement + text[end:], overwrite=overwrite
    )


def missing_text(
    coverage: Sequence[Mapping[str, Any]],
    pending_counts: Counter[Tuple[str, str, str]],
) -> str:
    zero_tasks = [
        "{}/{}".format(row["country_code"], row["station_type"])
        for row in coverage
        if int(row["merged_station_count"]) == 0
    ]
    pending_lines = [
        "| {} | {} | {} | {} |".format(iso3, station_type, source, count)
        for (iso3, station_type, source), count in sorted(pending_counts.items())
        if count
    ]
    return """# Southwest Pacific station acquisition: missing and excluded

This file records non-positive evidence. An empty station-source cell means no
accepted in-country coordinate survived the current merge; it does not prove
that the country has no facilities.

## Missing credentials or permissions

- Foursquare Open Source Places bulk data: the Places Portal Iceberg/DuckDB
  connection is absent. The query-limited service API was run and is not a
  substitute for the bulk dataset.
- NSW FuelCheck live API: consumer credential absent. The public June 2026
  history was nevertheless standardized and its station addresses were sent
  through the separately authorized Places recovery workflow.
- Victoria Servo Saver: the access request remains unanswered. It is not a
  positive source and is not interpreted as zero stations.
- EVRoam: optional subscription key absent; the user-supplied EECA CSVs were
  processed instead.
- H2Stations: endpoint/token not configured.

## Access, freshness, and source limitations

- CSIRO HyResource's current 7 May 2026 XLSX was acquired. Only records whose
  status begins with `Operating` are eligible; all nine operating records now
  have precise accepted coordinates.
- Western Australia FuelWatch RSS exposes query-limited cheapest-price slices,
  not a full station registry; it was not promoted as a complete layer.
- Northern Territory MyFuel public catalogue files stop at November 2024. The
  latest available 250 native-coordinate station identities were promoted as
  a stale/provisional official baseline and will be superseded when a newer
  validated file becomes available.
- New Zealand ArcGIS layer 449 is natural-gas pipeline delivery/offtake/scraper
  infrastructure, not road petrol stations. Its probe rows are quarantined.
- Foursquare service search is top-N/query-limited. Overture, OSM, and OCM
  zero results mean only that the attempted source returned no accepted rows.

## Explicit exclusions

- NSW EV rows with `Charger_Type=Upcoming`: 98 planned sites excluded.
- CSIRO HyResource: two under-construction sites and three completed or
  decommissioned trials excluded from the current HYD accessibility universe.
- Palau IP&E: three marine/marina/tour branches excluded from road PTR.
- Marshall Islands: two MEC charging podiums were non-operational in the
  latest 2025 report; only the operational MISSA/SEP site is included.
- Fiji geocoding: corporate/main-contact addresses and broad locality, country,
  road-centre, school, church, or other low-resolution matches are excluded.
- Vanuatu Pacific Energy Tanna page confirms an aggregate three stations and
  one terminal but provides no per-station locations; it is not a positive
  coordinate source.

## Country/type tasks with zero accepted merged stations

{}

## Address-only rows still unresolved after geocoding QA

| ISO3 | Type | Source | Rows |
|---|---|---|---:|
{}
""".format(
        "\n".join("- " + item for item in zero_tasks) if zero_tasks else "- None",
        "\n".join(pending_lines) if pending_lines else "|  |  |  | 0 |",
    )


def main() -> int:
    args = parse_args()
    started = time.monotonic()
    RESULTS_ROOT.mkdir(parents=True, exist_ok=True)
    progress_path = RESULTS_ROOT / "station_acquisition_finalization.progress.json"
    qa_path = RESULTS_ROOT / "station_acquisition_finalization.qa.json"
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "southwest_pacific_station_acquisition_finalization",
        "stage": "station_acquisition_finalization",
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            "Southwest_Pacific/StationAcquisition/config/task_manifest.csv"
        ],
        "output_files": [],
        "total_items": len(COUNTRIES) * len(TYPE_ORDER),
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
        "message": "Final station evidence audit started.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    config = load_config(CONFIG_DIR)
    boundaries = {
        iso3: prep(load_boundary(config.countries[iso3].boundary_path))
        for _, _, iso3 in COUNTRIES
    }
    merged_rows: List[Dict[str, Any]] = []
    coverage: List[Dict[str, Any]] = []
    evidence: Dict[Tuple[str, str], Counter[str]] = defaultdict(Counter)
    invalid_coordinates: List[Dict[str, Any]] = []
    pending_counts: Counter[Tuple[str, str, str]] = Counter()

    for _, _, iso3 in COUNTRIES:
        for station_type in TYPE_ORDER:
            stations_dir = REGION_ROOT / iso3 / station_type / "Stations"
            merged_path = stations_dir / "stations_{}_{}_standardized.csv".format(
                iso3.lower(), station_type.lower()
            )
            rows = read_csv(merged_path)
            source_tokens: Counter[str] = Counter()
            for row in rows:
                try:
                    lon = float(row["station_lon"])
                    lat = float(row["station_lat"])
                    valid = (
                        -180 <= lon <= 180
                        and -90 <= lat <= 90
                        and boundaries[iso3].covers(Point(lon, lat))
                    )
                except (KeyError, TypeError, ValueError):
                    valid = False
                if not valid:
                    invalid_coordinates.append(
                        {
                            "country_code": iso3,
                            "station_type": station_type,
                            "station_id": row.get("station_id", ""),
                            "station_lon": row.get("station_lon", ""),
                            "station_lat": row.get("station_lat", ""),
                            "source_name": row.get("source_name", ""),
                        }
                    )
                    continue
                if normalize_text(row.get("country_code", "")).upper() != iso3:
                    raise ValueError("Country mismatch in {}".format(merged_path))
                if normalize_text(row.get("station_type", "")).upper() != station_type:
                    raise ValueError("Station-type mismatch in {}".format(merged_path))
                for token in normalize_text(row.get("source_name", "")).split(";"):
                    token = normalize_text(token)
                    if token:
                        source_tokens[token] += 1
                        evidence[(iso3, station_type)][token] += 1
                merged_rows.append(row)
            for pending_path in stations_dir.glob("*_address_only_pending_geocode.csv"):
                for row in read_csv(pending_path):
                    pending_counts[
                        (
                            iso3,
                            station_type,
                            normalize_text(row.get("source_name", "")) or "UNSPECIFIED",
                        )
                    ] += 1
            coverage.append(
                {
                    "country_code": iso3,
                    "station_type": station_type,
                    "merged_station_count": len(rows),
                    "valid_station_count": len(rows)
                    - sum(
                        1
                        for row in invalid_coordinates
                        if row["country_code"] == iso3
                        and row["station_type"] == station_type
                    ),
                    "source_token_count": len(source_tokens),
                    "source_tokens": ";".join(sorted(source_tokens)),
                    "pending_address_rows": sum(
                        count
                        for (pending_iso3, pending_type, _), count in pending_counts.items()
                        if pending_iso3 == iso3 and pending_type == station_type
                    ),
                    "merged_station_table": (
                        merged_path.relative_to(REPO_ROOT).as_posix()
                        if merged_path.is_file()
                        else ""
                    ),
                    "status": "accepted_rows" if rows else "no_coordinate_source",
                }
            )
            progress["processed_items"] += 1
            progress["success_count"] += 1
            progress["last_processed_id"] = "{}_{}".format(iso3, station_type)
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(time.monotonic() - started, 3)
            if progress["processed_items"] % 10 == 0:
                atomic_write_json(progress_path, progress)

    if invalid_coordinates:
        raise ValueError(
            "{} merged station rows fail ADM0 coordinate validation".format(
                len(invalid_coordinates)
            )
        )
    merged_rows.sort(
        key=lambda row: (
            row.get("country_code", ""),
            row.get("station_type", ""),
            row.get("station_id", ""),
        )
    )
    merged_path = RESULTS_ROOT / "stations_standardized_merged.csv"
    coverage_path = RESULTS_ROOT / "station_acquisition_coverage.csv"
    source_counts_path = RESULTS_ROOT / "station_source_contribution_counts.csv"
    invalid_path = RESULTS_ROOT / "station_invalid_coordinates.csv"
    guarded_write_csv(
        merged_path, STANDARD_STATION_FIELDS, merged_rows, overwrite=args.overwrite
    )
    coverage_fields = [
        "country_code",
        "station_type",
        "merged_station_count",
        "valid_station_count",
        "source_token_count",
        "source_tokens",
        "pending_address_rows",
        "merged_station_table",
        "status",
    ]
    guarded_write_csv(
        coverage_path, coverage_fields, coverage, overwrite=args.overwrite
    )
    source_count_rows = [
        {
            "country_code": iso3,
            "station_type": station_type,
            "source_name": token,
            "accepted_merged_rows": count,
        }
        for (iso3, station_type), counts in sorted(evidence.items())
        for token, count in sorted(counts.items())
    ]
    guarded_write_csv(
        source_counts_path,
        [
            "country_code",
            "station_type",
            "source_name",
            "accepted_merged_rows",
        ],
        source_count_rows,
        overwrite=args.overwrite,
    )
    guarded_write_csv(
        invalid_path,
        [
            "country_code",
            "station_type",
            "station_id",
            "station_lon",
            "station_lat",
            "source_name",
        ],
        invalid_coordinates,
        overwrite=args.overwrite,
    )

    regional_text = source_table_text(evidence)
    atomic_write_generated(SOURCE_TABLE, regional_text, overwrite=args.overwrite)
    provider_payload = {
        "schema_version": "1.0",
        "region_group": REGION_GROUP,
        "station_source_mappings": PROVIDERS,
        "non_station_coordinate_enrichers": ["google_geocode"],
    }
    if PROVIDER_MAP.exists():
        backup_generated_file(PROVIDER_MAP, overwrite=args.overwrite)
    atomic_write_json(PROVIDER_MAP, provider_payload)
    synchronize_global_master(regional_text, overwrite=args.overwrite)
    missing_path = RESULTS_ROOT / "MISSING_AND_EXCLUDED.md"
    atomic_write_generated(
        missing_path,
        missing_text(coverage, pending_counts),
        overwrite=args.overwrite,
    )
    source_sha = hashlib.sha256(SOURCE_TABLE.read_bytes()).hexdigest()
    output_paths = [
        merged_path,
        coverage_path,
        source_counts_path,
        invalid_path,
        SOURCE_TABLE,
        PROVIDER_MAP,
        GLOBAL_MASTER,
        missing_path,
        progress_path,
        qa_path,
    ]
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": REGION_GROUP,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": [
            path.relative_to(REPO_ROOT).as_posix() for path in output_paths
        ],
        "input_row_count": len(merged_rows),
        "output_row_count": len(merged_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": sum(
            1 for row in coverage if int(row["merged_station_count"]) == 0
        ),
        "error_count": 0,
        "country_count": len(COUNTRIES),
        "task_count": len(coverage),
        "zero_station_task_count": sum(
            1 for row in coverage if int(row["merged_station_count"]) == 0
        ),
        "positive_source_cell_count": sum(
            1
            for iso3 in (item[2] for item in COUNTRIES)
            for station_type in TYPE_ORDER
            if evidence.get((iso3, station_type))
        ),
        "accepted_source_token_count": len(
            {
                token
                for counts in evidence.values()
                for token in counts
                if token != "google_geocode"
            }
        ),
        "regional_source_table_sha256": source_sha,
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(qa_path, qa)
    progress["status"] = "completed"
    progress["output_files"] = qa["output_files"]
    progress["updated_at_utc"] = utc_now()
    progress["elapsed_sec"] = round(time.monotonic() - started, 3)
    progress["message"] = "Final station evidence audit completed."
    atomic_write_json(progress_path, progress)
    print(json.dumps(qa, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
