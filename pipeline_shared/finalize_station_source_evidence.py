from __future__ import annotations

import argparse
import csv
import json
import re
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
TYPE_ORDER = ("PTR", "EV", "CNG", "HYD")
LEGACY_TYPE_HEADERS = {
    "PTR": "油",
    "EV": "电",
    "CNG": "气",
    "HYD": "氢",
}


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


def guarded_csv(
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


def guarded_text(path: Path, text: str, *, overwrite: bool) -> None:
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    temporary.replace(path)


def split_markdown_row(line: str) -> List[str]:
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def global_country_rows(global_master: Path, heading: str) -> List[Tuple[str, str, str]]:
    text = global_master.read_text(encoding="utf-8")
    marker = "## " + heading
    start = text.find(marker)
    if start < 0:
        raise ValueError("Global master heading not found: {}".format(marker))
    remainder = text[start + len(marker) :]
    match = re.search(r"\n##\s+", remainder)
    section = remainder[: match.start()] if match else remainder
    lines = section.splitlines()
    header_index = next(
        (
            index
            for index, line in enumerate(lines)
            if line.lstrip().startswith("|")
            and "English" in split_markdown_row(line)
            and "中文" in split_markdown_row(line)
            and any(
                cell == "ISO3" or cell.endswith(" ISO3")
                for cell in split_markdown_row(line)
            )
        ),
        -1,
    )
    if header_index < 0:
        raise ValueError("Country table not found in global section")
    rows: List[Tuple[str, str, str]] = []
    for line in lines[header_index + 2 :]:
        if not line.lstrip().startswith("|"):
            break
        cells = split_markdown_row(line)
        if len(cells) < 3:
            continue
        rows.append((cells[0], cells[1], cells[2]))
    return rows


def provider_metadata(
    path: Path,
) -> Tuple[
    Dict[str, str],
    Dict[str, Mapping[str, Any]],
    set[str],
]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    providers = dict(payload.get("station_source_mappings") or {})
    labels: Dict[str, str] = {}
    for label, config in providers.items():
        for token in config.get("source_name_tokens") or []:
            if token in labels:
                raise ValueError("Duplicate provider token mapping: {}".format(token))
            labels[str(token)] = str(label)
    enrichers = {
        normalize_text(value)
        for value in payload.get("non_station_coordinate_enrichers") or []
        if normalize_text(value)
    }
    return labels, providers, enrichers


def station_identity_source_tokens(
    value: Any, enrichers: set[str]
) -> Tuple[str, ...]:
    return tuple(
        token
        for token in (
            normalize_text(part)
            for part in normalize_text(value).split(";")
        )
        if token and token not in enrichers
    )


def documented_adm0_exception(row: Mapping[str, Any]) -> bool:
    try:
        attributes = json.loads(
            normalize_text(row.get("source_attributes_json")) or "{}"
        )
    except json.JSONDecodeError:
        return False
    gridserve = attributes.get("boundary_exception")
    if isinstance(gridserve, dict):
        try:
            maximum_m = float(gridserve.get("maximum_distance_m"))
            observed_m = float(gridserve.get("observed_distance_m"))
        except (TypeError, ValueError):
            return False
        return (
            gridserve.get("reason")
            == "GBR_GRIDSERVE_NEAR_COAST_SIMPLIFIED_ADM0"
            and gridserve.get("boundary_path")
            == (
                "Non_EU_European_countries/GBR/MapData/Basemap/"
                "geoboundaries_gbopen_gbr_adm0.geojson"
            )
            and 0 <= observed_m <= maximum_m <= 1000
        )
    nobil = attributes.get("_boundary_exception")
    if isinstance(nobil, dict):
        try:
            maximum = float(nobil.get("maximum_distance_degrees"))
            observed = float(nobil.get("observed_distance_degrees"))
        except (TypeError, ValueError):
            return False
        return (
            nobil.get("method")
            == "preferred_adm0_near_coast_or_island_buffer"
            and 0 <= observed <= maximum <= 0.15
        )
    try:
        observed = float(
            attributes.get("adm0_boundary_exception_distance_degrees")
        )
    except (TypeError, ValueError):
        return False
    reason = attributes.get("adm0_boundary_exception_reason")
    policy = attributes.get("adm0_boundary_exception_policy")
    if policy == "mena_non_osm_are_le_0.08":
        return bool(reason) and 0 < observed <= 0.08
    if policy == "mena_non_osm_non_isr_le_0.02":
        return bool(reason) and 0 < observed <= 0.02
    return (
        reason
        == "trusted_canadian_source_within_0.02_degrees_of_coarse_adm0"
        and 0 < observed <= 0.02
    )


def source_table_text(
    *,
    region_group: str,
    countries: Sequence[Tuple[str, str, str]],
    evidence: Mapping[Tuple[str, str], Counter[str]],
    labels: Mapping[str, str],
    providers: Mapping[str, Mapping[str, Any]],
    merged_path: Path,
) -> str:
    lines = [
        "# {} 地区站点位置信息及来源".format(region_group),
        "",
        "> 地区：`{}`  ".format(region_group),
        "> 国家范围：{} 个  ".format(len(countries)),
        "> 证据口径：仅列出在当前标准化合并站点表中贡献至少 1 条有效境内坐标、且保留来源追溯的站点来源。零结果、缺凭证、受限、规划中或只有地址但未可靠定位的来源不写入单元格。  ",
        "> Google Places Text Search 只负责坐标补全，来源仍归于原始官方/运营商名录。  ",
        "> 当前证据：`{}`  ".format(merged_path.relative_to(REPO_ROOT).as_posix()),
        "> 更新时间：{}".format(datetime.now().date().isoformat()),
        "",
        "| English | 中文 | ISO3 | 石油/汽油站（PTR） | 电动汽车充电站（EV） | 压缩天然气站（CNG） | 加氢站（HYD） |",
        "|---|---|---|---|---|---|---|",
    ]
    for english, chinese, iso3 in countries:
        cells: List[str] = []
        for station_type in TYPE_ORDER:
            tokens = sorted(
                token
                for token, count in evidence.get((iso3, station_type), Counter()).items()
                if count > 0
            )
            unmapped = [token for token in tokens if token not in labels]
            if unmapped:
                raise ValueError(
                    "{}/{} has unmapped source tokens: {}".format(
                        iso3, station_type, unmapped
                    )
                )
            provider_labels = sorted({labels[token] for token in tokens})
            cells.append(
                "<br>".join(
                    "[{}]({})".format(label, providers[label]["url"])
                    for label in provider_labels
                )
            )
        lines.append(
            "| {} | {} | {} | {} | {} | {} | {} |".format(
                english, chinese, iso3, *cells
            )
        )
    return "\n".join(lines) + "\n"


def station_type_indices(header: Sequence[str]) -> Dict[str, int]:
    """Return station-type column positions for canonical or legacy headers."""

    indices: Dict[str, int] = {}
    for station_type in TYPE_ORDER:
        matches = [
            index
            for index, cell in enumerate(header)
            if station_type in cell
            or cell.strip() == LEGACY_TYPE_HEADERS[station_type]
        ]
        if len(matches) != 1:
            raise ValueError(
                "Expected exactly one {} column; found {} in {}".format(
                    station_type, len(matches), list(header)
                )
            )
        indices[station_type] = matches[0]
    return indices


def synchronize_global_master(
    *,
    global_master: Path,
    global_heading: str,
    regional_text: str,
    overwrite: bool,
    allow_subset: bool = False,
) -> None:
    """Replace one global section's source cells from the generated regional table.

    Regional tables use the canonical PTR, EV, CNG, HYD order.  Global sections
    may still use the legacy EV, PTR, CNG, HYD order or may already have been
    migrated to canonical headers.  Resolve both tables from their headers so
    the operation changes only the matching evidence cells.
    """

    text = global_master.read_text(encoding="utf-8")
    marker = "## " + global_heading
    start = text.find(marker)
    if start < 0:
        raise ValueError("Global master heading not found: {}".format(marker))
    next_heading = re.search(r"\n##\s+", text[start + len(marker) :])
    end = (
        start + len(marker) + next_heading.start()
        if next_heading
        else len(text)
    )
    section = text[start:end]
    section_lines = section.splitlines()
    header_index = next(
        (
            index
            for index, line in enumerate(section_lines)
            if line.lstrip().startswith("|")
            and "English" in split_markdown_row(line)
            and len(split_markdown_row(line)) == 7
        ),
        -1,
    )
    if header_index < 0 or header_index + 1 >= len(section_lines):
        raise ValueError("Global section country table not found")
    global_header_cells = split_markdown_row(section_lines[header_index])
    global_type_indices = station_type_indices(global_header_cells)

    regional_rows: Dict[str, List[str]] = {}
    regional_lines = regional_text.splitlines()
    regional_header = next(
        index
        for index, line in enumerate(regional_lines)
        if line.lstrip().startswith("|")
        and "English" in split_markdown_row(line)
        and len(split_markdown_row(line)) == 7
    )
    regional_header_cells = split_markdown_row(regional_lines[regional_header])
    regional_type_indices = station_type_indices(regional_header_cells)
    for line in regional_lines[regional_header + 2 :]:
        if not line.lstrip().startswith("|"):
            break
        cells = split_markdown_row(line)
        if len(cells) != 7:
            raise ValueError("Malformed regional source row: {}".format(line))
        regional_rows[cells[2]] = cells

    global_iso3: List[str] = []
    row_end = header_index + 2
    while row_end < len(section_lines) and section_lines[row_end].lstrip().startswith("|"):
        cells = split_markdown_row(section_lines[row_end])
        if len(cells) != 7:
            raise ValueError(
                "Malformed global source row: {}".format(section_lines[row_end])
            )
        iso3 = cells[2]
        global_iso3.append(iso3)
        if iso3 not in regional_rows:
            if allow_subset:
                row_end += 1
                continue
            raise ValueError("Regional source table is missing {}".format(iso3))
        regional = regional_rows[iso3]
        updated = list(cells)
        for station_type in TYPE_ORDER:
            updated[global_type_indices[station_type]] = regional[
                regional_type_indices[station_type]
            ]
        section_lines[row_end] = "| {} |".format(" | ".join(updated))
        row_end += 1
    global_scope = set(global_iso3)
    regional_scope = set(regional_rows)
    scopes_valid = (
        regional_scope.issubset(global_scope)
        if allow_subset
        else regional_scope == global_scope
    )
    if not scopes_valid:
        raise ValueError(
            "Regional/global ISO3 scope differs: regional={} global={}".format(
                sorted(regional_scope), sorted(global_scope)
            )
        )

    replacement = "\n".join(section_lines)
    if section.endswith("\n"):
        replacement += "\n"
    guarded_text(
        global_master,
        text[:start] + replacement + text[end:],
        overwrite=overwrite,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region-group", required=True)
    parser.add_argument("--global-heading", required=True)
    parser.add_argument("--global-master", type=Path, default=Path("全球分区国家清单_整合版.md"))
    parser.add_argument("--source-table", type=Path)
    parser.add_argument("--provider-map", type=Path)
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument("--sync-global", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument(
        "--allow-global-subset",
        action="store_true",
        help=(
            "Allow configured countries to be an explicit subset of the "
            "matching global section; unconfigured rows are preserved."
        ),
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started = time.monotonic()
    region_root = REPO_ROOT / args.region_group
    config_dir = region_root / "StationAcquisition" / "config"
    results_root = region_root / "Results"
    source_table = (
        REPO_ROOT / args.source_table
        if args.source_table
        else region_root / "Sources" / "位置信息及来源.md"
    )
    provider_map = (
        REPO_ROOT / args.provider_map
        if args.provider_map
        else region_root / "Sources" / "source_inventory_provider_map.json"
    )
    global_master = REPO_ROOT / args.global_master
    merged_path = results_root / "stations_standardized_merged.csv"
    coverage_path = results_root / "station_acquisition_coverage.csv"
    progress_path = results_root / "station_source_evidence.progress.json"
    qa_path = results_root / "station_source_evidence.qa.json"
    config = load_config(config_dir)
    configured = set(config.countries)
    global_countries = global_country_rows(global_master, args.global_heading)
    global_scope = {iso3 for _, _, iso3 in global_countries}
    scope_valid = (
        bool(configured) and configured.issubset(global_scope)
        if args.allow_global_subset
        else configured == global_scope
    )
    if not scope_valid:
        raise ValueError(
            "Config/global country mismatch: config={} global={}".format(
                sorted(configured), sorted(global_scope)
            )
        )
    countries = [
        country for country in global_countries if country[2] in configured
    ]
    labels, providers, enrichers = provider_metadata(provider_map)
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "{}_station_source_evidence".format(args.region_group.lower()),
        "stage": "station_source_evidence_finalization",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            (config_dir / "task_manifest.csv").relative_to(REPO_ROOT).as_posix(),
            provider_map.relative_to(REPO_ROOT).as_posix(),
        ],
        "output_files": [],
        "total_items": len(countries) * len(TYPE_ORDER),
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
        "message": "Station source evidence finalization started.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    boundaries = {
        iso3: prep(load_boundary(config.countries[iso3].boundary_path))
        for _, _, iso3 in countries
    }
    merged_rows: List[Dict[str, Any]] = []
    coverage: List[Dict[str, Any]] = []
    evidence: Dict[Tuple[str, str], Counter[str]] = defaultdict(Counter)
    invalid: List[Dict[str, Any]] = []
    boundary_exception_count = 0
    for _, _, iso3 in countries:
        for station_type in TYPE_ORDER:
            path = (
                region_root
                / iso3
                / station_type
                / "Stations"
                / "stations_{}_{}_standardized.csv".format(
                    iso3.lower(), station_type.lower()
                )
            )
            rows = read_csv(path)
            valid_count = 0
            source_tokens: Counter[str] = Counter()
            task_station_ids: set[str] = set()
            for row in rows:
                try:
                    lon = float(row["station_lon"])
                    lat = float(row["station_lat"])
                    strict_valid = (
                        -180 <= lon <= 180
                        and -90 <= lat <= 90
                        and boundaries[iso3].covers(Point(lon, lat))
                    )
                    boundary_exception = (
                        -180 <= lon <= 180
                        and -90 <= lat <= 90
                        and not strict_valid
                        and documented_adm0_exception(row)
                    )
                    valid = strict_valid or boundary_exception
                except (KeyError, TypeError, ValueError):
                    valid = False
                    boundary_exception = False
                if not valid:
                    invalid.append(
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
                if boundary_exception:
                    boundary_exception_count += 1
                if normalize_text(row.get("country_code")).upper() != iso3:
                    raise ValueError("Country mismatch in {}".format(path))
                if normalize_text(row.get("station_type")).upper() != station_type:
                    raise ValueError("Station-type mismatch in {}".format(path))
                station_id = normalize_text(row.get("station_id"))
                if not station_id or station_id in task_station_ids:
                    raise ValueError(
                        "Blank or duplicate station_id in {}: {!r}".format(
                            path, station_id
                        )
                    )
                task_station_ids.add(station_id)
                valid_count += 1
                merged_rows.append(row)
                for token in station_identity_source_tokens(
                    row.get("source_name"), enrichers
                ):
                    source_tokens[token] += 1
                    evidence[(iso3, station_type)][token] += 1
            coverage.append(
                {
                    "country_code": iso3,
                    "station_type": station_type,
                    "merged_station_count": len(rows),
                    "valid_station_count": valid_count,
                    "source_token_count": len(source_tokens),
                    "source_tokens": ";".join(sorted(source_tokens)),
                    "merged_station_table": (
                        path.relative_to(REPO_ROOT).as_posix() if path.is_file() else ""
                    ),
                    "status": "accepted_rows" if valid_count else "no_coordinate_source",
                }
            )
            progress["processed_items"] += 1
            progress["success_count"] += 1
            progress["last_processed_id"] = "{}_{}".format(iso3, station_type)
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(time.monotonic() - started, 3)
            if progress["processed_items"] % 10 == 0:
                atomic_write_json(progress_path, progress)
    if invalid:
        raise ValueError(
            "{} merged station rows fail ADM0 validation".format(len(invalid))
        )
    merged_rows.sort(
        key=lambda row: (
            row.get("country_code", ""),
            row.get("station_type", ""),
            row.get("station_name", ""),
            row.get("station_lon", ""),
            row.get("station_lat", ""),
            row.get("station_id", ""),
        )
    )
    guarded_csv(
        merged_path,
        STANDARD_STATION_FIELDS,
        merged_rows,
        overwrite=args.overwrite,
    )
    guarded_csv(
        coverage_path,
        [
            "country_code",
            "station_type",
            "merged_station_count",
            "valid_station_count",
            "source_token_count",
            "source_tokens",
            "merged_station_table",
            "status",
        ],
        coverage,
        overwrite=args.overwrite,
    )
    regional_text = source_table_text(
        region_group=args.region_group,
        countries=countries,
        evidence=evidence,
        labels=labels,
        providers=providers,
        merged_path=merged_path,
    )
    guarded_text(source_table, regional_text, overwrite=args.overwrite)
    outputs = [merged_path, coverage_path, source_table]
    if args.sync_global:
        synchronize_global_master(
            global_master=global_master,
            global_heading=args.global_heading,
            regional_text=regional_text,
            overwrite=args.overwrite,
            allow_subset=args.allow_global_subset,
        )
        outputs.append(global_master)
    progress["status"] = "completed"
    progress["updated_at_utc"] = utc_now()
    progress["elapsed_sec"] = round(time.monotonic() - started, 3)
    progress["output_files"] = [
        path.relative_to(REPO_ROOT).as_posix() for path in outputs
    ]
    progress["message"] = "Station source evidence finalization completed."
    atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": progress["output_files"],
        "input_row_count": sum(int(row["merged_station_count"]) for row in coverage),
        "output_row_count": len(merged_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "documented_adm0_boundary_exception_count": boundary_exception_count,
        "duplicate_count": 0,
        "warning_count": sum(1 for row in coverage if row["status"] == "no_coordinate_source"),
        "error_count": 0,
        "notes": [
            "Regional positive source cells were generated only from current merged provenance.",
            "Google Places coordinate enrichment retains original source_name attribution.",
        ],
        "country_count": len(countries),
        "task_count": len(coverage),
        "positive_task_count": sum(
            1 for row in coverage if row["status"] == "accepted_rows"
        ),
        "source_link_count": sum(
            len(
                {
                    labels[token]
                    for token in counter
                    if token in labels and counter[token] > 0
                }
            )
            for counter in evidence.values()
        ),
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(qa_path, qa)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
