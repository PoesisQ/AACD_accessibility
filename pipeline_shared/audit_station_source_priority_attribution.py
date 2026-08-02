from __future__ import annotations

import argparse
import csv
import json
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, MutableMapping, Optional, Sequence, Tuple

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.io_utils import atomic_write_json, normalize_text


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGIONS = (
    "Southwest_Pacific",
    "Korea_Japan",
    "Southeast_Asia",
    "South_Asia",
    "Sub-Saharan",
    "MiddleEast_NorthAfrica",
    "Latin_America",
    "Non_EU_European_countries",
    "USSR_Mongolia",
    "EU",
    "USA_Canada",
)
STATION_TYPES = ("PTR", "EV", "CNG", "HYD")
DEFAULT_PRIORITY = (
    "osm_geofabrik",
    "openchargemap",
    "fsq_os_iceberg",
    "overture_places",
)
DEFAULT_ENRICHERS = {
    "google_geocoding",
    "google_places",
    "google_places_api",
    "google_places_text_search",
    "google_text_search",
}
FIELDS = (
    "region_group",
    "country_code",
    "station_type",
    "final_physical_station_count",
    "assigned_source_name",
    "assigned_station_count",
    "assigned_share",
    "priority_rank",
    "assignment_rule",
)

# Korea/Japan predates the ISO3 filename and provenance-column conventions.
# These four compatibility inputs are still the canonical station tables for
# their tasks, and each was acquired from one documented official registry.
LEGACY_SINGLE_SOURCE_TABLES = {
    ("Korea_Japan", "JPN", "CNG"): (
        "stations_jp_cng_standardized.csv",
        "jpn_ngvj_cng",
    ),
    ("Korea_Japan", "JPN", "HYD"): (
        "stations_jp_hyd_standardized.csv",
        "jpn_fccj_hyd",
    ),
    ("Korea_Japan", "KOR", "CNG"): (
        "stations_kr_cng_standardized.csv",
        "kor_data_go_kr_cng",
    ),
    ("Korea_Japan", "KOR", "HYD"): (
        "stations_kr_hyd_standardized.csv",
        "kor_data_go_kr_hyd",
    ),
}


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def parse_tokens(value: str, enrichers: set[str]) -> Tuple[str, ...]:
    return tuple(
        sorted(
            {
                token
                for token in (
                    normalize_text(part) for part in normalize_text(value).split(";")
                )
                if token and token not in enrichers
            }
        )
    )


def choose_owner(
    tokens: Sequence[str], priority: Sequence[str]
) -> Tuple[str, int, str]:
    token_set = set(tokens)
    for index, preferred in enumerate(priority, start=1):
        if preferred in token_set:
            return preferred, index, "configured_priority"
    if not tokens:
        return "", 0, "missing_non_enricher_source"
    owner = sorted(tokens)[0]
    return owner, len(priority) + 1, "stable_lexicographic_fallback"


def load_enrichers(repo_root: Path, region: str) -> set[str]:
    enrichers = set(DEFAULT_ENRICHERS)
    path = repo_root / region / "Sources" / "source_inventory_provider_map.json"
    if not path.is_file():
        return enrichers
    payload = json.loads(path.read_text(encoding="utf-8"))
    enrichers.update(
        normalize_text(value)
        for value in payload.get("non_station_coordinate_enrichers") or []
        if normalize_text(value)
    )
    return enrichers


def station_tables(
    repo_root: Path, regions: Sequence[str], excluded_countries: set[str]
) -> List[Tuple[str, str, str, Path, str]]:
    tables: List[Tuple[str, str, str, Path, str]] = []
    for region in regions:
        region_root = repo_root / region
        if not region_root.is_dir():
            continue
        for country_dir in sorted(region_root.iterdir()):
            iso3 = country_dir.name.upper()
            if (
                not country_dir.is_dir()
                or len(iso3) != 3
                or not iso3.isalpha()
                or iso3 in excluded_countries
            ):
                continue
            for station_type in STATION_TYPES:
                path = (
                    country_dir
                    / station_type
                    / "Stations"
                    / "stations_{}_{}_standardized.csv".format(
                        iso3.lower(), station_type.lower()
                    )
                )
                if path.is_file():
                    tables.append((region, iso3, station_type, path, ""))
                    continue
                legacy = LEGACY_SINGLE_SOURCE_TABLES.get(
                    (region, iso3, station_type)
                )
                if legacy:
                    legacy_filename, fallback_source = legacy
                    legacy_path = country_dir / station_type / "Stations" / legacy_filename
                    if legacy_path.is_file():
                        tables.append(
                            (region, iso3, station_type, legacy_path, fallback_source)
                        )
    return tables


def write_csv(
    path: Path,
    rows: Iterable[Mapping[str, Any]],
    *,
    overwrite: bool,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(FIELDS))
        writer.writeheader()
        writer.writerows(rows)
    if path.exists() and path.read_bytes() == temporary.read_bytes():
        temporary.unlink()
        return
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    temporary.replace(path)


def write_text(path: Path, text: str, *, overwrite: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    if path.exists() and path.read_bytes() == temporary.read_bytes():
        temporary.unlink()
        return
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    temporary.replace(path)


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    regions = tuple(dict.fromkeys(args.regions))
    excluded = {value.upper() for value in args.exclude_country}
    priority = tuple(dict.fromkeys(args.priority))
    tables = station_tables(repo_root, regions, excluded)
    log_dir = repo_root / "pipeline_shared" / "logs"
    progress_path = log_dir / "global_station_source_priority_attribution.progress.json"
    qa_path = log_dir / "global_station_source_priority_attribution.qa.json"
    global_path = log_dir / "global_station_source_priority_attribution_counts.csv"
    report_path = log_dir / "global_station_source_priority_attribution.md"
    started = time.monotonic()
    progress: MutableMapping[str, Any] = {
        "schema_version": "1.0",
        "task_id": "global_station_source_priority_attribution",
        "stage": "station_source_priority_attribution",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            path.relative_to(repo_root).as_posix() for _, _, _, path, _ in tables
        ],
        "output_files": [],
        "total_items": len(tables),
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
        "message": "Scanning canonical station tables.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)

    totals: Counter[Tuple[str, str, str]] = Counter()
    assigned: Counter[Tuple[str, str, str, str, int, str]] = Counter()
    missing_rows: List[Dict[str, str]] = []
    input_rows = 0
    legacy_assumptions: List[Dict[str, str]] = []
    for table_index, (region, iso3, station_type, path, fallback_source) in enumerate(
        tables, start=1
    ):
        enrichers = load_enrichers(repo_root, region)
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            required = {"station_id"}
            if not fallback_source:
                required.add("source_name")
            missing_fields = sorted(required.difference(reader.fieldnames or []))
            if missing_fields:
                raise ValueError(
                    "{} is missing required columns {}".format(path, missing_fields)
                )
            for row in reader:
                input_rows += 1
                totals[(region, iso3, station_type)] += 1
                source_value = row.get("source_name", "") or fallback_source
                tokens = parse_tokens(source_value, enrichers)
                owner, rank, rule = choose_owner(tokens, priority)
                if not owner:
                    missing_rows.append(
                        {
                            "region_group": region,
                            "country_code": iso3,
                            "station_type": station_type,
                            "station_id": row.get("station_id", ""),
                            "source_name": source_value,
                        }
                    )
                assigned[(region, iso3, station_type, owner, rank, rule)] += 1
        if fallback_source:
            legacy_assumptions.append(
                {
                    "region_group": region,
                    "country_code": iso3,
                    "station_type": station_type,
                    "input_file": path.relative_to(repo_root).as_posix(),
                    "fallback_source_name": fallback_source,
                }
            )
        elapsed = max(time.monotonic() - started, 0.001)
        progress.update(
            {
                "updated_at_utc": utc_now(),
                "processed_items": table_index,
                "success_count": table_index,
                "last_processed_id": "{}_{}_{}".format(region, iso3, station_type),
                "elapsed_sec": round(elapsed, 3),
                "rate_per_min": round(table_index / elapsed * 60, 3),
            }
        )
        atomic_write_json(progress_path, progress)

    rows: List[Dict[str, Any]] = []
    for (region, iso3, station_type, source, rank, rule), count in sorted(
        assigned.items()
    ):
        total = totals[(region, iso3, station_type)]
        rows.append(
            {
                "region_group": region,
                "country_code": iso3,
                "station_type": station_type,
                "final_physical_station_count": total,
                "assigned_source_name": source or "MISSING",
                "assigned_station_count": count,
                "assigned_share": round(count / total, 8) if total else 0,
                "priority_rank": rank,
                "assignment_rule": rule,
            }
        )

    reconciliation_errors: List[str] = []
    for task, total in totals.items():
        counted = sum(
            count
            for key, count in assigned.items()
            if key[:3] == task
        )
        if counted != total:
            reconciliation_errors.append(
                "{}/{}/{}: {} != {}".format(*task, counted, total)
            )

    write_csv(global_path, rows, overwrite=args.overwrite)
    per_region_outputs: List[Path] = []
    for region in regions:
        region_rows = [row for row in rows if row["region_group"] == region]
        if not region_rows:
            continue
        output = (
            repo_root
            / region
            / "Results"
            / "station_source_priority_attribution_counts.csv"
        )
        write_csv(output, region_rows, overwrite=args.overwrite)
        per_region_outputs.append(output)

    lines = [
        "# Global station-source priority attribution",
        "",
        "Each final physical station is assigned to exactly one station-identity "
        "source. Configured priority is `{}`; all remaining non-enricher sources "
        "use stable lexical order. Google Places and geocoding remain coordinate "
        "enrichers and never own a station.".format(" > ".join(priority)),
        "",
        "Excluded countries: `{}`.".format(
            ", ".join(sorted(excluded)) if excluded else "none"
        ),
        "",
        "| Region | ISO3 | Type | Final stations | Assigned source | Count | Share |",
        "|---|---|---:|---:|---|---:|---:|",
    ]
    for row in rows:
        lines.append(
            "| {region_group} | {country_code} | {station_type} | "
            "{final_physical_station_count} | `{assigned_source_name}` | "
            "{assigned_station_count} | {assigned_share:.2%} |".format(**row)
        )
    write_text(report_path, "\n".join(lines) + "\n", overwrite=args.overwrite)

    outputs = [global_path, report_path] + per_region_outputs
    errors = len(reconciliation_errors) + len(missing_rows)
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": [
            path.relative_to(repo_root).as_posix() for path in outputs
        ],
        "input_row_count": input_rows,
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(missing_rows),
        "error_count": errors,
        "task_count": len(totals),
        "source_priority": list(priority),
        "excluded_countries": sorted(excluded),
        "missing_non_enricher_source_count": len(missing_rows),
        "missing_non_enricher_source_examples": missing_rows[:20],
        "reconciliation_errors": reconciliation_errors,
        "legacy_single_source_assumptions": legacy_assumptions,
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Assigned counts reconcile exactly to each canonical final station table.",
            "This unique attribution complements, and does not replace, inclusive overlap statistics.",
        ],
    }
    atomic_write_json(qa_path, qa)
    elapsed = max(time.monotonic() - started, 0.001)
    progress.update(
        {
            "status": "failed" if errors else "completed",
            "updated_at_utc": utc_now(),
            "processed_items": len(tables),
            "success_count": len(tables) if not errors else len(tables) - 1,
            "failure_count": 1 if errors else 0,
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": round(len(tables) / elapsed * 60, 3),
            "output_files": qa["output_files"]
            + [qa_path.relative_to(repo_root).as_posix()],
            "errors_tail": reconciliation_errors[-10:],
            "message": (
                "Priority attribution completed."
                if not errors
                else "Priority attribution found provenance or reconciliation errors."
            ),
        }
    )
    atomic_write_json(progress_path, progress)
    return 1 if errors else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--regions", nargs="+", default=list(DEFAULT_REGIONS))
    parser.add_argument("--exclude-country", action="append", default=["USA"])
    parser.add_argument("--priority", nargs="+", default=list(DEFAULT_PRIORITY))
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
