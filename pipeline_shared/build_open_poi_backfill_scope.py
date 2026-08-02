from __future__ import annotations

import argparse
import ast
import csv
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

import yaml

from pipeline_shared.station_acquisition.io_utils import sha256_file, utc_now, write_csv


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT = REPO_ROOT / "pipeline_shared" / "config" / "open_poi_backfill_scope.csv"
STATION_TYPES = ("PTR", "EV", "CNG", "HYD")
HISTORICAL_REGIONS = (
    "MiddleEast_NorthAfrica",
    "Korea_Japan",
    "USA_Canada",
    "Latin_America",
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
    "Sub-Saharan",
    "USSR_Mongolia",
    "Non_EU_European_countries",
    "EU",
)
BASELINE_REGIONS = (
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
    "Sub-Saharan",
    "USSR_Mongolia",
    "Non_EU_European_countries",
    "EU",
)
SOURCE_TYPES = {
    "fsq_os_iceberg": ("PTR", "EV"),
    "osm_geofabrik": STATION_TYPES,
    "open_charge_map": ("EV",),
    "overture_places": ("PTR", "EV"),
}
SOURCE_FILENAME_TOKENS = {
    # Query-limited fsq_places_api tables are a different source and must not
    # be mistaken for the complete OS Places snapshot.
    "fsq_os_iceberg": ("fsq_os", "foursquare_iceberg"),
    "osm_geofabrik": ("osm",),
    "open_charge_map": ("ocm", "open_charge_map", "openchargemap"),
    "overture_places": ("overture",),
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument(
        "--region",
        action="append",
        choices=HISTORICAL_REGIONS,
        help="Limit scope generation to one or more exact region groups.",
    )
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def load_yaml_countries(path: Path) -> Dict[str, Tuple[str, str]]:
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    return {
        str(row["iso3"]).upper(): (str(row["iso2"]).upper(), str(row["name"]))
        for row in payload["countries"]
    }


def load_python_literal_mapping(
    path: Path, variable_name: str
) -> Dict[str, Tuple[str, str]]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        if not isinstance(node, ast.AnnAssign):
            continue
        if not isinstance(node.target, ast.Name) or node.target.id != variable_name:
            continue
        value = ast.literal_eval(node.value)
        return {
            str(iso3).upper(): (str(values[0]).upper(), str(values[1]))
            for iso3, values in value.items()
        }
    raise ValueError("Could not find literal {} in {}".format(variable_name, path))


def countries_for_region(region_group: str) -> Dict[str, Tuple[str, str]]:
    yaml_path = (
        REPO_ROOT
        / region_group
        / "StationAcquisition"
        / "config"
        / "countries.yaml"
    )
    if yaml_path.exists():
        countries = load_yaml_countries(yaml_path)
    elif region_group == "Non_EU_European_countries":
        countries = load_python_literal_mapping(
            REPO_ROOT / "pipeline_shared" / "non_eu_europe_generate_simpoints.py",
            "COUNTRIES",
        )
    elif region_group == "EU":
        countries = load_python_literal_mapping(
            REPO_ROOT / "pipeline_shared" / "eu_generate_simpoints.py", "COUNTRIES"
        )
    elif region_group == "MiddleEast_NorthAfrica":
        countries = load_python_literal_mapping(
            REPO_ROOT / "pipeline_shared" / "mena_regenerate_simpoints.py",
            "COUNTRIES",
        )
    elif region_group == "USA_Canada":
        countries = load_python_literal_mapping(
            REPO_ROOT / "pipeline_shared" / "usa_canada_generate_simpoints.py",
            "COUNTRIES",
        )
    elif region_group == "Korea_Japan":
        countries = {
            "JPN": ("JP", "Japan"),
            "KOR": ("KR", "South Korea"),
        }
    else:
        raise ValueError("No country authority found for {}".format(region_group))
    disk_iso3 = {
        path.name
        for path in (REPO_ROOT / region_group).iterdir()
        if path.is_dir() and len(path.name) == 3 and path.name.isupper()
    }
    if set(countries) != disk_iso3:
        raise ValueError(
            "{} country scope mismatch: metadata_only={}, disk_only={}".format(
                region_group,
                sorted(set(countries) - disk_iso3),
                sorted(disk_iso3 - set(countries)),
            )
        )
    return countries


def boundary_path(region_group: str, iso3: str) -> Path:
    candidates = sorted(
        (
            REPO_ROOT
            / region_group
            / iso3
            / "MapData"
            / "Basemap"
        ).glob("*adm0*.geojson")
    )
    if not candidates:
        raise FileNotFoundError("Missing ADM0 boundary for {}/{}".format(region_group, iso3))
    return candidates[0]


def csv_rows(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return max(0, sum(1 for _ in csv.reader(handle)) - 1)


def existing_source_files(
    region_group: str, iso3: str, station_type: str, source_id: str
) -> List[Path]:
    station_dir = (
        REPO_ROOT / region_group / iso3 / station_type / "Stations"
    )
    if not station_dir.exists():
        return []
    tokens = SOURCE_FILENAME_TOKENS[source_id]
    output = []
    canonical_name = "stations_{}_{}_standardized.csv".format(
        iso3.lower(), station_type.lower()
    )
    for path in station_dir.glob("*.csv"):
        lower = path.name.lower()
        if lower == canonical_name:
            continue
        if any(token in lower for token in tokens) and "standardized" in lower:
            output.append(path)
    return sorted(set(output))


def build_rows(regions: Sequence[str] = HISTORICAL_REGIONS) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    generated_at = utc_now()
    for region_group in regions:
        countries = countries_for_region(region_group)
        for iso3, (iso2, country_name) in sorted(countries.items()):
            adm0 = boundary_path(region_group, iso3)
            for source_id, station_types in SOURCE_TYPES.items():
                if source_id != "fsq_os_iceberg" and region_group not in BASELINE_REGIONS:
                    continue
                for station_type in station_types:
                    existing = existing_source_files(
                        region_group, iso3, station_type, source_id
                    )
                    rows.append(
                        {
                            "region_group": region_group,
                            "country_iso3": iso3,
                            "country_iso2": iso2,
                            "country_name": country_name,
                            "facility_type": station_type,
                            "source_id": source_id,
                            "scope_reason": (
                                "historical_fsq_os_backfill"
                                if source_id == "fsq_os_iceberg"
                                else "southwest_pacific_onward_open_baseline"
                            ),
                            "boundary_path": repo_rel(adm0),
                            "boundary_sha256": sha256_file(adm0),
                            "existing_source_paths": ";".join(
                                repo_rel(path) for path in existing
                            ),
                            "existing_source_rows": sum(
                                csv_rows(path) for path in existing
                            ),
                            "generated_at_utc": generated_at,
                        }
                    )
    return rows


def main() -> None:
    args = parse_args()
    output = args.output.resolve()
    if output.exists() and not args.overwrite:
        raise FileExistsError(
            "Refusing to overwrite scope without --overwrite: {}".format(output)
        )
    regions = tuple(args.region or HISTORICAL_REGIONS)
    rows = build_rows(regions)
    fields = [
        "region_group",
        "country_iso3",
        "country_iso2",
        "country_name",
        "facility_type",
        "source_id",
        "scope_reason",
        "boundary_path",
        "boundary_sha256",
        "existing_source_paths",
        "existing_source_rows",
        "generated_at_utc",
    ]
    write_csv(output, fields, rows)
    region_country_count = len(
        {(row["region_group"], row["country_iso3"]) for row in rows}
    )
    unique_iso3_count = len({row["country_iso3"] for row in rows})
    print(
        "Wrote {} rows for {} region-country targets ({} unique ISO3) to {}".format(
            len(rows),
            region_country_count,
            unique_iso3_count,
            repo_rel(output),
        )
    )


if __name__ == "__main__":
    main()
