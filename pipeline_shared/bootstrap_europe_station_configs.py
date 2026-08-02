from __future__ import annotations

import argparse
import csv
from pathlib import Path
from typing import Dict, Iterable, Mapping, Sequence, Tuple

import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
PLAN_PATH = ".agent/plans/active/2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
FACILITY_TYPES = ("PTR", "EV", "CNG", "HYD")


Country = Tuple[str, str, str, str]


REGIONS: Dict[str, Sequence[Country]] = {
    "Non_EU_European_countries": (
        ("ALB", "AL", "Albania", "europe/albania"),
        ("AND", "AD", "Andorra", "europe/andorra"),
        ("ARM", "AM", "Armenia", "asia/armenia"),
        ("AZE", "AZ", "Azerbaijan", "asia/azerbaijan"),
        ("BIH", "BA", "Bosnia and Herzegovina", "europe/bosnia-herzegovina"),
        ("CHE", "CH", "Switzerland", "europe/switzerland"),
        ("GBR", "GB", "United Kingdom", "europe/great-britain"),
        ("GEO", "GE", "Georgia", "asia/georgia"),
        ("ISL", "IS", "Iceland", "europe/iceland"),
        ("LIE", "LI", "Liechtenstein", "europe/liechtenstein"),
        ("MCO", "MC", "Monaco", "europe/monaco"),
        ("MKD", "MK", "North Macedonia", "europe/macedonia"),
        ("MNE", "ME", "Montenegro", "europe/montenegro"),
        ("NOR", "NO", "Norway", "europe/norway"),
        ("SMR", "SM", "San Marino", "europe/san-marino"),
        ("SRB", "RS", "Serbia", "europe/serbia"),
        ("TUR", "TR", "Türkiye", "europe/turkey"),
        ("UKR", "UA", "Ukraine", "europe/ukraine"),
    ),
    "EU": (
        ("AUT", "AT", "Austria", "europe/austria"),
        ("BEL", "BE", "Belgium", "europe/belgium"),
        ("BGR", "BG", "Bulgaria", "europe/bulgaria"),
        ("CYP", "CY", "Cyprus", "europe/cyprus"),
        ("CZE", "CZ", "Czechia", "europe/czech-republic"),
        ("DEU", "DE", "Germany", "europe/germany"),
        ("DNK", "DK", "Denmark", "europe/denmark"),
        ("ESP", "ES", "Spain", "europe/spain"),
        ("EST", "EE", "Estonia", "europe/estonia"),
        ("FIN", "FI", "Finland", "europe/finland"),
        ("FRA", "FR", "France", "europe/france"),
        ("GRC", "GR", "Greece", "europe/greece"),
        ("HRV", "HR", "Croatia", "europe/croatia"),
        ("HUN", "HU", "Hungary", "europe/hungary"),
        ("IRL", "IE", "Ireland", "europe/ireland-and-northern-ireland"),
        ("ITA", "IT", "Italy", "europe/italy"),
        ("LTU", "LT", "Lithuania", "europe/lithuania"),
        ("LUX", "LU", "Luxembourg", "europe/luxembourg"),
        ("LVA", "LV", "Latvia", "europe/latvia"),
        ("MLT", "MT", "Malta", "europe/malta"),
        ("NLD", "NL", "Netherlands", "europe/netherlands"),
        ("POL", "PL", "Poland", "europe/poland"),
        ("PRT", "PT", "Portugal", "europe/portugal"),
        ("ROU", "RO", "Romania", "europe/romania"),
        ("SVK", "SK", "Slovakia", "europe/slovakia"),
        ("SVN", "SI", "Slovenia", "europe/slovenia"),
        ("SWE", "SE", "Sweden", "europe/sweden"),
    ),
}


COMMON_SOURCES = {
    "sources": [
        {
            "source_id": "openchargemap",
            "adapter": "openchargemap",
            "countries": ["*"],
            "facility_types": ["EV"],
            "enabled": True,
            "auth_mode": "api_key_header",
            "entry_url": "https://openchargemap.io/develop/api",
            "options": {
                "endpoint": "https://api.openchargemap.io/v3/poi/",
                "reference_endpoint": "https://api.openchargemap.io/v3/referencedata/",
                "maxresults": 100000,
                "min_pause_sec": 1.5,
            },
        },
        {
            "source_id": "fsq_places_api",
            "adapter": "fsq_api",
            "countries": ["*"],
            "facility_types": ["PTR", "EV"],
            "enabled": False,
            "auth_mode": "service_key",
            "entry_url": "https://places-api.foursquare.com/places/search",
            "options": {
                "endpoint": "https://places-api.foursquare.com/places/search",
                "limit": 50,
                "tile_size_deg": 2.5,
                "max_tiles": 2500,
                "partial_network_only": True,
            },
        },
        {
            "source_id": "overture_places",
            "adapter": "overture",
            "countries": ["*"],
            "facility_types": ["PTR", "EV"],
            "enabled": False,
            "auth_mode": "none",
            "entry_url": "https://stac.overturemaps.org/catalog.json",
            "options": {"max_runtime_sec": 5400},
        },
        {
            "source_id": "fsq_os_places",
            "adapter": "fsq_os",
            "countries": ["*"],
            "facility_types": ["PTR", "EV"],
            "enabled": False,
            "auth_mode": "portal_connection",
            "entry_url": (
                "https://docs.foursquare.com/data-products/docs/"
                "access-fsq-os-places"
            ),
        },
    ]
}


def write_text(path: Path, text: str, *, overwrite: bool) -> None:
    if path.exists() and not overwrite:
        raise FileExistsError(
            "{} already exists; pass --overwrite only after reviewing it".format(path)
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    temporary.replace(path)


def write_csv(
    path: Path,
    fields: Iterable[str],
    rows: Iterable[Mapping[str, str]],
    *,
    overwrite: bool,
) -> None:
    if path.exists() and not overwrite:
        raise FileExistsError(
            "{} already exists; pass --overwrite only after reviewing it".format(path)
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fields))
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def bootstrap(region: str, *, overwrite: bool) -> None:
    countries = REGIONS[region]
    config_dir = REPO_ROOT / region / "StationAcquisition" / "config"
    country_rows = []
    for iso3, iso2, name, geofabrik_slug in countries:
        boundary = (
            REPO_ROOT
            / region
            / iso3
            / "MapData"
            / "Basemap"
            / "geoboundaries_gbopen_{}_adm0.geojson".format(iso3.lower())
        )
        if not boundary.exists():
            raise FileNotFoundError(boundary)
        country_rows.append(
            {
                "iso3": iso3,
                "iso2": iso2,
                "name": name,
                "boundary_path": boundary.relative_to(REPO_ROOT).as_posix(),
                "source_url": (
                    "https://download.geofabrik.de/{}-latest.osm.pbf".format(
                        geofabrik_slug
                    )
                ),
                "source_index_url": (
                    "https://download.geofabrik.de/{}.html".format(geofabrik_slug)
                ),
            }
        )
    countries_payload = {
        "region_group": region,
        "region_root": region,
        "run_root": "{}/StationAcquisition/runs".format(region),
        "expected_country_count": len(country_rows),
        "exec_plan_path": PLAN_PATH,
        "countries": country_rows,
    }
    write_text(
        config_dir / "countries.yaml",
        yaml.safe_dump(countries_payload, allow_unicode=True, sort_keys=False),
        overwrite=overwrite,
    )
    write_text(
        config_dir / "sources.yaml",
        yaml.safe_dump(COMMON_SOURCES, allow_unicode=True, sort_keys=False),
        overwrite=overwrite,
    )
    write_text(
        config_dir / "yello_seeds.yaml",
        yaml.safe_dump({"seeds": []}, sort_keys=False),
        overwrite=overwrite,
    )
    write_csv(
        config_dir / "task_manifest.csv",
        ["country_iso3", "facility_type"],
        (
            {"country_iso3": iso3, "facility_type": facility_type}
            for iso3, _, _, _ in countries
            for facility_type in FACILITY_TYPES
        ),
        overwrite=overwrite,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region", choices=tuple(REGIONS), action="append")
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    for region in args.region or tuple(REGIONS):
        bootstrap(region, overwrite=args.overwrite)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
