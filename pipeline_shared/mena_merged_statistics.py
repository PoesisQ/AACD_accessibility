from __future__ import annotations

import csv
import json
import re
from collections import defaultdict
from pathlib import Path
from typing import DefaultDict, Dict, Iterable, List, Tuple

import pandas as pd
import shapefile


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_GROUP = "MiddleEast_NorthAfrica"
LOG_DIR = REPO_ROOT / "Pipeline_shared" / "logs"

OSM_COUNTS_CSV = LOG_DIR / "mena_osm_station_counts.csv"
OSM_ISSUES_CSV = LOG_DIR / "mena_osm_issues.csv"

BREAKDOWN_CSV = LOG_DIR / "mena_merged_source_breakdown.csv"
SUMMARY_CSV = LOG_DIR / "mena_merged_country_type_summary.csv"
GEOCODING_CSV = LOG_DIR / "mena_geocoding_needed_summary.csv"
ISSUES_CSV = LOG_DIR / "mena_special_issues_summary.csv"

COUNTRY_NAMES = {
    "DZA": "Algeria",
    "LBY": "Libya",
    "MAR": "Morocco",
    "TUN": "Tunisia",
    "ESH": "Western Sahara",
    "BHR": "Bahrain",
    "EGY": "Egypt",
    "IRN": "Iran",
    "IRQ": "Iraq",
    "ISR": "Israel",
    "JOR": "Jordan",
    "KWT": "Kuwait",
    "LBN": "Lebanon",
    "OMN": "Oman",
    "PSE": "Palestine",
    "QAT": "Qatar",
    "SAU": "Saudi Arabia",
    "SYR": "Syria",
    "TUR": "Turkey",
    "ARE": "United Arab Emirates",
    "YEM": "Yemen",
}

SOURCE_BREAKDOWN_FIELDS = [
    "country_code",
    "country_name",
    "station_type",
    "data_status",
    "source_name",
    "row_count",
    "needs_geocoding",
    "notes",
]

SUMMARY_FIELDS = [
    "country_code",
    "country_name",
    "station_type",
    "coordinate_rows",
    "address_only_rows",
    "coordinate_source_count",
    "address_only_source_count",
    "issue_count",
]

ISSUE_FIELDS = [
    "country_code",
    "country_name",
    "station_type",
    "source_name",
    "issue_type",
    "detail",
]


def write_csv(path: Path, fieldnames: List[str], rows: Iterable[Dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    row_list = list(rows)
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(row_list)


def add_breakdown(
    rows: List[Dict[str, object]],
    *,
    country_code: str,
    station_type: str,
    data_status: str,
    source_name: str,
    row_count: int,
    notes: str = "",
) -> None:
    rows.append(
        {
            "country_code": country_code,
            "country_name": COUNTRY_NAMES[country_code],
            "station_type": station_type,
            "data_status": data_status,
            "source_name": source_name,
            "row_count": int(row_count),
            "needs_geocoding": "yes" if data_status == "address_only" else "no",
            "notes": notes,
        }
    )


def count_csv_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        next(reader, None)
        return sum(1 for _ in reader)


def load_osm_breakdown(rows: List[Dict[str, object]], issues: List[Dict[str, object]]) -> None:
    with OSM_COUNTS_CSV.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            add_breakdown(
                rows,
                country_code=row["country_code"],
                station_type=row["station_type"],
                data_status="coordinate",
                source_name="OSM",
                row_count=int(row["deduped_rows"]),
                notes=f"source_package={row['source_package'] or 'missing'}",
            )
    with OSM_ISSUES_CSV.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            issues.append(
                {
                    "country_code": row["country_code"],
                    "country_name": row["country_name"],
                    "station_type": row["station_type"],
                    "source_name": "OSM",
                    "issue_type": row["issue_type"],
                    "detail": row["issue_message"],
                }
            )


def load_chargemap_breakdown(rows: List[Dict[str, object]]) -> None:
    path = REPO_ROOT / "UniversalDataSource" / "EV" / "Chargemap" / "Stations" / "chargemap_mena_ev_stations_raw.csv"
    df = pd.read_csv(path, usecols=["country_code"])
    counts = df["country_code"].fillna("").astype(str).value_counts().to_dict()
    for country_code, count in sorted(counts.items()):
        if country_code in COUNTRY_NAMES:
            add_breakdown(
                rows,
                country_code=country_code,
                station_type="EV",
                data_status="coordinate",
                source_name="Chargemap",
                row_count=int(count),
            )


def load_address_only_breakdown(rows: List[Dict[str, object]], issues: List[Dict[str, object]]) -> None:
    address_sources = [
        (
            REPO_ROOT / REGION_GROUP / "JOR" / "PTR" / "Stations" / "manaseer_jordan_ptr_stations_raw.csv",
            "JOR",
            "PTR",
            "Jordan Manaseer",
            "",
        ),
        (
            REPO_ROOT / REGION_GROUP / "LBY" / "PTR" / "Stations" / "libya_oil_lby_ptr_stations_raw.csv",
            "LBY",
            "PTR",
            "Libya Oil",
            "",
        ),
        (
            REPO_ROOT / REGION_GROUP / "KWT" / "PTR" / "Stations" / "oula_kwt_ptr_stations_raw.csv",
            "KWT",
            "PTR",
            "Oula",
            "",
        ),
    ]
    for path, country_code, station_type, source_name, notes in address_sources:
        add_breakdown(
            rows,
            country_code=country_code,
            station_type=station_type,
            data_status="address_only",
            source_name=source_name,
            row_count=count_csv_rows(path),
            notes=notes,
        )

    # Electromaps
    electromaps = REPO_ROOT / "UniversalDataSource" / "EV" / "Electromaps" / "Stations" / "electromaps_mena_ev_stations_raw.csv"
    df = pd.read_csv(electromaps, usecols=["country_code"])
    for country_code, count in df["country_code"].fillna("").astype(str).value_counts().items():
        if country_code in COUNTRY_NAMES:
            add_breakdown(
                rows,
                country_code=country_code,
                station_type="EV",
                data_status="address_only",
                source_name="Electromaps",
                row_count=int(count),
            )

    # PlaceToPlug
    placetoplug = REPO_ROOT / "UniversalDataSource" / "EV" / "PlaceToPlug" / "Stations" / "placetoplug_mena_ev_stations_raw.csv"
    df = pd.read_csv(placetoplug, usecols=["country_code"])
    for country_code, count in df["country_code"].fillna("").astype(str).value_counts().items():
        if country_code in COUNTRY_NAMES:
            add_breakdown(
                rows,
                country_code=country_code,
                station_type="EV",
                data_status="address_only",
                source_name="PlaceToPlug",
                row_count=int(count),
                notes="Known noisy crawl; rows still need source-level QA before geocoding.",
            )
            issues.append(
                {
                    "country_code": country_code,
                    "country_name": COUNTRY_NAMES[country_code],
                    "station_type": "EV",
                    "source_name": "PlaceToPlug",
                    "issue_type": "source_quality_warning",
                    "detail": "Known noisy crawl with likely non-station rows mixed in.",
                }
            )


def parse_bahrain_manual(rows: List[Dict[str, object]]) -> None:
    bahrain_dir = REPO_ROOT / REGION_GROUP / "巴林"
    ev_md = (bahrain_dir / "EV.md").read_text(encoding="utf-8", errors="replace")
    petrol_md = (bahrain_dir / "petrol.md").read_text(encoding="utf-8", errors="replace")

    # BAPCO text-only pairs
    bapco_text = ev_md.split("# from GOEV", 1)[0]
    bapco_lines = [line.strip() for line in bapco_text.splitlines() if line.strip() and not line.strip().startswith("#")]
    bapco_pairs = []
    for index in range(0, len(bapco_lines), 2):
        if index + 1 < len(bapco_lines):
            bapco_pairs.append((bapco_lines[index], bapco_lines[index + 1]))

    # petrol.md repeating name/address/opening-hours blocks
    petrol_lines = [line.strip() for line in petrol_md.splitlines() if line.strip()]
    petrol_pairs = []
    index = 0
    while index < len(petrol_lines):
        name = petrol_lines[index]
        address = petrol_lines[index + 1] if index + 1 < len(petrol_lines) else ""
        petrol_pairs.append((name, address))
        index += 3

    ptr_unique = {(name.strip().lower(), addr.strip().lower()) for name, addr in bapco_pairs + petrol_pairs if name or addr}
    add_breakdown(
        rows,
        country_code="BHR",
        station_type="PTR",
        data_status="address_only",
        source_name="Bahrain Manual Markdown",
        row_count=len(ptr_unique),
        notes="Merged exact name+address pairs from BAPCO and petrol.md text-only entries.",
    )

    # GOEV coordinate blocks
    goev_blocks = re.findall(r"Coordinates:\s*([-0-9.]+)\s*,\s*([-0-9.]+)", ev_md, flags=re.I)
    add_breakdown(
        rows,
        country_code="BHR",
        station_type="EV",
        data_status="coordinate",
        source_name="Bahrain GOEV Manual Markdown",
        row_count=len(goev_blocks),
    )


def parse_israel_manual(rows: List[Dict[str, object]]) -> None:
    israel_dir = REPO_ROOT / REGION_GROUP / "以色列"
    petrol_xlsx = israel_dir / "Israel_petrol.xlsx"
    petrol_df = pd.read_excel(petrol_xlsx)
    # Last two columns are lon/lat in the inspected file.
    coord_mask = pd.to_numeric(petrol_df.iloc[:, -1], errors="coerce").notna() & pd.to_numeric(petrol_df.iloc[:, -2], errors="coerce").notna()
    add_breakdown(
        rows,
        country_code="ISR",
        station_type="PTR",
        data_status="coordinate",
        source_name="Israel Petrol XLSX",
        row_count=int(coord_mask.sum()),
    )

    shp_path = israel_dir / "_tmp_israel_ev_extract" / "AGG_CHARGE_STATIONS.shp"
    reader = shapefile.Reader(str(shp_path))
    add_breakdown(
        rows,
        country_code="ISR",
        station_type="EV",
        data_status="coordinate",
        source_name="Israel EV Shapefile",
        row_count=len(reader),
        notes="Projected coordinates present in shapefile geometry.",
    )


def load_special_issues(issues: List[Dict[str, object]]) -> None:
    issues.append(
        {
            "country_code": "SAU",
            "country_name": COUNTRY_NAMES["SAU"],
            "station_type": "PTR",
            "source_name": "Aramco",
            "issue_type": "crawl_failed",
            "detail": "TLS/SSL handshake failure against www.aramcostation.com prevented raw extraction in the current environment.",
        }
    )
    issues.append(
        {
            "country_code": "MENA",
            "country_name": "MENA",
            "station_type": "EV",
            "source_name": "ChargePoint",
            "issue_type": "no_station_data",
            "detail": "ChargePoint only produced diagnostics; no station dataset was extracted due access restrictions/403 behavior.",
        }
    )
    issues.append(
        {
            "country_code": "MENA",
            "country_name": "MENA",
            "station_type": "PTR|EV|CNG|HYD",
            "source_name": "OSM",
            "issue_type": "partial_geometry_support",
            "detail": "OSM extractor skipped amenity=fuel and amenity=charging_station relations; current pass only materialized nodes and centroided ways.",
        }
    )


def summarize(breakdown_rows: List[Dict[str, object]], issue_rows: List[Dict[str, object]]) -> Tuple[List[Dict[str, object]], List[Dict[str, object]]]:
    summary_map: DefaultDict[Tuple[str, str], Dict[str, object]] = defaultdict(
        lambda: {
            "coordinate_rows": 0,
            "address_only_rows": 0,
            "coordinate_sources": set(),
            "address_only_sources": set(),
            "issue_count": 0,
        }
    )
    for row in breakdown_rows:
        key = (row["country_code"], row["station_type"])
        bucket = summary_map[key]
        if row["data_status"] == "coordinate":
            bucket["coordinate_rows"] += int(row["row_count"])
            bucket["coordinate_sources"].add(row["source_name"])
        elif row["data_status"] == "address_only":
            bucket["address_only_rows"] += int(row["row_count"])
            bucket["address_only_sources"].add(row["source_name"])

    for row in issue_rows:
        key = (row["country_code"], row["station_type"])
        summary_map[key]["issue_count"] += 1

    summary_rows: List[Dict[str, object]] = []
    geocoding_rows: List[Dict[str, object]] = []
    all_keys = sorted(summary_map.keys())
    for country_code, station_type in all_keys:
        bucket = summary_map[(country_code, station_type)]
        summary_row = {
            "country_code": country_code,
            "country_name": COUNTRY_NAMES.get(country_code, country_code),
            "station_type": station_type,
            "coordinate_rows": bucket["coordinate_rows"],
            "address_only_rows": bucket["address_only_rows"],
            "coordinate_source_count": len(bucket["coordinate_sources"]),
            "address_only_source_count": len(bucket["address_only_sources"]),
            "issue_count": bucket["issue_count"],
        }
        summary_rows.append(summary_row)
        if bucket["address_only_rows"] > 0:
            geocoding_rows.append(summary_row.copy())
    return summary_rows, geocoding_rows


def main() -> None:
    breakdown_rows: List[Dict[str, object]] = []
    issue_rows: List[Dict[str, object]] = []

    load_osm_breakdown(breakdown_rows, issue_rows)
    load_chargemap_breakdown(breakdown_rows)
    load_address_only_breakdown(breakdown_rows, issue_rows)
    parse_bahrain_manual(breakdown_rows)
    parse_israel_manual(breakdown_rows)
    load_special_issues(issue_rows)

    summary_rows, geocoding_rows = summarize(breakdown_rows, issue_rows)

    write_csv(BREAKDOWN_CSV, SOURCE_BREAKDOWN_FIELDS, breakdown_rows)
    write_csv(SUMMARY_CSV, SUMMARY_FIELDS, summary_rows)
    write_csv(GEOCODING_CSV, SUMMARY_FIELDS, geocoding_rows)
    write_csv(ISSUES_CSV, ISSUE_FIELDS, issue_rows)

    print(json.dumps(
        {
            "breakdown_csv": str(BREAKDOWN_CSV),
            "summary_csv": str(SUMMARY_CSV),
            "geocoding_csv": str(GEOCODING_CSV),
            "issues_csv": str(ISSUES_CSV),
            "breakdown_rows": len(breakdown_rows),
            "summary_rows": len(summary_rows),
            "geocoding_rows": len(geocoding_rows),
            "issue_rows": len(issue_rows),
        },
        ensure_ascii=False,
        indent=2,
    ))


if __name__ == "__main__":
    main()
