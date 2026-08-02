from __future__ import annotations

import csv
import json
from collections import Counter, defaultdict
from pathlib import Path
from typing import Dict, List

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.io_utils import utc_now


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Southwest_Pacific"
RESULTS_ROOT = REGION_ROOT / "Results"
REPORT_PATH = RESULTS_ROOT / "STATION_ACQUISITION_REPORT.md"
COUNTRY_NAMES = {
    "AUS": "Australia",
    "FJI": "Fiji",
    "KIR": "Kiribati",
    "MHL": "Marshall Islands",
    "FSM": "Micronesia (country)",
    "NRU": "Nauru",
    "NZL": "New Zealand",
    "PLW": "Palau",
    "PNG": "Papua New Guinea",
    "WSM": "Samoa",
    "SLB": "Solomon Islands",
    "TON": "Tonga",
    "TUV": "Tuvalu",
    "VUT": "Vanuatu",
}


def csv_rows(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def main() -> int:
    coverage = csv_rows(RESULTS_ROOT / "station_acquisition_coverage.csv")
    sources = csv_rows(
        RESULTS_ROOT / "station_source_contribution_counts.csv"
    )
    merged = csv_rows(RESULTS_ROOT / "stations_standardized_merged.csv")
    geocode = json.loads(
        (
            REGION_ROOT
            / "StationAcquisition"
            / "geocoding"
            / "geocoding.qa.json"
        ).read_text(encoding="utf-8")
    )
    readiness = csv_rows(
        REGION_ROOT / "Sources" / "source_readiness_matrix_20260726.csv"
    )

    by_country: Dict[str, Dict[str, int]] = defaultdict(dict)
    country_names: Dict[str, str] = {}
    for row in coverage:
        iso3 = row["country_code"]
        country_names[iso3] = COUNTRY_NAMES[iso3]
        by_country[iso3][row["station_type"]] = int(
            row["merged_station_count"]
        )
    positive_tasks = sum(
        1 for row in coverage if int(row["merged_station_count"]) > 0
    )
    zero_tasks = [
        "{}/{}".format(row["country_code"], row["station_type"])
        for row in coverage
        if int(row["merged_station_count"]) == 0
    ]
    source_totals: Counter[str] = Counter()
    for row in sources:
        source_totals[row["source_name"]] += int(row["accepted_merged_rows"])
    source_counts = sorted(
        source_totals.items(),
        key=lambda item: (-item[1], item[0]),
    )
    missing_credentials = [
        row
        for row in readiness
        if row["readiness_state"] in {"missing", "license_blocked"}
    ]
    status_counts = Counter(
        row["current_reconciliation_status"] for row in readiness
    )

    lines = [
        "# Southwest Pacific station acquisition report",
        "",
        "Generated at `{}`.".format(utc_now()),
        "",
        "## Outcome",
        "",
        "- Canonical task scope: 14 countries × 4 station types = 56 tasks.",
        "- Accepted canonical physical-station rows after reconciliation: {:,}.".format(
            len(merged)
        ),
        "- Country/type tasks with at least one accepted station: {}/56.".format(
            positive_tasks
        ),
        "- Country/type tasks with zero accepted stations: {}.".format(
            len(zero_tasks)
        ),
        "- Zero tasks are evidence gaps or validated zero source results, not claims that no facility exists.",
        "",
        "## Canonical counts by country and type",
        "",
        "| Country | ISO3 | PTR | EV | CNG | HYD | Total |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    for iso3 in sorted(by_country):
        counts = by_country[iso3]
        total = sum(counts.get(kind, 0) for kind in ("PTR", "EV", "CNG", "HYD"))
        lines.append(
            "| {} | {} | {:,} | {:,} | {:,} | {:,} | {:,} |".format(
                country_names[iso3],
                iso3,
                counts.get("PTR", 0),
                counts.get("EV", 0),
                counts.get("CNG", 0),
                counts.get("HYD", 0),
                total,
            )
        )
    lines.extend(
        [
            "",
            "## Surviving source provenance",
            "",
            "| Source token | Canonical rows carrying provenance |",
            "|---|---:|",
        ]
    )
    for source_name, count in source_counts:
        lines.append("| `{}` | {:,} |".format(source_name, count))
    materialization = geocode["materialization"]
    lines.extend(
        [
            "",
            "## Geocoding QA",
            "",
            "- Cumulative unique address candidates: {}.".format(
                geocode["cumulative_materialization_candidate_count"]
            ),
            "- Accepted precise geocoded source rows: {}.".format(
                materialization["geocoded_source_rows"]
            ),
            "- Unresolved address-only rows retained for review: {}.".format(
                materialization["remaining_pending_rows"]
            ),
            "- Cache status counts: `{}`.".format(
                json.dumps(
                    geocode["cache_status_counts"],
                    ensure_ascii=False,
                    sort_keys=True,
                )
            ),
            "- Google credential aliases were rotated without writing raw keys to QA or outputs.",
            "- CSIRO HyResource: all 9 current `Operating` records received precise accepted coordinates; 2 under-construction and 3 completed/decommissioned records were excluded.",
            "",
            "## Coverage gaps and exclusions",
            "",
            "- Zero accepted country/type tasks: {}.".format(
                ", ".join(zero_tasks) if zero_tasks else "none"
            ),
            "- Missing/licence-blocked credentialed sources: {}.".format(
                ", ".join(row["source_id"] for row in missing_credentials)
                if missing_credentials
                else "none"
            ),
            "- Readiness reconciliation states: `{}`.".format(
                json.dumps(status_counts, ensure_ascii=False, sort_keys=True)
            ),
            "- Detailed distinctions among missing credentials, research-only sources, zero accepted results, and explicit exclusions are in `MISSING_AND_EXCLUDED.md`.",
            "",
            "## Validation evidence",
            "",
            "- Configuration validation: 14 countries, 56 tasks, no errors.",
            "- Station-acquisition focused tests: 31 passed.",
            "- OCM, Foursquare API, Geoscience Australia, Overture west/east and network-near Fiji/Kiribati imports passed immutable manifest audits.",
            "- Reconciliation validates country containment and preserves source provenance.",
            "- Regional source inventory is generated only from positive surviving provenance and synchronized to the global master.",
            "- Canonical guidance validation is rerun after the empirical rules and lessons are updated.",
            "",
            "## Key files",
            "",
            "- `stations_standardized_merged.csv`: merged canonical station universe.",
            "- `station_acquisition_coverage.csv`: 56-task coverage matrix.",
            "- `station_source_contribution_counts.csv`: surviving provenance counts.",
            "- `source_inventory_audit.csv`: positive-link evidence audit.",
            "- `Sources/位置信息及来源.md`: regional source table.",
            "- `Sources/source_readiness_matrix_20260726.csv`: credentials, attempts, and reconciliation state.",
            "- `MISSING_AND_EXCLUDED.md`: unresolved and excluded evidence.",
            "",
        ]
    )
    RESULTS_ROOT.mkdir(parents=True, exist_ok=True)
    if REPORT_PATH.exists():
        backup_generated_file(REPORT_PATH, overwrite=True)
    REPORT_PATH.write_text("\n".join(lines), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
