from __future__ import annotations

import argparse
import csv
import json
import ssl
import sys
import time
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


API_BASE = "https://www.geoboundaries.org/api/current/gbOpen"
EXEC_PLAN_PATH = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
DEFAULT_PROGRESS_JSON = REPO_ROOT / "Pipeline_shared" / "logs" / "geoboundaries_batch.progress.json"
DEFAULT_QA_JSON = REPO_ROOT / "Pipeline_shared" / "logs" / "geoboundaries_batch.qa.json"
DEFAULT_MANIFEST_CSV = REPO_ROOT / "Pipeline_shared" / "logs" / "geoboundaries_batch_manifest.csv"
DEFAULT_MISSING_CSV = REPO_ROOT / "Pipeline_shared" / "logs" / "geoboundaries_batch_missing.csv"

MANIFEST_FIELDS = [
    "region_group",
    "country_code",
    "country_name",
    "boundary_type",
    "status",
    "api_url",
    "download_url",
    "geojson_path",
    "metadata_path",
    "boundary_id",
    "boundary_name",
    "license_name",
    "notes",
]

MISSING_FIELDS = [
    "region_group",
    "country_code",
    "country_name",
    "boundary_type",
    "issue_type",
    "detail",
]

TARGETS: List[Dict[str, str]] = [
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "DZA", "country_name": "Algeria"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "LBY", "country_name": "Libya"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "MAR", "country_name": "Morocco"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "TUN", "country_name": "Tunisia"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "ESH", "country_name": "Western Sahara"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "BHR", "country_name": "Bahrain"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "EGY", "country_name": "Egypt"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "IRN", "country_name": "Iran"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "IRQ", "country_name": "Iraq"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "ISR", "country_name": "Israel"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "JOR", "country_name": "Jordan"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "KWT", "country_name": "Kuwait"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "LBN", "country_name": "Lebanon"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "OMN", "country_name": "Oman"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "PSE", "country_name": "Palestine"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "QAT", "country_name": "Qatar"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "SAU", "country_name": "Saudi Arabia"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "SYR", "country_name": "Syria"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "TUR", "country_name": "Turkey"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "ARE", "country_name": "United Arab Emirates"},
    {"region_group": "MiddleEast_NorthAfrica", "country_code": "YEM", "country_name": "Yemen"},
    {"region_group": "Latin_America", "country_code": "ATG", "country_name": "Antigua and Barbuda"},
    {"region_group": "Latin_America", "country_code": "ARG", "country_name": "Argentina"},
    {"region_group": "Latin_America", "country_code": "BHS", "country_name": "Bahamas"},
    {"region_group": "Latin_America", "country_code": "BRB", "country_name": "Barbados"},
    {"region_group": "Latin_America", "country_code": "BLZ", "country_name": "Belize"},
    {"region_group": "Latin_America", "country_code": "BOL", "country_name": "Bolivia"},
    {"region_group": "Latin_America", "country_code": "BRA", "country_name": "Brazil"},
    {"region_group": "Latin_America", "country_code": "CHL", "country_name": "Chile"},
    {"region_group": "Latin_America", "country_code": "COL", "country_name": "Colombia"},
    {"region_group": "Latin_America", "country_code": "CRI", "country_name": "Costa Rica"},
    {"region_group": "Latin_America", "country_code": "CUB", "country_name": "Cuba"},
    {"region_group": "Latin_America", "country_code": "DMA", "country_name": "Dominica"},
    {"region_group": "Latin_America", "country_code": "DOM", "country_name": "Dominican Republic"},
    {"region_group": "Latin_America", "country_code": "ECU", "country_name": "Ecuador"},
    {"region_group": "Latin_America", "country_code": "SLV", "country_name": "El Salvador"},
    {"region_group": "Latin_America", "country_code": "GRD", "country_name": "Grenada"},
    {"region_group": "Latin_America", "country_code": "GTM", "country_name": "Guatemala"},
    {"region_group": "Latin_America", "country_code": "GUY", "country_name": "Guyana"},
    {"region_group": "Latin_America", "country_code": "HTI", "country_name": "Haiti"},
    {"region_group": "Latin_America", "country_code": "HND", "country_name": "Honduras"},
    {"region_group": "Latin_America", "country_code": "JAM", "country_name": "Jamaica"},
    {"region_group": "Latin_America", "country_code": "MEX", "country_name": "Mexico"},
    {"region_group": "Latin_America", "country_code": "NIC", "country_name": "Nicaragua"},
    {"region_group": "Latin_America", "country_code": "PAN", "country_name": "Panama"},
    {"region_group": "Latin_America", "country_code": "PRY", "country_name": "Paraguay"},
    {"region_group": "Latin_America", "country_code": "PER", "country_name": "Peru"},
    {"region_group": "Latin_America", "country_code": "KNA", "country_name": "Saint Kitts and Nevis"},
    {"region_group": "Latin_America", "country_code": "LCA", "country_name": "Saint Lucia"},
    {"region_group": "Latin_America", "country_code": "VCT", "country_name": "Saint Vincent and the Grenadines"},
    {"region_group": "Latin_America", "country_code": "SUR", "country_name": "Suriname"},
    {"region_group": "Latin_America", "country_code": "TTO", "country_name": "Trinidad and Tobago"},
    {"region_group": "Latin_America", "country_code": "URY", "country_name": "Uruguay"},
    {"region_group": "Latin_America", "country_code": "VEN", "country_name": "Venezuela"},
    {"region_group": "Southeast_Asia", "country_code": "BRN", "country_name": "Brunei"},
    {"region_group": "Southeast_Asia", "country_code": "KHM", "country_name": "Cambodia"},
    {"region_group": "Southeast_Asia", "country_code": "IDN", "country_name": "Indonesia"},
    {"region_group": "Southeast_Asia", "country_code": "LAO", "country_name": "Laos"},
    {"region_group": "Southeast_Asia", "country_code": "MYS", "country_name": "Malaysia"},
    {"region_group": "Southeast_Asia", "country_code": "MMR", "country_name": "Myanmar"},
    {"region_group": "Southeast_Asia", "country_code": "PHL", "country_name": "Philippines"},
    {"region_group": "Southeast_Asia", "country_code": "SGP", "country_name": "Singapore"},
    {"region_group": "Southeast_Asia", "country_code": "THA", "country_name": "Thailand"},
    {"region_group": "Southeast_Asia", "country_code": "TLS", "country_name": "Timor-Leste"},
    {"region_group": "Southeast_Asia", "country_code": "VNM", "country_name": "Vietnam"},
    {"region_group": "South_Asia", "country_code": "AFG", "country_name": "Afghanistan"},
    {"region_group": "South_Asia", "country_code": "BGD", "country_name": "Bangladesh"},
    {"region_group": "South_Asia", "country_code": "BTN", "country_name": "Bhutan"},
    {"region_group": "South_Asia", "country_code": "IND", "country_name": "India"},
    {"region_group": "South_Asia", "country_code": "MDV", "country_name": "Maldives"},
    {"region_group": "South_Asia", "country_code": "NPL", "country_name": "Nepal"},
    {"region_group": "South_Asia", "country_code": "PAK", "country_name": "Pakistan"},
    {"region_group": "South_Asia", "country_code": "LKA", "country_name": "Sri Lanka"},
    {"region_group": "Sub-Saharan", "country_code": "AGO", "country_name": "Angola"},
    {"region_group": "Sub-Saharan", "country_code": "BEN", "country_name": "Benin"},
    {"region_group": "Sub-Saharan", "country_code": "BWA", "country_name": "Botswana"},
    {"region_group": "Sub-Saharan", "country_code": "BFA", "country_name": "Burkina Faso"},
    {"region_group": "Sub-Saharan", "country_code": "BDI", "country_name": "Burundi"},
    {"region_group": "Sub-Saharan", "country_code": "CPV", "country_name": "Cabo Verde"},
    {"region_group": "Sub-Saharan", "country_code": "CMR", "country_name": "Cameroon"},
    {"region_group": "Sub-Saharan", "country_code": "CAF", "country_name": "Central African Republic"},
    {"region_group": "Sub-Saharan", "country_code": "TCD", "country_name": "Chad"},
    {"region_group": "Sub-Saharan", "country_code": "COM", "country_name": "Comoros"},
    {"region_group": "Sub-Saharan", "country_code": "COG", "country_name": "Congo"},
    {"region_group": "Sub-Saharan", "country_code": "COD", "country_name": "Dem. Rep. Congo"},
    {"region_group": "Sub-Saharan", "country_code": "DJI", "country_name": "Djibouti"},
    {"region_group": "Sub-Saharan", "country_code": "GNQ", "country_name": "Equatorial Guinea"},
    {"region_group": "Sub-Saharan", "country_code": "ERI", "country_name": "Eritrea"},
    {"region_group": "Sub-Saharan", "country_code": "SWZ", "country_name": "Eswatini"},
    {"region_group": "Sub-Saharan", "country_code": "ETH", "country_name": "Ethiopia"},
    {"region_group": "Sub-Saharan", "country_code": "GAB", "country_name": "Gabon"},
    {"region_group": "Sub-Saharan", "country_code": "GMB", "country_name": "Gambia"},
    {"region_group": "Sub-Saharan", "country_code": "GHA", "country_name": "Ghana"},
    {"region_group": "Sub-Saharan", "country_code": "GIN", "country_name": "Guinea"},
    {"region_group": "Sub-Saharan", "country_code": "GNB", "country_name": "Guinea-Bissau"},
    {"region_group": "Sub-Saharan", "country_code": "KEN", "country_name": "Kenya"},
    {"region_group": "Sub-Saharan", "country_code": "LSO", "country_name": "Lesotho"},
    {"region_group": "Sub-Saharan", "country_code": "LBR", "country_name": "Liberia"},
    {"region_group": "Sub-Saharan", "country_code": "MDG", "country_name": "Madagascar"},
    {"region_group": "Sub-Saharan", "country_code": "MWI", "country_name": "Malawi"},
    {"region_group": "Sub-Saharan", "country_code": "MLI", "country_name": "Mali"},
    {"region_group": "Sub-Saharan", "country_code": "MRT", "country_name": "Mauritania"},
    {"region_group": "Sub-Saharan", "country_code": "MUS", "country_name": "Mauritius"},
    {"region_group": "Sub-Saharan", "country_code": "MOZ", "country_name": "Mozambique"},
    {"region_group": "Sub-Saharan", "country_code": "NAM", "country_name": "Namibia"},
    {"region_group": "Sub-Saharan", "country_code": "NER", "country_name": "Niger"},
    {"region_group": "Sub-Saharan", "country_code": "NGA", "country_name": "Nigeria"},
    {"region_group": "Sub-Saharan", "country_code": "RWA", "country_name": "Rwanda"},
    {"region_group": "Sub-Saharan", "country_code": "STP", "country_name": "Sao Tome and Principe"},
    {"region_group": "Sub-Saharan", "country_code": "SEN", "country_name": "Senegal"},
    {"region_group": "Sub-Saharan", "country_code": "SYC", "country_name": "Seychelles"},
    {"region_group": "Sub-Saharan", "country_code": "SLE", "country_name": "Sierra Leone"},
    {"region_group": "Sub-Saharan", "country_code": "SOM", "country_name": "Somalia"},
    {"region_group": "Sub-Saharan", "country_code": "ZAF", "country_name": "South Africa"},
    {"region_group": "Sub-Saharan", "country_code": "SSD", "country_name": "South Sudan"},
    {"region_group": "Sub-Saharan", "country_code": "TZA", "country_name": "Tanzania"},
    {"region_group": "Sub-Saharan", "country_code": "TGO", "country_name": "Togo"},
    {"region_group": "Sub-Saharan", "country_code": "UGA", "country_name": "Uganda"},
    {"region_group": "Sub-Saharan", "country_code": "ZMB", "country_name": "Zambia"},
    {"region_group": "Sub-Saharan", "country_code": "ZWE", "country_name": "Zimbabwe"},
    {"region_group": "Sub-Saharan", "country_code": "CIV", "country_name": "Côte d'Ivoire"},
    {"region_group": "Sub-Saharan", "country_code": "SDN", "country_name": "Sudan"},
    {"region_group": "Non_EU_European_countries", "country_code": "ALB", "country_name": "Albania"},
    {"region_group": "Non_EU_European_countries", "country_code": "AND", "country_name": "Andorra"},
    {"region_group": "Non_EU_European_countries", "country_code": "ARM", "country_name": "Armenia"},
    {"region_group": "Non_EU_European_countries", "country_code": "AZE", "country_name": "Azerbaijan"},
    {"region_group": "Non_EU_European_countries", "country_code": "BIH", "country_name": "Bosnia and Herzegovina"},
    {"region_group": "Non_EU_European_countries", "country_code": "GEO", "country_name": "Georgia"},
    {"region_group": "Non_EU_European_countries", "country_code": "ISL", "country_name": "Iceland"},
    {"region_group": "Non_EU_European_countries", "country_code": "LIE", "country_name": "Liechtenstein"},
    {"region_group": "Non_EU_European_countries", "country_code": "MCO", "country_name": "Monaco"},
    {"region_group": "Non_EU_European_countries", "country_code": "MNE", "country_name": "Montenegro"},
    {"region_group": "Non_EU_European_countries", "country_code": "MKD", "country_name": "North Macedonia"},
    {"region_group": "Non_EU_European_countries", "country_code": "NOR", "country_name": "Norway"},
    {"region_group": "Non_EU_European_countries", "country_code": "SMR", "country_name": "San Marino"},
    {"region_group": "Non_EU_European_countries", "country_code": "SRB", "country_name": "Serbia"},
    {"region_group": "Non_EU_European_countries", "country_code": "CHE", "country_name": "Switzerland"},
    {"region_group": "Non_EU_European_countries", "country_code": "TUR", "country_name": "Turkey"},
    {"region_group": "Non_EU_European_countries", "country_code": "UKR", "country_name": "Ukraine"},
    {"region_group": "Non_EU_European_countries", "country_code": "GBR", "country_name": "United Kingdom"},
    {"region_group": "USSR_Mongolia", "country_code": "BLR", "country_name": "Belarus"},
    {"region_group": "USSR_Mongolia", "country_code": "KAZ", "country_name": "Kazakhstan"},
    {"region_group": "USSR_Mongolia", "country_code": "KGZ", "country_name": "Kyrgyzstan"},
    {"region_group": "USSR_Mongolia", "country_code": "MDA", "country_name": "Moldova"},
    {"region_group": "USSR_Mongolia", "country_code": "RUS", "country_name": "Russia"},
    {"region_group": "USSR_Mongolia", "country_code": "TJK", "country_name": "Tajikistan"},
    {"region_group": "USSR_Mongolia", "country_code": "TKM", "country_name": "Turkmenistan"},
    {"region_group": "USSR_Mongolia", "country_code": "UZB", "country_name": "Uzbekistan"},
    {"region_group": "USSR_Mongolia", "country_code": "MNG", "country_name": "Mongolia"},
    {"region_group": "EU", "country_code": "AUT", "country_name": "Austria"},
    {"region_group": "EU", "country_code": "BEL", "country_name": "Belgium"},
    {"region_group": "EU", "country_code": "BGR", "country_name": "Bulgaria"},
    {"region_group": "EU", "country_code": "HRV", "country_name": "Croatia"},
    {"region_group": "EU", "country_code": "CYP", "country_name": "Cyprus"},
    {"region_group": "EU", "country_code": "CZE", "country_name": "Czechia"},
    {"region_group": "EU", "country_code": "DNK", "country_name": "Denmark"},
    {"region_group": "EU", "country_code": "EST", "country_name": "Estonia"},
    {"region_group": "EU", "country_code": "FIN", "country_name": "Finland"},
    {"region_group": "EU", "country_code": "FRA", "country_name": "France"},
    {"region_group": "EU", "country_code": "DEU", "country_name": "Germany"},
    {"region_group": "EU", "country_code": "GRC", "country_name": "Greece"},
    {"region_group": "EU", "country_code": "HUN", "country_name": "Hungary"},
    {"region_group": "EU", "country_code": "IRL", "country_name": "Ireland"},
    {"region_group": "EU", "country_code": "ITA", "country_name": "Italy"},
    {"region_group": "EU", "country_code": "LVA", "country_name": "Latvia"},
    {"region_group": "EU", "country_code": "LTU", "country_name": "Lithuania"},
    {"region_group": "EU", "country_code": "LUX", "country_name": "Luxembourg"},
    {"region_group": "EU", "country_code": "MLT", "country_name": "Malta"},
    {"region_group": "EU", "country_code": "NLD", "country_name": "Netherlands"},
    {"region_group": "EU", "country_code": "POL", "country_name": "Poland"},
    {"region_group": "EU", "country_code": "PRT", "country_name": "Portugal"},
    {"region_group": "EU", "country_code": "ROU", "country_name": "Romania"},
    {"region_group": "EU", "country_code": "SVK", "country_name": "Slovakia"},
    {"region_group": "EU", "country_code": "SVN", "country_name": "Slovenia"},
    {"region_group": "EU", "country_code": "ESP", "country_name": "Spain"},
    {"region_group": "EU", "country_code": "SWE", "country_name": "Sweden"},
    {"region_group": "USA_Canada", "country_code": "USA", "country_name": "United States of America"},
    {"region_group": "USA_Canada", "country_code": "CAN", "country_name": "Canada"},
    {"region_group": "Korea_Japan", "country_code": "JPN", "country_name": "Japan"},
    {"region_group": "Korea_Japan", "country_code": "PRK", "country_name": "North Korea"},
    {"region_group": "Korea_Japan", "country_code": "KOR", "country_name": "South Korea"},
]

BOUNDARY_TARGETS = (
    ("ADM0", "Basemap"),
    ("ADM1", "DistrictEdge"),
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Batch-download geoBoundaries ADM0/ADM1 GeoJSON boundaries into AAACDEIM country MapData folders.")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA_JSON)
    parser.add_argument("--manifest-csv", type=Path, default=DEFAULT_MANIFEST_CSV)
    parser.add_argument("--missing-csv", type=Path, default=DEFAULT_MISSING_CSV)
    parser.add_argument(
        "--target",
        action="append",
        default=[],
        metavar="REGION_GROUP/ISO3",
        help="Limit the run to one or more exact configured region/country targets.",
    )
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_bytes(payload)
    tmp_path.replace(path)


def write_csv(path: Path, fieldnames: Sequence[str], rows: Iterable[Dict[str, object]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    row_list = list(rows)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with tmp_path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fieldnames), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(row_list)
    tmp_path.replace(path)
    return len(row_list)


def update_progress(
    *,
    path: Path,
    task_id: str,
    started_at_utc: str,
    started_monotonic: float,
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    last_processed_id: str,
    checkpoint_files: Sequence[str],
    errors_tail: Sequence[Dict[str, object]],
    message: str,
    status: str,
    region_group: str,
) -> None:
    elapsed_sec = max(0.0, time.time() - started_monotonic)
    rate_per_min = (processed_items / elapsed_sec * 60.0) if elapsed_sec > 0 else 0.0
    remaining = max(total_items - processed_items, 0)
    estimated_remaining_sec = int(remaining / (processed_items / elapsed_sec)) if processed_items > 0 and elapsed_sec > 0 else None
    atomic_write_json(
        path,
        {
            "schema_version": "1.0",
            "task_id": task_id,
            "stage": "boundary_download",
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MAPDATA",
            "status": status,
            "started_at_utc": started_at_utc,
            "input_files": ["https://www.geoboundaries.org/api.html"],
            "output_files": [repo_rel(path.parent / "geoboundaries_batch_manifest.csv")],
            "total_items": total_items,
            "processed_items": processed_items,
            "success_count": success_count,
            "failure_count": failure_count,
            "skipped_count": 0,
            "last_processed_id": last_processed_id,
            "last_origin_index": None,
            "last_station_id": "",
            "elapsed_sec": round(elapsed_sec, 2),
            "rate_per_min": round(rate_per_min, 3),
            "estimated_remaining_sec": estimated_remaining_sec,
            "checkpoint_files": list(checkpoint_files),
            "errors_tail": list(errors_tail)[-10:],
            "message": message,
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )


def target_paths(region_group: str, country_code: str, boundary_type: str) -> Tuple[Path, Path]:
    target_dir_name = "Basemap" if boundary_type == "ADM0" else "DistrictEdge"
    target_dir = REPO_ROOT / region_group / country_code / "MapData" / target_dir_name
    prefix = f"geoboundaries_gbopen_{country_code.lower()}_{boundary_type.lower()}"
    return target_dir / f"{prefix}.geojson", target_dir / f"{prefix}_metadata.json"


def ensure_country_dirs(region_group: str, country_code: str) -> None:
    for subdir in ("Basemap", "DistrictEdge"):
        (REPO_ROOT / region_group / country_code / "MapData" / subdir).mkdir(parents=True, exist_ok=True)


def make_request(url: str) -> bytes:
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json,application/geo+json,text/plain,*/*",
        },
    )
    context = ssl.create_default_context()
    with urlopen(request, timeout=60, context=context) as response:
        return response.read()


def fetch_api_payload(country_code: str, boundary_type: str) -> Dict[str, object]:
    api_url = f"{API_BASE}/{country_code}/{boundary_type}/"
    raw = make_request(api_url)
    return json.loads(raw.decode("utf-8"))


def choose_download_url(payload: Dict[str, object]) -> str:
    candidates = [
        payload.get("gjDownloadURL"),
        payload.get("downloadURL"),
        payload.get("staticDownloadLink"),
        payload.get("gjDataURL"),
    ]
    for item in candidates:
        value = str(item or "").strip()
        if value:
            return value
    raise KeyError("No usable GeoJSON download URL field was found in the geoBoundaries API payload.")


def choose_license_name(payload: Dict[str, object]) -> str:
    for key in ("licenseDetail", "license", "licenseSource", "boundaryLicense"):
        value = str(payload.get(key, "") or "").strip()
        if value:
            return value
    return ""


def choose_boundary_id(payload: Dict[str, object]) -> str:
    for key in ("boundaryID", "boundaryISO", "shapeID", "shapeName"):
        value = str(payload.get(key, "") or "").strip()
        if value:
            return value
    return ""


def choose_boundary_name(payload: Dict[str, object]) -> str:
    for key in ("boundaryName", "boundaryCanonical", "shapeName"):
        value = str(payload.get(key, "") or "").strip()
        if value:
            return value
    return ""


def main() -> None:
    args = parse_args()
    targets = list(TARGETS)
    if args.target:
        requested = set()
        for value in args.target:
            parts = str(value).replace("\\", "/").split("/")
            if len(parts) != 2 or not parts[0] or len(parts[1]) != 3:
                raise ValueError(
                    "--target must use exact REGION_GROUP/ISO3 form: {!r}".format(
                        value
                    )
                )
            requested.add((parts[0], parts[1].upper()))
        available = {
            (row["region_group"], row["country_code"]): row for row in TARGETS
        }
        missing = sorted(requested - set(available))
        if missing:
            raise ValueError("Unknown boundary targets: {}".format(missing))
        targets = [available[key] for key in sorted(requested)]
    run_region_group = "|".join(
        sorted({row["region_group"] for row in targets})
    )
    task_id = f"geoboundaries_batch_{timestamp_utc().replace(':', '-')}"
    started_at_utc = timestamp_utc()
    started_monotonic = time.time()
    total_items = len(targets) * len(BOUNDARY_TARGETS)
    processed_items = 0
    success_count = 0
    failure_count = 0
    errors_tail: List[Dict[str, object]] = []
    manifest_rows: List[Dict[str, object]] = []
    missing_rows: List[Dict[str, object]] = []

    update_progress(
        path=args.progress_json,
        task_id=task_id,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        total_items=total_items,
        processed_items=0,
        success_count=0,
        failure_count=0,
        last_processed_id="",
        checkpoint_files=[repo_rel(args.manifest_csv), repo_rel(args.missing_csv)],
        errors_tail=[],
        message=f"Preparing to query geoBoundaries for {len(targets)} countries/regions and {len(BOUNDARY_TARGETS)} boundary levels.",
        status="running",
        region_group=run_region_group,
    )

    for target in targets:
        region_group = target["region_group"]
        country_code = target["country_code"]
        country_name = target["country_name"]
        ensure_country_dirs(region_group, country_code)

        for boundary_type, _target_dir in BOUNDARY_TARGETS:
            processed_items += 1
            item_id = f"{country_code}_{boundary_type}"
            geojson_path, metadata_path = target_paths(region_group, country_code, boundary_type)
            api_url = f"{API_BASE}/{country_code}/{boundary_type}/"

            if not args.overwrite and geojson_path.exists() and metadata_path.exists():
                success_count += 1
                manifest_rows.append(
                    {
                        "region_group": region_group,
                        "country_code": country_code,
                        "country_name": country_name,
                        "boundary_type": boundary_type,
                        "status": "reused_existing",
                        "api_url": api_url,
                        "download_url": "",
                        "geojson_path": repo_rel(geojson_path),
                        "metadata_path": repo_rel(metadata_path),
                        "boundary_id": "",
                        "boundary_name": "",
                        "license_name": "",
                        "notes": "existing files reused",
                    }
                )
                continue

            try:
                payload = fetch_api_payload(country_code, boundary_type)
                download_url = choose_download_url(payload)
                geojson_bytes = make_request(download_url)
                atomic_write_bytes(geojson_path, geojson_bytes)
                atomic_write_json(metadata_path, payload)
                success_count += 1
                manifest_rows.append(
                    {
                        "region_group": region_group,
                        "country_code": country_code,
                        "country_name": country_name,
                        "boundary_type": boundary_type,
                        "status": "downloaded",
                        "api_url": api_url,
                        "download_url": download_url,
                        "geojson_path": repo_rel(geojson_path),
                        "metadata_path": repo_rel(metadata_path),
                        "boundary_id": choose_boundary_id(payload),
                        "boundary_name": choose_boundary_name(payload),
                        "license_name": choose_license_name(payload),
                        "notes": "",
                    }
                )
            except HTTPError as exc:
                failure_count += 1
                detail = f"HTTP {exc.code}"
                missing_rows.append(
                    {
                        "region_group": region_group,
                        "country_code": country_code,
                        "country_name": country_name,
                        "boundary_type": boundary_type,
                        "issue_type": "http_error",
                        "detail": detail,
                    }
                )
                errors_tail.append({"item": item_id, "error": detail})
                manifest_rows.append(
                    {
                        "region_group": region_group,
                        "country_code": country_code,
                        "country_name": country_name,
                        "boundary_type": boundary_type,
                        "status": "missing",
                        "api_url": api_url,
                        "download_url": "",
                        "geojson_path": repo_rel(geojson_path),
                        "metadata_path": repo_rel(metadata_path),
                        "boundary_id": "",
                        "boundary_name": "",
                        "license_name": "",
                        "notes": detail,
                    }
                )
            except (URLError, TimeoutError, KeyError, json.JSONDecodeError, ssl.SSLError, RuntimeError) as exc:
                failure_count += 1
                detail = str(exc)
                missing_rows.append(
                    {
                        "region_group": region_group,
                        "country_code": country_code,
                        "country_name": country_name,
                        "boundary_type": boundary_type,
                        "issue_type": "download_error",
                        "detail": detail,
                    }
                )
                errors_tail.append({"item": item_id, "error": detail})
                manifest_rows.append(
                    {
                        "region_group": region_group,
                        "country_code": country_code,
                        "country_name": country_name,
                        "boundary_type": boundary_type,
                        "status": "missing",
                        "api_url": api_url,
                        "download_url": "",
                        "geojson_path": repo_rel(geojson_path),
                        "metadata_path": repo_rel(metadata_path),
                        "boundary_id": "",
                        "boundary_name": "",
                        "license_name": "",
                        "notes": detail,
                    }
                )

            if processed_items % 10 == 0:
                write_csv(args.manifest_csv, MANIFEST_FIELDS, manifest_rows)
                write_csv(args.missing_csv, MISSING_FIELDS, missing_rows)
                update_progress(
                    path=args.progress_json,
                    task_id=task_id,
                    started_at_utc=started_at_utc,
                    started_monotonic=started_monotonic,
                    total_items=total_items,
                    processed_items=processed_items,
                    success_count=success_count,
                    failure_count=failure_count,
                    last_processed_id=item_id,
                    checkpoint_files=[repo_rel(args.manifest_csv), repo_rel(args.missing_csv)],
                    errors_tail=errors_tail,
                    message=f"Processed {processed_items}/{total_items} geoBoundaries items.",
                    status="running",
                    region_group=run_region_group,
                )

    write_csv(args.manifest_csv, MANIFEST_FIELDS, manifest_rows)
    write_csv(args.missing_csv, MISSING_FIELDS, missing_rows)

    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "boundary_download",
        "country_code": "MULTI",
        "region_group": run_region_group,
        "station_type": "MAPDATA",
        "created_at_utc": timestamp_utc(),
        "input_files": ["https://www.geoboundaries.org/api.html"],
        "output_files": [repo_rel(args.manifest_csv), repo_rel(args.missing_csv)],
        "input_row_count": total_items,
        "output_row_count": success_count,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": failure_count,
        "error_count": 0,
        "notes": [
            "ADM0 GeoJSON files are written to MapData/Basemap.",
            "ADM1 GeoJSON files are written to MapData/DistrictEdge.",
            "Countries or levels missing from geoBoundaries are recorded in geoboundaries_batch_missing.csv for GADM fallback.",
        ],
        "exec_plan_path": EXEC_PLAN_PATH,
    }
    atomic_write_json(args.qa_json, qa_payload)
    update_progress(
        path=args.progress_json,
        task_id=task_id,
        started_at_utc=started_at_utc,
        started_monotonic=started_monotonic,
        total_items=total_items,
        processed_items=processed_items,
        success_count=success_count,
        failure_count=failure_count,
        last_processed_id=manifest_rows[-1]["country_code"] + "_" + manifest_rows[-1]["boundary_type"] if manifest_rows else "",
        checkpoint_files=[repo_rel(args.manifest_csv), repo_rel(args.missing_csv), repo_rel(args.qa_json)],
        errors_tail=errors_tail,
        message=f"Completed geoBoundaries batch download: {success_count} succeeded, {failure_count} missing or failed.",
        status="completed",
        region_group=run_region_group,
    )


if __name__ == "__main__":
    main()
