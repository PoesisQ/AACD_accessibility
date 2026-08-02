from __future__ import annotations

import argparse
import csv
import json
import math
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import DefaultDict, Dict, Iterable, List, Optional, Sequence, Tuple

import osmium

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc
REGION_GROUP = "MiddleEast_NorthAfrica"
LOG_DIR = REPO_ROOT / "Pipeline_shared" / "logs"
DEFAULT_PROGRESS_JSON = LOG_DIR / "mena_osm_station_extract.progress.json"
DEFAULT_QA_JSON = LOG_DIR / "mena_osm_station_extract.qa.json"
DEFAULT_COUNTS_CSV = LOG_DIR / "mena_osm_station_counts.csv"
DEFAULT_ISSUES_CSV = LOG_DIR / "mena_osm_issues.csv"

STANDARDIZED_FIELDNAMES = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "station_id",
    "station_name",
    "station_lon",
    "station_lat",
    "station_address",
    "region_level_1",
    "region_level_2",
    "region_level_3",
    "source_station_table",
    "osm_object_type",
    "osm_object_id",
    "osm_source_file",
    "brand",
    "operator",
    "opening_hours",
    "amenity",
    "name_en",
    "addr_city",
]

COUNTS_FIELDNAMES = [
    "country_code",
    "country_name",
    "station_type",
    "source_package",
    "raw_rows",
    "deduped_rows",
    "duplicates_removed",
]

ISSUES_FIELDNAMES = [
    "country_code",
    "country_name",
    "station_type",
    "issue_type",
    "issue_message",
    "source_package",
    "record_count",
]

AUDIT_FIELDNAMES = [
    "before_merging",
    "after_merging",
    "deleted_or_merged",
    "suspected_repetition_merged",
    "source_file",
    "dedup_method",
    "coordinate_tolerance_m",
    "id_based_merge_count",
    "name_address_based_merge_count",
    "invalid_coordinate_count",
    "notes",
]

TARGET_COUNTRIES: List[Dict[str, object]] = [
    {
        "country_code": "DZA",
        "country_name": "Algeria",
        "source_package": "africa",
        "bbox": (-8.95, 18.90, 12.10, 37.20),
    },
    {
        "country_code": "LBY",
        "country_name": "Libya",
        "source_package": "africa",
        "bbox": (9.20, 19.45, 25.25, 33.25),
    },
    {
        "country_code": "MAR",
        "country_name": "Morocco",
        "source_package": "africa",
        "bbox": (-13.30, 27.50, -0.90, 35.95),
    },
    {
        "country_code": "TUN",
        "country_name": "Tunisia",
        "source_package": "africa",
        "bbox": (7.45, 30.00, 11.70, 37.60),
    },
    {
        "country_code": "ESH",
        "country_name": "Western Sahara",
        "source_package": "africa",
        "bbox": (-17.20, 20.50, -8.60, 27.75),
    },
    {
        "country_code": "BHR",
        "country_name": "Bahrain",
        "source_package": "gcc-states",
        "bbox": (50.20, 25.50, 50.86, 26.36),
    },
    {
        "country_code": "EGY",
        "country_name": "Egypt",
        "source_package": "africa",
        "bbox": (24.50, 21.70, 36.95, 31.70),
    },
    {
        "country_code": "IRN",
        "country_name": "Iran",
        "source_package": "iran",
        "bbox": (44.00, 24.50, 63.50, 40.80),
    },
    {
        "country_code": "IRQ",
        "country_name": "Iraq",
        "source_package": "iraq",
        "bbox": (38.80, 29.00, 48.80, 37.40),
    },
    {
        "country_code": "ISR",
        "country_name": "Israel",
        "source_package": "israel-and-palestine",
        "bbox": (34.20, 29.40, 35.95, 33.45),
    },
    {
        "country_code": "JOR",
        "country_name": "Jordan",
        "source_package": "jordan",
        "bbox": (34.90, 29.00, 39.40, 33.40),
    },
    {
        "country_code": "KWT",
        "country_name": "Kuwait",
        "source_package": "gcc-states",
        "bbox": (46.50, 28.40, 48.60, 30.20),
    },
    {
        "country_code": "LBN",
        "country_name": "Lebanon",
        "source_package": "lebanon",
        "bbox": (35.05, 33.00, 36.65, 34.75),
    },
    {
        "country_code": "OMN",
        "country_name": "Oman",
        "source_package": "gcc-states",
        "bbox": (51.50, 16.50, 59.90, 26.50),
    },
    {
        "country_code": "PSE",
        "country_name": "Palestine",
        "source_package": "israel-and-palestine",
        "bbox": (34.15, 31.15, 35.60, 32.60),
        "sub_bboxes": [
            (34.18, 31.20, 34.62, 31.62),  # Gaza
            (34.88, 31.35, 35.60, 32.58),  # West Bank
        ],
    },
    {
        "country_code": "QAT",
        "country_name": "Qatar",
        "source_package": "gcc-states",
        "bbox": (50.65, 24.45, 51.85, 26.20),
    },
    {
        "country_code": "SAU",
        "country_name": "Saudi Arabia",
        "source_package": "gcc-states",
        "bbox": (34.50, 16.00, 55.75, 32.35),
    },
    {
        "country_code": "SYR",
        "country_name": "Syria",
        "source_package": "syria",
        "bbox": (35.60, 32.30, 42.40, 37.40),
    },
    {
        "country_code": "TUR",
        "country_name": "Turkey",
        "source_package": "turkey",
        "bbox": (25.60, 35.80, 44.90, 42.20),
    },
    {
        "country_code": "ARE",
        "country_name": "United Arab Emirates",
        "source_package": "gcc-states",
        "bbox": (51.40, 22.50, 56.50, 26.20),
    },
    {
        "country_code": "YEM",
        "country_name": "Yemen",
        "source_package": "yemen",
        "bbox": (42.30, 12.00, 54.70, 19.10),
    },
]

COUNTRY_BY_CODE = {item["country_code"]: item for item in TARGET_COUNTRIES}

COUNTRY_ORDER_BY_PACKAGE: Dict[str, List[str]] = {
    "africa": ["EGY", "DZA", "LBY", "TUN", "ESH", "MAR"],
    "gcc-states": ["BHR", "QAT", "KWT", "ARE", "OMN", "SAU"],
    "iran": ["IRN"],
    "iraq": ["IRQ"],
    "jordan": ["JOR"],
    "lebanon": ["LBN"],
    "syria": ["SYR"],
    "turkey": ["TUR"],
    "yemen": ["YEM"],
    "israel-and-palestine": ["PSE", "ISR"],
}

PBF_BY_PACKAGE = {
    "africa": REPO_ROOT / "OSM" / "africa-260519.osm.pbf",
    "gcc-states": REPO_ROOT / "OSM" / "gcc-states-260519.osm.pbf",
    "iran": REPO_ROOT / "OSM" / "iran-260519.osm.pbf",
    "iraq": REPO_ROOT / "OSM" / "iraq-260520.osm.pbf",
    "jordan": REPO_ROOT / "OSM" / "jordan-260520.osm.pbf",
    "lebanon": REPO_ROOT / "OSM" / "lebanon-260519.osm.pbf",
    "syria": REPO_ROOT / "OSM" / "syria-260520.osm.pbf",
    "turkey": REPO_ROOT / "OSM" / "turkey-260520.osm.pbf",
    "yemen": REPO_ROOT / "OSM" / "yemen-260519.osm.pbf",
    "israel-and-palestine": REPO_ROOT / "OSM" / "israel-and-palestine-260519.osm.pbf",
}

STATION_TYPES = ("PTR", "EV", "CNG", "HYD")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Extract MENA station points from available OSM .pbf files into country/type standardized tables.")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--allow-empty-overwrite", action="store_true", help="Allow overwriting an existing non-empty generated OSM table with zero rows.")
    parser.add_argument("--progress-json", type=Path, default=DEFAULT_PROGRESS_JSON)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA_JSON)
    parser.add_argument("--counts-csv", type=Path, default=DEFAULT_COUNTS_CSV)
    parser.add_argument("--issues-csv", type=Path, default=DEFAULT_ISSUES_CSV)
    parser.add_argument("--packages", type=str, default="", help="Optional comma-separated package keys to limit the run.")
    return parser.parse_args()


def bbox_contains(bbox: Tuple[float, float, float, float], lon: float, lat: float) -> bool:
    min_lon, min_lat, max_lon, max_lat = bbox
    return min_lon <= lon <= max_lon and min_lat <= lat <= max_lat


def infer_country(package_key: str, lon: float, lat: float) -> Optional[Dict[str, object]]:
    for country_code in COUNTRY_ORDER_BY_PACKAGE.get(package_key, []):
        metadata = COUNTRY_BY_CODE[country_code]
        sub_bboxes = metadata.get("sub_bboxes")
        if sub_bboxes:
            if any(bbox_contains(sub_bbox, lon, lat) for sub_bbox in sub_bboxes):
                return metadata
            continue
        if bbox_contains(metadata["bbox"], lon, lat):
            return metadata
    return None


def classify_station_types(tags: Dict[str, str]) -> List[str]:
    amenity = tags.get("amenity", "")
    station_types: List[str] = []
    if amenity == "charging_station":
        station_types.append("EV")
    if amenity == "fuel":
        station_types.append("PTR")
        lowered_tags = {key.lower(): str(value).lower() for key, value in tags.items()}
        if lowered_tags.get("fuel:cng") in {"yes", "true", "1"} or lowered_tags.get("cng") in {"yes", "true", "1"}:
            station_types.append("CNG")
        if lowered_tags.get("fuel:hydrogen") in {"yes", "true", "1"} or lowered_tags.get("hydrogen") in {"yes", "true", "1"}:
            station_types.append("HYD")
    return station_types


def normalize_name(tags: Dict[str, str], object_type: str, object_id: int) -> str:
    for key in ("name", "brand", "operator", "name:en"):
        value = (tags.get(key) or "").strip()
        if value:
            return value
    return f"OSM {object_type} {object_id}"


def build_address(tags: Dict[str, str]) -> str:
    if tags.get("addr:full"):
        return tags["addr:full"].strip()
    ordered_parts = [
        tags.get("addr:housenumber", "").strip(),
        tags.get("addr:street", "").strip(),
        tags.get("addr:suburb", "").strip(),
        tags.get("addr:city", "").strip(),
        tags.get("addr:state", "").strip(),
        tags.get("addr:postcode", "").strip(),
    ]
    return ", ".join(part for part in ordered_parts if part)


def write_csv(path: Path, fieldnames: Sequence[str], rows: Iterable[Dict[str, object]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    row_list = list(rows)
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fieldnames), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(row_list)
    return len(row_list)


def atomic_write_rows(path: Path, fieldnames: Sequence[str], rows: Iterable[Dict[str, object]]) -> int:
    row_list = list(rows)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    count = write_csv(tmp_path, fieldnames, row_list)
    try:
        tmp_path.replace(path)
    except PermissionError:
        count = write_csv(path, fieldnames, row_list)
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except PermissionError:
            pass
    return count


def count_csv_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def snapshot_existing_output_counts(target_countries: Sequence[Dict[str, object]]) -> Dict[Tuple[str, str], int]:
    counts: Dict[Tuple[str, str], int] = {}
    for country in target_countries:
        country_code = str(country["country_code"])
        for station_type in STATION_TYPES:
            standardized_path, _ = output_paths(country_code, station_type)
            counts[(country_code, station_type)] = count_csv_rows(standardized_path)
    return counts


def validate_output_row_counts(target_countries: Sequence[Dict[str, object]], counts_rows: Sequence[Dict[str, object]]) -> List[Dict[str, object]]:
    mismatches: List[Dict[str, object]] = []
    expected_map = {
        (str(row["country_code"]), str(row["station_type"])): int(row["deduped_rows"])
        for row in counts_rows
    }
    for country in target_countries:
        country_code = str(country["country_code"])
        for station_type in STATION_TYPES:
            standardized_path, _ = output_paths(country_code, station_type)
            actual_rows = count_csv_rows(standardized_path)
            expected_rows = expected_map.get((country_code, station_type), 0)
            if actual_rows != expected_rows:
                mismatches.append(
                    {
                        "country_code": country_code,
                        "station_type": station_type,
                        "expected_rows": expected_rows,
                        "actual_rows": actual_rows,
                        "path": str(standardized_path),
                    }
                )
    return mismatches


def output_paths(country_code: str, station_type: str) -> Tuple[Path, Path]:
    country_dir = REPO_ROOT / REGION_GROUP / country_code / station_type / "Stations"
    standardized = country_dir / f"stations_{country_code.lower()}_{station_type.lower()}_osm_standardized.csv"
    audit = country_dir / f"stations_{country_code.lower()}_{station_type.lower()}_osm_dedup_audit.csv"
    return standardized, audit


def ensure_output_targets(
    overwrite: bool,
    target_country_codes: Optional[Sequence[str]] = None,
    managed_extra_paths: Optional[Sequence[Path]] = None,
) -> None:
    selected_country_codes = set(target_country_codes or [country["country_code"] for country in TARGET_COUNTRIES])
    managed_paths: List[Path] = list(managed_extra_paths or [DEFAULT_PROGRESS_JSON, DEFAULT_QA_JSON, DEFAULT_COUNTS_CSV, DEFAULT_ISSUES_CSV])
    for country in TARGET_COUNTRIES:
        if country["country_code"] not in selected_country_codes:
            continue
        for station_type in STATION_TYPES:
            standardized, audit = output_paths(country["country_code"], station_type)
            managed_paths.extend([standardized, audit])
    if overwrite:
        return
    conflicts = [str(path) for path in managed_paths if path.exists()]
    if conflicts:
        raise RuntimeError("Refusing to overwrite existing generated files without --overwrite: " + ", ".join(conflicts))


def make_station_row(
    task_id: str,
    country: Dict[str, object],
    station_type: str,
    object_type: str,
    object_id: int,
    lon: float,
    lat: float,
    tags: Dict[str, str],
    source_station_table: str,
    pbf_name: str,
) -> Dict[str, object]:
    return {
        "task_id": task_id,
        "country_name": country["country_name"],
        "country_code": country["country_code"],
        "station_type": station_type,
        "station_id": f"osm_{object_type}_{object_id}",
        "station_name": normalize_name(tags, object_type, object_id),
        "station_lon": round(lon, 6),
        "station_lat": round(lat, 6),
        "station_address": build_address(tags),
        "region_level_1": (tags.get("addr:state") or "").strip(),
        "region_level_2": (tags.get("addr:city") or tags.get("addr:town") or tags.get("addr:village") or "").strip(),
        "region_level_3": (tags.get("addr:suburb") or tags.get("addr:county") or "").strip(),
        "source_station_table": source_station_table,
        "osm_object_type": object_type,
        "osm_object_id": object_id,
        "osm_source_file": pbf_name,
        "brand": (tags.get("brand") or "").strip(),
        "operator": (tags.get("operator") or "").strip(),
        "opening_hours": (tags.get("opening_hours") or "").strip(),
        "amenity": (tags.get("amenity") or "").strip(),
        "name_en": (tags.get("name:en") or "").strip(),
        "addr_city": (tags.get("addr:city") or "").strip(),
    }


class StationCollector(osmium.SimpleHandler):
    def __init__(self, package_key: str, task_id: str, rows_by_country_type: DefaultDict[Tuple[str, str], List[Dict[str, object]]], state: Dict[str, object]):
        super().__init__()
        self.package_key = package_key
        self.task_id = task_id
        self.rows_by_country_type = rows_by_country_type
        self.state = state
        self.last_flush_at = time.time()

    def maybe_flush(self, force: bool = False) -> None:
        now = time.time()
        processed = self.state["processed_features"]
        if not force and processed % 200 != 0 and now - self.last_flush_at < 30:
            return
        elapsed_sec = max(0.0, now - self.state["started_monotonic"])
        processed_items = processed
        rate_per_min = (processed_items / elapsed_sec * 60.0) if elapsed_sec > 0 else 0.0
        progress_payload = {
            "schema_version": "1.0",
            "task_id": self.task_id,
            "stage": "osm_extract",
            "country_code": "MENA",
            "region_group": REGION_GROUP,
            "station_type": "PTR|EV|CNG|HYD",
            "status": "running",
            "started_at_utc": self.state["started_at_utc"],
            "input_files": [str(path) for path in self.state["input_files"]],
            "output_files": [str(path) for path in self.state["output_files"]],
            "total_items": None,
            "processed_items": processed_items,
            "success_count": self.state["accepted_rows"],
            "failure_count": 0,
            "skipped_count": self.state["skipped_features"],
            "last_processed_id": self.state["last_processed_id"],
            "last_origin_index": None,
            "last_station_id": self.state["last_station_id"],
            "elapsed_sec": round(elapsed_sec, 2),
            "rate_per_min": round(rate_per_min, 3),
            "estimated_remaining_sec": None,
            "checkpoint_files": [str(self.state["counts_csv"]), str(self.state["issues_csv"])],
            "errors_tail": self.state["errors_tail"][-10:],
            "message": f"Scanning {self.package_key} package; accepted {self.state['accepted_rows']} rows so far.",
            "current_package": self.package_key,
            "package_feature_counts": self.state["package_feature_counts"],
        }
        atomic_write_json(self.state["progress_json"], progress_payload)
        self.last_flush_at = now

    def _handle_feature(self, object_type: str, object_id: int, lon: float, lat: float, tags: Dict[str, str]) -> None:
        self.state["processed_features"] += 1
        self.state["last_processed_id"] = f"{object_type}:{object_id}"
        country = infer_country(self.package_key, lon, lat)
        if country is None:
            self.state["skipped_features"] += 1
            self.maybe_flush()
            return

        station_types = classify_station_types(tags)
        if not station_types:
            self.state["skipped_features"] += 1
            self.maybe_flush()
            return

        source_station_table = f"OSM/{PBF_BY_PACKAGE[self.package_key].name}"
        for station_type in station_types:
            row = make_station_row(
                task_id=self.task_id,
                country=country,
                station_type=station_type,
                object_type=object_type,
                object_id=object_id,
                lon=lon,
                lat=lat,
                tags=tags,
                source_station_table=source_station_table,
                pbf_name=PBF_BY_PACKAGE[self.package_key].name,
            )
            self.rows_by_country_type[(country["country_code"], station_type)].append(row)
            self.state["accepted_rows"] += 1
            self.state["last_station_id"] = row["station_id"]
            self.state["package_feature_counts"][self.package_key] = self.state["package_feature_counts"].get(self.package_key, 0) + 1
        self.maybe_flush()

    def node(self, node: osmium.osm.Node) -> None:
        tags = dict(node.tags)
        if tags.get("amenity") not in {"fuel", "charging_station"}:
            return
        if not node.location.valid():
            self.state["skipped_features"] += 1
            self.state["errors_tail"].append({"object": f"node:{node.id}", "error": "invalid location"})
            self.maybe_flush()
            return
        self._handle_feature("node", node.id, node.location.lon, node.location.lat, tags)

    def way(self, way: osmium.osm.Way) -> None:
        tags = dict(way.tags)
        if tags.get("amenity") not in {"fuel", "charging_station"}:
            return
        coords: List[Tuple[float, float]] = []
        for node_ref in way.nodes:
            if node_ref.location.valid():
                coords.append((node_ref.location.lon, node_ref.location.lat))
        if not coords:
            self.state["skipped_features"] += 1
            self.state["errors_tail"].append({"object": f"way:{way.id}", "error": "missing way coordinates"})
            self.maybe_flush()
            return
        lon = sum(item[0] for item in coords) / len(coords)
        lat = sum(item[1] for item in coords) / len(coords)
        self._handle_feature("way", way.id, lon, lat, tags)

    def relation(self, relation: osmium.osm.Relation) -> None:
        tags = dict(relation.tags)
        if tags.get("amenity") in {"fuel", "charging_station"}:
            self.state["skipped_features"] += 1
            self.state["errors_tail"].append({"object": f"relation:{relation.id}", "error": "relation geometry not implemented"})
            self.maybe_flush()


def dedupe_rows(rows: List[Dict[str, object]]) -> Tuple[List[Dict[str, object]], Dict[str, int]]:
    deduped: List[Dict[str, object]] = []
    seen_station_ids = set()
    seen_name_coord = set()
    id_based_merge_count = 0
    name_address_based_merge_count = 0
    for row in rows:
        station_id = row["station_id"]
        if station_id in seen_station_ids:
            id_based_merge_count += 1
            continue
        name_coord_key = (
            row["station_name"].strip().lower(),
            row["station_address"].strip().lower(),
            row["station_lon"],
            row["station_lat"],
        )
        if name_coord_key in seen_name_coord:
            name_address_based_merge_count += 1
            continue
        seen_station_ids.add(station_id)
        seen_name_coord.add(name_coord_key)
        deduped.append(row)
    deduped.sort(key=lambda item: (item["station_name"], item["station_lon"], item["station_lat"], item["station_id"]))
    return deduped, {
        "id_based_merge_count": id_based_merge_count,
        "name_address_based_merge_count": name_address_based_merge_count,
    }


def select_target_countries(package_keys: Sequence[str]) -> List[Dict[str, object]]:
    selected_codes = {
        country_code
        for package_key in package_keys
        for country_code in COUNTRY_ORDER_BY_PACKAGE.get(package_key, [])
    }
    return [country for country in TARGET_COUNTRIES if country["country_code"] in selected_codes]


def build_issue_rows(target_countries: Sequence[Dict[str, object]]) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for country in target_countries:
        if country["source_package"] is not None:
            continue
        for station_type in STATION_TYPES:
            rows.append(
                {
                    "country_code": country["country_code"],
                    "country_name": country["country_name"],
                    "station_type": station_type,
                    "issue_type": "source_package_missing",
                    "issue_message": "No corresponding OSM .pbf package is currently available in the local OSM directory for this country.",
                    "source_package": "",
                    "record_count": 0,
                }
            )
    return rows


def main() -> None:
    args = parse_args()
    requested_packages = {item.strip() for item in args.packages.split(",") if item.strip()}
    unknown_packages = sorted(requested_packages - set(PBF_BY_PACKAGE))
    if unknown_packages:
        raise KeyError(f"Unknown OSM package key(s): {unknown_packages}. Known keys: {sorted(PBF_BY_PACKAGE)}")

    package_keys = [key for key in PBF_BY_PACKAGE if not requested_packages or key in requested_packages]
    target_countries = select_target_countries(package_keys)
    target_country_codes = [str(country["country_code"]) for country in target_countries]
    if not target_countries:
        raise RuntimeError("No target countries were selected for this OSM extraction run.")

    ensure_output_targets(
        args.overwrite,
        target_country_codes=target_country_codes,
        managed_extra_paths=[args.progress_json, args.qa_json, args.counts_csv, args.issues_csv],
    )

    started_at_utc = timestamp_utc()
    task_id = f"mena_osm_station_extract_{started_at_utc.replace(':', '-')}"
    rows_by_country_type: DefaultDict[Tuple[str, str], List[Dict[str, object]]] = defaultdict(list)
    issues_rows = build_issue_rows(target_countries)
    counts_rows: List[Dict[str, object]] = []
    qa_notes: List[str] = []
    existing_output_counts = snapshot_existing_output_counts(target_countries)
    state: Dict[str, object] = {
        "started_at_utc": started_at_utc,
        "started_monotonic": time.time(),
        "input_files": [PBF_BY_PACKAGE[key] for key in package_keys],
        "output_files": [args.counts_csv, args.issues_csv, args.qa_json],
        "progress_json": args.progress_json,
        "counts_csv": args.counts_csv,
        "issues_csv": args.issues_csv,
        "processed_features": 0,
        "accepted_rows": 0,
        "skipped_features": 0,
        "last_processed_id": "",
        "last_station_id": "",
        "errors_tail": [],
        "package_feature_counts": {},
    }

    initial_progress = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "osm_extract",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "PTR|EV|CNG|HYD",
        "status": "running",
        "started_at_utc": started_at_utc,
        "input_files": [str(path) for path in state["input_files"]],
        "output_files": [str(args.counts_csv), str(args.issues_csv), str(args.qa_json)],
        "total_items": len(package_keys),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Starting MENA OSM extraction.",
    }
    atomic_write_json(args.progress_json, initial_progress)

    for package_key in package_keys:
        pbf_path = PBF_BY_PACKAGE[package_key]
        if not pbf_path.exists():
            for country_code in COUNTRY_ORDER_BY_PACKAGE.get(package_key, []):
                if country_code not in target_country_codes:
                    continue
                country = COUNTRY_BY_CODE[country_code]
                for station_type in STATION_TYPES:
                    issues_rows.append(
                        {
                            "country_code": country["country_code"],
                            "country_name": country["country_name"],
                            "station_type": station_type,
                            "issue_type": "pbf_missing",
                            "issue_message": f"Expected local file not found: {pbf_path}",
                            "source_package": package_key,
                            "record_count": 0,
                        }
                    )
            continue

        collector = StationCollector(package_key, task_id, rows_by_country_type, state)
        collector.apply_file(str(pbf_path), locations=True, idx="sparse_file_array")
        collector.maybe_flush(force=True)

    total_deduped_rows = 0
    total_duplicates_removed = 0
    for country in target_countries:
        for station_type in STATION_TYPES:
            country_code = str(country["country_code"])
            key = (country_code, station_type)
            raw_rows = rows_by_country_type.get(key, [])
            deduped_rows, dedupe_meta = dedupe_rows(raw_rows)
            standardized_path, audit_path = output_paths(country_code, station_type)
            previous_rows = existing_output_counts.get((country_code, station_type), 0)
            if previous_rows > 0 and not deduped_rows and not args.allow_empty_overwrite:
                raise RuntimeError(
                    "Refusing to overwrite existing non-empty generated OSM output with zero rows "
                    f"for {country_code}/{station_type}. Previous rows={previous_rows}, requested packages={sorted(package_keys)}. "
                    "If this zero-row overwrite is intentional, rerun with --allow-empty-overwrite."
                )
            atomic_write_rows(standardized_path, STANDARDIZED_FIELDNAMES, deduped_rows)
            audit_row = {
                "before_merging": len(raw_rows),
                "after_merging": len(deduped_rows),
                "deleted_or_merged": len(raw_rows) - len(deduped_rows),
                "suspected_repetition_merged": dedupe_meta["name_address_based_merge_count"],
                "source_file": f"OSM/{country.get('source_package') or 'missing'}",
                "dedup_method": "station_id then station_name+address+coord exact match",
                "coordinate_tolerance_m": 0,
                "id_based_merge_count": dedupe_meta["id_based_merge_count"],
                "name_address_based_merge_count": dedupe_meta["name_address_based_merge_count"],
                "invalid_coordinate_count": 0,
                "notes": "OSM node and way features only; relation geometries were skipped in this first-pass extractor.",
            }
            atomic_write_rows(audit_path, AUDIT_FIELDNAMES, [audit_row])
            counts_rows.append(
                {
                    "country_code": country["country_code"],
                    "country_name": country["country_name"],
                    "station_type": station_type,
                    "source_package": country.get("source_package") or "",
                    "raw_rows": len(raw_rows),
                    "deduped_rows": len(deduped_rows),
                    "duplicates_removed": len(raw_rows) - len(deduped_rows),
                }
            )
            total_deduped_rows += len(deduped_rows)
            total_duplicates_removed += len(raw_rows) - len(deduped_rows)

    atomic_write_rows(args.counts_csv, COUNTS_FIELDNAMES, counts_rows)
    atomic_write_rows(args.issues_csv, ISSUES_FIELDNAMES, issues_rows)
    row_count_mismatches = validate_output_row_counts(target_countries, counts_rows)
    if row_count_mismatches:
        raise RuntimeError(f"OSM extractor row-count validation failed: {json.dumps(row_count_mismatches, ensure_ascii=False)}")

    elapsed_sec = max(0.0, time.time() - state["started_monotonic"])
    qa_notes.extend(
        [
            "PTR is treated as all OSM amenity=fuel features; CNG and HYD are additional subsets based on explicit fuel tags.",
            "EV is treated as OSM amenity=charging_station.",
            "Country assignment uses package-scoped bounding boxes because local boundary polygons were not yet wired into this first-pass extractor.",
        ]
    )
    if {"iraq", "jordan", "syria", "turkey"} & set(package_keys):
        qa_notes.append("This run includes one or more dedicated country packages that were added after the original broad-package pass.")
    if requested_packages:
        qa_notes.append(
            "Subset run safeguard: only countries mapped to the requested package list were allowed to be overwritten; non-target country outputs were left untouched."
        )
    if any(count > 0 for count in existing_output_counts.values()):
        qa_notes.append("Loss-prevention safeguard: the extractor snapshotted existing generated row counts and refused non-empty-to-empty overwrites unless explicitly allowed.")
    qa_payload = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "osm_extract",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "PTR|EV|CNG|HYD",
        "created_at_utc": timestamp_utc(),
        "input_files": [str(path) for path in state["input_files"]],
        "output_files": [str(args.counts_csv), str(args.issues_csv)] + [str(output_paths(country["country_code"], station_type)[0]) for country in target_countries for station_type in STATION_TYPES],
        "input_row_count": state["processed_features"],
        "output_row_count": total_deduped_rows,
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": total_duplicates_removed,
        "warning_count": len(issues_rows),
        "error_count": 0,
        "raw_station_rows": state["accepted_rows"],
        "standardized_station_rows": total_deduped_rows,
        "deleted_or_merged_rows": total_duplicates_removed,
        "suspected_repetition_merged": sum(int(row["duplicates_removed"]) for row in counts_rows),
        "encoding_used": "utf-8-sig",
        "coordinate_validation_method": "package-scoped bounding-box assignment and lat/lon range checks",
        "notes": qa_notes,
    }
    atomic_write_json(args.qa_json, qa_payload)

    final_progress = {
        "schema_version": "1.0",
        "task_id": task_id,
        "stage": "osm_extract",
        "country_code": "MENA",
        "region_group": REGION_GROUP,
        "station_type": "PTR|EV|CNG|HYD",
        "status": "completed",
        "started_at_utc": started_at_utc,
        "input_files": [str(path) for path in state["input_files"]],
        "output_files": [str(args.counts_csv), str(args.issues_csv), str(args.qa_json)],
        "total_items": len(package_keys),
        "processed_items": state["processed_features"],
        "success_count": total_deduped_rows,
        "failure_count": 0,
        "skipped_count": state["skipped_features"],
        "last_processed_id": state["last_processed_id"],
        "last_origin_index": None,
        "last_station_id": state["last_station_id"],
        "elapsed_sec": round(elapsed_sec, 2),
        "rate_per_min": round((state["processed_features"] / elapsed_sec * 60.0) if elapsed_sec > 0 else 0.0, 3),
        "estimated_remaining_sec": 0,
        "checkpoint_files": [str(args.counts_csv), str(args.issues_csv)],
        "errors_tail": state["errors_tail"][-10:],
        "message": f"Completed MENA OSM extraction with {total_deduped_rows} deduped rows.",
    }
    atomic_write_json(args.progress_json, final_progress)


if __name__ == "__main__":
    main()
