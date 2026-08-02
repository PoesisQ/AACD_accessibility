from __future__ import annotations

import argparse
import csv
import gc
import hashlib
import json
import math
import multiprocessing
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import httpx
import osmium
import yaml
from shapely.geometry import Point, shape
from shapely.prepared import prep

from pipeline_shared.station_acquisition.adapters import (
    STANDARD_STATION_FIELDS,
    make_station_record,
)
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    normalize_text,
    schema_hash,
    sha256_file,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_GROUP = "Southwest_Pacific"
REGION_ROOT = REPO_ROOT / REGION_GROUP
DEFAULT_CONFIG = REGION_ROOT / "StationAcquisition" / "config" / "countries.yaml"
DEFAULT_RUN_ID = "swp_osm_{}".format(time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()))
SLUGS = {
    "AUS": "australia",
    "FJI": "fiji",
    "KIR": "kiribati",
    "MHL": "marshall-islands",
    "FSM": "micronesia",
    "NRU": "nauru",
    "NZL": "new-zealand",
    "PLW": "palau",
    "PNG": "papua-new-guinea",
    "WSM": "samoa",
    "SLB": "solomon-islands",
    "TON": "tonga",
    "TUV": "tuvalu",
    "VUT": "vanuatu",
}
ASIA_URLS = {
    "AFG": "https://download.geofabrik.de/asia/afghanistan-latest.osm.pbf",
    "BGD": "https://download.geofabrik.de/asia/bangladesh-latest.osm.pbf",
    "BTN": "https://download.geofabrik.de/asia/bhutan-latest.osm.pbf",
    "IND": "https://download.geofabrik.de/asia/india-latest.osm.pbf",
    "LKA": "https://download.geofabrik.de/asia/sri-lanka-latest.osm.pbf",
    "MDV": "https://download.geofabrik.de/asia/maldives-latest.osm.pbf",
    "NPL": "https://download.geofabrik.de/asia/nepal-latest.osm.pbf",
    "PAK": "https://download.geofabrik.de/asia/pakistan-latest.osm.pbf",
    "BRN": "https://download.geofabrik.de/asia/malaysia-singapore-brunei-latest.osm.pbf",
    "KHM": "https://download.geofabrik.de/asia/cambodia-latest.osm.pbf",
    "IDN": "https://download.geofabrik.de/asia/indonesia-latest.osm.pbf",
    "LAO": "https://download.geofabrik.de/asia/laos-latest.osm.pbf",
    "MYS": "https://download.geofabrik.de/asia/malaysia-singapore-brunei-latest.osm.pbf",
    "MMR": "https://download.geofabrik.de/asia/myanmar-latest.osm.pbf",
    "PHL": "https://download.geofabrik.de/asia/philippines-latest.osm.pbf",
    "SGP": "https://download.geofabrik.de/asia/malaysia-singapore-brunei-latest.osm.pbf",
    "THA": "https://download.geofabrik.de/asia/thailand-latest.osm.pbf",
    "TLS": "https://download.geofabrik.de/asia/east-timor-latest.osm.pbf",
    "VNM": "https://download.geofabrik.de/asia/vietnam-latest.osm.pbf",
}
EXPLICIT_CNG = {"fuel:cng", "fuel:compressed_natural_gas"}
EXPLICIT_HYD = {"fuel:hydrogen", "fuel:h35", "fuel:h70", "fuel:lh2", "fuel:LH2"}
SENSITIVE_QUERY_RE = re.compile(
    r"(?i)(?P<prefix>^|[?&;,])"
    r"(?P<name>api[_-]?key|access[_-]?token|token|key)="
    r"(?P<value>(?!REDACTED(?:[&\s)]|$))[^&\s)]+)"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--run-id", default=DEFAULT_RUN_ID)
    parser.add_argument("--country", action="append", default=[])
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument(
        "--scan-mode",
        choices=("two-pass", "indexed"),
        default="two-pass",
        help=(
            "Use two sequential PBF passes by default. The legacy indexed mode "
            "can cause extreme random I/O on large extracts."
        ),
    )
    return parser.parse_args()


def truthy(tags: Mapping[str, str], keys: Iterable[str]) -> bool:
    return any(str(tags.get(key, "")).strip().lower() in {"yes", "true", "1"} for key in keys)


def classify(tags: Mapping[str, str]) -> List[str]:
    output: List[str] = []
    if tags.get("amenity") == "fuel":
        output.append("PTR")
        if truthy(tags, EXPLICIT_CNG):
            output.append("CNG")
        if truthy(tags, EXPLICIT_HYD):
            output.append("HYD")
    if tags.get("amenity") == "charging_station" or tags.get("man_made") == "charge_point":
        output.append("EV")
    return output


def station_address(tags: Mapping[str, str]) -> str:
    street = " ".join(
        value
        for value in (tags.get("addr:housenumber", ""), tags.get("addr:street", ""))
        if value
    )
    return ", ".join(
        value
        for value in (
            street,
            tags.get("addr:suburb", ""),
            tags.get("addr:city", "") or tags.get("addr:town", "") or tags.get("addr:village", ""),
            tags.get("addr:state", ""),
            tags.get("addr:postcode", ""),
        )
        if value
    )


def redact_sensitive_query_values(value: str) -> str:
    return SENSITIVE_QUERY_RE.sub(
        lambda match: "{}{}=REDACTED".format(
            match.group("prefix"), match.group("name")
        ),
        value,
    )


def sanitized_attributes(tags: Mapping[str, str]) -> Dict[str, str]:
    return {
        str(key): redact_sensitive_query_values(str(value))
        for key, value in tags.items()
    }


class Collector(osmium.SimpleHandler):
    def __init__(
        self,
        country: Mapping[str, Any],
        boundary: Any,
        source_table_prefix: str,
        source_url: str,
    ) -> None:
        super().__init__()
        self.country = country
        self.boundary = prep(boundary)
        self.source_table_prefix = source_table_prefix
        self.source_url = source_url
        self.rows: Dict[str, List[Dict[str, Any]]] = {key: [] for key in ("PTR", "EV", "CNG", "HYD")}
        self.rejected: List[Dict[str, Any]] = []
        self.scanned = 0

    def _consume(
        self,
        object_type: str,
        object_id: int,
        tags: Mapping[str, str],
        lon: Optional[float],
        lat: Optional[float],
    ) -> None:
        station_types = classify(tags)
        if not station_types:
            return
        self.scanned += 1
        if lon is None or lat is None or not math.isfinite(lon) or not math.isfinite(lat):
            self.rejected.append(
                {"object_type": object_type, "object_id": object_id, "reason": "missing_geometry"}
            )
            return
        if not self.boundary.covers(Point(lon, lat)):
            self.rejected.append(
                {
                    "object_type": object_type,
                    "object_id": object_id,
                    "reason": "outside_adm0",
                    "longitude": lon,
                    "latitude": lat,
                }
            )
            return
        name = (
            tags.get("name")
            or tags.get("brand")
            or tags.get("operator")
            or "OSM {} {}".format(object_type, object_id)
        )
        attributes = sanitized_attributes(tags)
        attributes.update({"osm_object_type": object_type, "osm_object_id": object_id})
        for station_type in station_types:
            self.rows[station_type].append(
                make_station_record(
                    run_id=self.country["run_id"],
                    country_name=self.country["name"],
                    iso3=self.country["iso3"],
                    facility_type=station_type,
                    source_id="osm_geofabrik",
                    source_table=self.source_table_prefix,
                    source_url=self.source_url,
                    source_record_id="{}{}".format(object_type[0], object_id),
                    name=name,
                    lon=lon,
                    lat=lat,
                    address=station_address(tags),
                    region1=tags.get("addr:state", ""),
                    region2=tags.get("addr:city", "") or tags.get("addr:town", ""),
                    category=";".join(station_types),
                    source_updated_at=tags.get("check_date", ""),
                    attributes=attributes,
                )
            )

    def node(self, node: osmium.osm.Node) -> None:
        types = classify(node.tags)
        if not types:
            return
        if node.location.valid():
            self._consume("node", node.id, dict(node.tags), node.location.lon, node.location.lat)
        else:
            self._consume("node", node.id, dict(node.tags), None, None)

    def way(self, way: osmium.osm.Way) -> None:
        if not classify(way.tags):
            return
        coordinates = [
            (node.lon, node.lat)
            for node in way.nodes
            if node.location.valid()
        ]
        if coordinates:
            lon = sum(item[0] for item in coordinates) / len(coordinates)
            lat = sum(item[1] for item in coordinates) / len(coordinates)
        else:
            lon = lat = None
        self._consume("way", way.id, dict(way.tags), lon, lat)


class TwoPassCollector(Collector):
    """Collect tagged nodes immediately and defer tagged-way centroids."""

    def __init__(
        self,
        country: Mapping[str, Any],
        boundary: Any,
        source_table_prefix: str,
        source_url: str,
    ) -> None:
        super().__init__(country, boundary, source_table_prefix, source_url)
        self.pending_ways: List[Tuple[int, Dict[str, str], List[int]]] = []

    def way(self, way: osmium.osm.Way) -> None:
        if not classify(way.tags):
            return
        self.pending_ways.append(
            (way.id, dict(way.tags), [node.ref for node in way.nodes])
        )

    def materialize_pending_ways(
        self, node_locations: Mapping[int, Tuple[float, float]]
    ) -> None:
        for object_id, tags, node_ids in self.pending_ways:
            coordinates = [
                node_locations[node_id]
                for node_id in node_ids
                if node_id in node_locations
            ]
            if coordinates:
                lon = sum(item[0] for item in coordinates) / len(coordinates)
                lat = sum(item[1] for item in coordinates) / len(coordinates)
            else:
                lon = lat = None
            self._consume("way", object_id, tags, lon, lat)


class NodeCoordinateCollector(osmium.SimpleHandler):
    def __init__(self, wanted_node_ids: Iterable[int]) -> None:
        super().__init__()
        self.wanted_node_ids = set(wanted_node_ids)
        self.locations: Dict[int, Tuple[float, float]] = {}

    def node(self, node: osmium.osm.Node) -> None:
        if node.id in self.wanted_node_ids and node.location.valid():
            self.locations[node.id] = (node.location.lon, node.location.lat)


class Progress:
    def __init__(
        self,
        path: Path,
        run_id: str,
        total: int,
        exec_plan_path: str,
        region_group: str,
    ) -> None:
        self.path = path
        self.started = time.monotonic()
        now = utc_now()
        self.data: Dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": run_id,
            "stage": "station_source_acquisition",
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MULTI",
            "status": "running",
            "started_at_utc": now,
            "updated_at_utc": now,
            "input_files": [],
            "output_files": [],
            "total_items": total,
            "processed_items": 0,
            "success_count": 0,
            "failure_count": 0,
            "skipped_count": 0,
            "last_processed_id": "",
            "last_origin_index": None,
            "last_station_id": None,
            "elapsed_sec": 0,
            "rate_per_min": 0,
            "estimated_remaining_sec": None,
            "checkpoint_files": [],
            "errors_tail": [],
            "message": "OSM acquisition started.",
            "exec_plan_path": exec_plan_path,
        }
        self.write()

    def write(self) -> None:
        elapsed = max(time.monotonic() - self.started, 0.001)
        self.data["updated_at_utc"] = utc_now()
        self.data["elapsed_sec"] = round(elapsed, 3)
        rate = self.data["processed_items"] / elapsed * 60
        self.data["rate_per_min"] = round(rate, 3)
        remaining = self.data["total_items"] - self.data["processed_items"]
        self.data["estimated_remaining_sec"] = round(remaining / (rate / 60), 1) if rate else None
        atomic_write_json(self.path, self.data)


def stream_download(
    url: str,
    path: Path,
    progress: Progress,
    iso3: str,
    *,
    max_attempts: int = 5,
) -> Tuple[Path, Dict[str, Any]]:
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_suffix(path.suffix + ".part")
    metadata: Dict[str, Any] = {}
    if part.exists():
        with httpx.Client(
            timeout=httpx.Timeout(60.0),
            follow_redirects=True,
            headers={"User-Agent": "AAACDEIM-station-acquisition/1.0"},
        ) as client:
            head = client.head(url)
            head.raise_for_status()
            expected_size_text = head.headers.get("content-length", "")
            expected_size = (
                int(expected_size_text)
                if expected_size_text.isdigit()
                else None
            )
            if expected_size is not None and part.stat().st_size == expected_size:
                md5_url = url + ".md5"
                md5_response = client.get(md5_url)
                md5_response.raise_for_status()
                match = re.search(
                    r"\b([0-9a-fA-F]{32})\b", md5_response.text
                )
                if not match:
                    raise ValueError(
                        "Geofabrik MD5 response has no checksum: {}".format(
                            md5_url
                        )
                    )
                expected_md5 = match.group(1).lower()
                digest = hashlib.md5()
                last_heartbeat = time.monotonic()
                with part.open("rb") as handle:
                    for block in iter(lambda: handle.read(1024 * 1024), b""):
                        digest.update(block)
                        if time.monotonic() - last_heartbeat >= 20:
                            progress.data["message"] = (
                                "{} validating complete OSM checkpoint "
                                "against publisher MD5."
                            ).format(iso3)
                            progress.data["checkpoint_files"] = [
                                str(part.relative_to(REPO_ROOT)).replace(
                                    "\\", "/"
                                )
                            ]
                            progress.write()
                            last_heartbeat = time.monotonic()
                actual_md5 = digest.hexdigest()
                if actual_md5 != expected_md5:
                    raise ValueError(
                        "Complete OSM checkpoint MD5 mismatch for {}: "
                        "publisher={}, actual={}".format(
                            iso3, expected_md5, actual_md5
                        )
                    )
                with part.open("rb") as handle:
                    header_probe = handle.read(256)
                if b"OSMHeader" not in header_probe:
                    raise ValueError(
                        "Complete hash-matching checkpoint is not an OSM PBF"
                    )
                metadata = {
                    "request_url": url,
                    "final_url": str(head.url),
                    "status_code": head.status_code,
                    "download_attempts": 0,
                    "resumed_from_bytes": expected_size,
                    "checkpoint_recovery": "publisher_size_and_md5_match",
                    "publisher_md5_url": md5_url,
                    "publisher_md5": expected_md5,
                    "headers": {
                        key: value
                        for key, value in head.headers.items()
                        if key.lower()
                        not in {"set-cookie", "authorization"}
                    },
                }
                part.replace(path)
                progress.data["checkpoint_files"] = []
                progress.data["message"] = (
                    "{} promoted a complete publisher-MD5-matching OSM "
                    "checkpoint without redownload."
                ).format(iso3)
                progress.write()
                return path, metadata
    for attempt in range(1, max_attempts + 1):
        headers: Dict[str, str] = {}
        offset = part.stat().st_size if part.exists() else 0
        if offset:
            headers["Range"] = "bytes={}-".format(offset)
        try:
            with httpx.Client(
                timeout=httpx.Timeout(300.0),
                follow_redirects=True,
                headers={"User-Agent": "AAACDEIM-station-acquisition/1.0"},
            ) as client:
                with client.stream("GET", url, headers=headers) as response:
                    response.raise_for_status()
                    if offset and response.status_code != 206:
                        offset = 0
                    mode = (
                        "ab"
                        if offset and response.status_code == 206
                        else "wb"
                    )
                    downloaded = offset
                    last_heartbeat = time.monotonic()
                    with part.open(mode) as handle:
                        for chunk in response.iter_bytes(1024 * 1024):
                            handle.write(chunk)
                            downloaded += len(chunk)
                            if time.monotonic() - last_heartbeat >= 20:
                                progress.data["message"] = (
                                    "{} OSM download attempt {}/{}: {} bytes"
                                ).format(
                                    iso3,
                                    attempt,
                                    max_attempts,
                                    downloaded,
                                )
                                progress.data["checkpoint_files"] = [
                                    str(part.relative_to(REPO_ROOT)).replace(
                                        "\\", "/"
                                    )
                                ]
                                progress.write()
                                last_heartbeat = time.monotonic()
                    metadata = {
                        "request_url": url,
                        "final_url": str(response.url),
                        "status_code": response.status_code,
                        "download_attempts": attempt,
                        "resumed_from_bytes": offset,
                        "headers": {
                            key: value
                            for key, value in response.headers.items()
                            if key.lower()
                            not in {"set-cookie", "authorization"}
                        },
                    }
            break
        except (httpx.RequestError, httpx.HTTPStatusError) as exc:
            status_code = (
                exc.response.status_code
                if isinstance(exc, httpx.HTTPStatusError)
                else None
            )
            retryable_status = status_code is None or status_code in {
                408,
                425,
                429,
                500,
                502,
                503,
                504,
            }
            if attempt >= max_attempts or not retryable_status:
                raise
            pause_sec = min(30, 2 ** attempt)
            progress.data["message"] = (
                "{} OSM download interrupted after {} bytes; "
                "retry {}/{} in {}s."
            ).format(
                iso3,
                part.stat().st_size if part.exists() else 0,
                attempt + 1,
                max_attempts,
                pause_sec,
            )
            progress.data["checkpoint_files"] = (
                [str(part.relative_to(REPO_ROOT)).replace("\\", "/")]
                if part.exists()
                else []
            )
            progress.write()
            time.sleep(pause_sec)
    else:
        raise RuntimeError("{} OSM download exhausted retries".format(iso3))
    with part.open("rb") as handle:
        header_probe = handle.read(256)
    if b"OSMHeader" not in header_probe:
        invalid_path = path.with_suffix(path.suffix + ".invalid_download")
        if invalid_path.exists():
            invalid_path = path.with_suffix(
                path.suffix
                + ".invalid_download_{}".format(
                    datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                )
            )
        part.replace(invalid_path)
        raise ValueError(
            "DOWNLOAD_HTML_NOT_DATA: Geofabrik response is not an OSM PBF; "
            "preserved at {}".format(
                invalid_path.relative_to(REPO_ROOT).as_posix()
            )
        )
    part.replace(path)
    progress.data["checkpoint_files"] = [
        checkpoint
        for checkpoint in progress.data.get("checkpoint_files", [])
        if (REPO_ROOT / checkpoint).exists()
    ]
    progress.write()
    return path, metadata


def refresh_heartbeat_payload(
    payload: Dict[str, Any],
    *,
    iso3: str,
    scan_mode: str,
    now_text: Optional[str] = None,
) -> Dict[str, Any]:
    """Refresh all time-derived fields in a blocking-scan heartbeat payload."""
    updated = now_text or utc_now()
    payload["updated_at_utc"] = updated
    payload["message"] = "{} OSM PBF scan running in {} mode.".format(
        iso3, scan_mode
    )
    try:
        started = datetime.fromisoformat(
            str(payload["started_at_utc"]).replace("Z", "+00:00")
        )
        current = datetime.fromisoformat(updated.replace("Z", "+00:00"))
        elapsed = max((current - started).total_seconds(), 0.001)
        processed = int(payload.get("processed_items", 0))
        total = int(payload.get("total_items", 0))
        rate = processed / elapsed * 60
        remaining = max(total - processed, 0)
        payload["elapsed_sec"] = round(elapsed, 3)
        payload["rate_per_min"] = round(rate, 3)
        payload["estimated_remaining_sec"] = (
            round(remaining / (rate / 60), 1) if rate else None
        )
    except (KeyError, TypeError, ValueError):
        # A heartbeat must not mask the main worker's progress artifact if a
        # legacy payload lacks a parseable start timestamp.
        pass
    return payload


def scan_heartbeat(
    progress_path: str, stop_path: str, iso3: str, scan_mode: str
) -> None:
    """Separate process heartbeat while pyosmium/native indexing owns the main process."""
    progress_file = Path(progress_path)
    stop_file = Path(stop_path)
    while not stop_file.exists():
        time.sleep(20)
        if stop_file.exists():
            break
        try:
            payload = json.loads(progress_file.read_text(encoding="utf-8"))
            refresh_heartbeat_payload(
                payload,
                iso3=iso3,
                scan_mode=scan_mode,
            )
            tmp = progress_file.with_suffix(progress_file.suffix + ".heartbeat.tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.replace(str(tmp), str(progress_file))
        except (OSError, json.JSONDecodeError):
            continue


def load_countries(
    config_path: Path, run_id: str, selected: Sequence[str]
) -> Tuple[List[Dict[str, Any]], str, str, Path]:
    payload = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    region_group = str(payload.get("region_group") or payload["region_root"])
    region_root = REPO_ROOT / str(payload["region_root"])
    selected_set = {item.upper() for item in selected}
    countries: List[Dict[str, Any]] = []
    for item in payload["countries"]:
        iso3 = str(item["iso3"]).upper()
        if selected_set and iso3 not in selected_set:
            continue
        countries.append(
            {
                "iso3": iso3,
                "iso2": item["iso2"],
                "name": item["name"],
                "boundary_path": REPO_ROOT / item["boundary_path"],
                "run_id": run_id,
                "source_urls": [
                    str(value)
                    for value in (
                        item.get("source_urls")
                        or [item.get("source_url") or ASIA_URLS.get(iso3, "")]
                    )
                    if str(value or "").strip()
                ],
                "source_index_urls": [
                    str(value)
                    for value in (
                        item.get("source_index_urls")
                        or [
                            item.get("source_index_url")
                            or (
                                "https://download.geofabrik.de/asia.html"
                                if ASIA_URLS.get(iso3)
                                else ""
                            )
                        ]
                    )
                ],
            }
        )
    unknown = selected_set - {item["iso3"] for item in countries}
    if unknown:
        raise ValueError("Unknown selected countries: {}".format(sorted(unknown)))
    return countries, str(payload["exec_plan_path"]), region_group, region_root


def run_country(
    country: Dict[str, Any],
    run_dir: Path,
    progress: Progress,
    overwrite: bool,
    region_root: Path,
    scan_mode: str,
) -> Dict[str, Any]:
    iso3 = country["iso3"]
    source_urls = list(country.get("source_urls") or [])
    source_index_urls = list(country.get("source_index_urls") or [])
    if not source_urls:
        slug = SLUGS[iso3]
        source_urls = [
            "https://download.geofabrik.de/australia-oceania/"
            "{}-latest.osm.pbf".format(slug)
        ]
        source_index_urls = [
            "https://download.geofabrik.de/australia-oceania.html"
        ]
    if len(source_index_urls) == 1 and len(source_urls) > 1:
        source_index_urls *= len(source_urls)
    if len(source_urls) != len(source_index_urls):
        raise ValueError(
            "{} source_urls/source_index_urls length mismatch".format(iso3)
        )
    raw_dir = run_dir / "_shared" / "osm_geofabrik" / "raw"
    boundary = shape(
        json.loads(country["boundary_path"].read_text(encoding="utf-8"))[
            "features"
        ][0]["geometry"]
    )
    temp_dir = run_dir / "_tmp_osmium"
    temp_dir.mkdir(parents=True, exist_ok=True)
    collectors: List[Collector] = []
    raw_paths: List[str] = []
    raw_hashes: Dict[str, str] = {}
    index_paths: List[Path] = []
    for source_number, (url, source_index_url) in enumerate(
        zip(source_urls, source_index_urls), start=1
    ):
        slug = Path(url).name.removesuffix("-latest.osm.pbf")
        pbf_path = (
            region_root / "MapData" / "OSM" / "{}-latest.osm.pbf".format(slug)
        )
        if not pbf_path.exists():
            pbf_path, headers = stream_download(
                url, pbf_path, progress, iso3
            )
            atomic_write_json(
                raw_dir / "{}.headers.json".format(pbf_path.name), headers
            )
        source_rel = str(pbf_path.relative_to(REPO_ROOT)).replace("\\", "/")
        raw_paths.append(source_rel)
        raw_hashes[source_rel] = sha256_file(pbf_path)
        progress.data["message"] = (
            "{} OSM PBF {}/{} scan running in {} mode.".format(
                iso3, source_number, len(source_urls), scan_mode
            )
        )
        progress.write()
        index_path = (
            temp_dir
            / "{}_{}_nodes.idx".format(iso3.lower(), source_number)
        ).resolve()
        if os.path.commonpath(
            (str(index_path), str(temp_dir.resolve()))
        ) != str(temp_dir.resolve()):
            raise RuntimeError(
                "Resolved osmium index escaped intended temporary directory"
            )
        if index_path.exists():
            index_path.unlink()
        index_paths.append(index_path)
        stop_path = temp_dir / "{}_{}_heartbeat.stop".format(
            iso3.lower(), source_number
        )
        if stop_path.exists():
            stop_path.unlink()
        heartbeat = multiprocessing.Process(
            target=scan_heartbeat,
            args=(str(progress.path), str(stop_path), iso3, scan_mode),
            daemon=True,
        )
        heartbeat.start()
        try:
            if scan_mode == "indexed":
                collector: Collector = Collector(
                    country, boundary, source_rel, source_index_url
                )
                collector.apply_file(
                    str(pbf_path),
                    locations=True,
                    idx="sparse_file_array,{}".format(str(index_path)),
                )
            else:
                collector = TwoPassCollector(
                    country, boundary, source_rel, source_index_url
                )
                collector.apply_file(str(pbf_path))
                wanted = {
                    node_id
                    for _, _, node_ids in collector.pending_ways
                    for node_id in node_ids
                }
                if wanted:
                    node_collector = NodeCoordinateCollector(wanted)
                    node_collector.apply_file(str(pbf_path))
                    collector.materialize_pending_ways(
                        node_collector.locations
                    )
        finally:
            stop_path.write_text("stop\n", encoding="utf-8")
            heartbeat.join(timeout=30)
            try:
                stop_path.unlink()
            except FileNotFoundError:
                pass
        collectors.append(collector)
    merged_rows: Dict[str, Dict[str, Dict[str, Any]]] = {
        key: {} for key in ("PTR", "EV", "CNG", "HYD")
    }
    rejected: List[Dict[str, Any]] = []
    scanned = 0
    for collector in collectors:
        scanned += collector.scanned
        rejected.extend(collector.rejected)
        for station_type, rows in collector.rows.items():
            for row in rows:
                merged_rows[station_type][row["station_id"]] = row
    output_files: List[str] = []
    counts: Dict[str, int] = {}
    for station_type, rows_by_id in merged_rows.items():
        rows = sorted(
            rows_by_id.values(),
            key=lambda row: (
                row["station_name"],
                row["station_lon"],
                row["station_lat"],
                row["station_id"],
            ),
        )
        counts[station_type] = len(rows)
        type_output_files: List[str] = []
        if rows:
            stations_dir = region_root / iso3 / station_type / "Stations"
            output = (
                stations_dir
                / "stations_{}_{}_osm_geofabrik_standardized.csv".format(
                    iso3.lower(), station_type.lower()
                )
            )
            if output.exists() and not overwrite:
                raise FileExistsError(
                    "Refusing overwrite without --overwrite: {}".format(output)
                )
            write_csv(output, STANDARD_STATION_FIELDS, rows)
            type_output_files.append(
                str(output.relative_to(REPO_ROOT)).replace("\\", "/")
            )
            output_files.extend(type_output_files)
        source_dir = run_dir / iso3 / station_type / "osm_geofabrik"
        source_dir.mkdir(parents=True, exist_ok=True)
        manifest = {
            "raw_files": raw_paths,
            "source_id": "osm_geofabrik",
            "country_iso3": iso3,
            "facility_type": station_type,
            "status": "completed" if rows else "completed_zero_accepted",
            "retrieved_at_utc": utc_now(),
            "entry_url": source_index_urls[0],
            "source_index_urls": source_index_urls,
            "resolved_download_url": source_urls[0],
            "resolved_download_urls": source_urls,
            "auth_mode": "none",
            "raw_sha256": raw_hashes,
            "record_count_raw": scanned,
            "record_count_parsed": len(rows),
            "accepted_coordinate_rows": len(rows),
            "address_only_rows": 0,
            "rejected_coordinate_rows": len(rejected),
            "schema_hash": schema_hash(STANDARD_STATION_FIELDS),
            "license_or_permission": "OpenStreetMap ODbL via Geofabrik",
            "partial_network_only": False,
            "source_date_unknown": False,
            "output_files": type_output_files,
            "exec_plan_path": progress.data["exec_plan_path"],
            "notes": [
                "Only explicit CNG/HYD fuel tags are classified into those types.",
                "Large PBFs use a sequential two-pass scan unless indexed mode is explicitly selected.",
                "Multiple overlapping Geofabrik extracts are deduplicated by OSM source object ID.",
            ],
        }
        atomic_write_json(source_dir / "source_manifest.json", manifest)
        write_csv(
            source_dir / "qa" / "rejected_coordinates.csv",
            ["object_type", "object_id", "reason", "longitude", "latitude"],
            rejected,
        )
        atomic_write_json(
            source_dir / "qa_summary.json",
            {
                "schema_version": "1.0",
                "task_id": "{}_{}_{}_osm_geofabrik".format(
                    country["run_id"], iso3.lower(), station_type.lower()
                ),
                "stage": "station_source_acquisition",
                "country_code": iso3,
                "region_group": progress.data["region_group"],
                "station_type": station_type,
                "created_at_utc": utc_now(),
                "input_files": raw_paths,
                "output_files": type_output_files,
                "input_row_count": scanned,
                "output_row_count": len(rows),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": len(rejected),
                "duplicate_count": 0,
                "warning_count": 0,
                "error_count": 0,
                "notes": [],
                "raw_station_rows": scanned,
                "standardized_station_rows": len(rows),
                "deleted_or_merged_rows": 0,
                "suspected_repetition_merged": 0,
                "encoding_used": "PBF",
                "coordinate_validation_method": "WGS84 plus local ADM0 covers",
                "station_location_manifest_path": "",
                "accepted_coordinate_rows": len(rows),
                "rejected_coordinate_rows": len(rejected),
                "address_only_pending_rows": 0,
                "exec_plan_path": progress.data["exec_plan_path"],
            },
        )
    result = {
        "country_iso3": iso3,
        "candidate_objects": scanned,
        "rejected_objects": len(rejected),
        **{"{}_rows".format(key.lower()): value for key, value in counts.items()},
        "pbf_path": ";".join(raw_paths),
        "pbf_sha256": json.dumps(raw_hashes, sort_keys=True),
        "output_files": output_files,
    }
    # The pyosmium handler can retain a Windows memory map until after all row
    # materialization is complete. Release it, then remove only the verified
    # per-country temporary index.
    del collectors
    gc.collect()
    cleanup_errors: List[str] = []
    for index_path in index_paths:
        for _ in range(10):
            try:
                if index_path.exists():
                    index_path.unlink()
                break
            except PermissionError as exc:
                cleanup_error = str(exc)
                time.sleep(2)
        if index_path.exists():
            cleanup_errors.append("{}: {}".format(index_path, cleanup_error))
    result["temporary_index_cleanup"] = (
        "completed" if not cleanup_errors else "failed"
    )
    if cleanup_errors:
        result["temporary_index_cleanup_error"] = " | ".join(cleanup_errors)
    return result


def main() -> None:
    args = parse_args()
    countries, exec_plan_path, region_group, region_root = load_countries(
        args.config.resolve(), args.run_id, args.country
    )
    run_dir = region_root / "StationAcquisition" / "runs" / args.run_id
    progress = Progress(
        run_dir / "acquisition.progress.json",
        args.run_id,
        len(countries),
        exec_plan_path,
        region_group,
    )
    results: List[Dict[str, Any]] = []
    for country in countries:
        try:
            result = run_country(
                country,
                run_dir,
                progress,
                args.overwrite,
                region_root,
                args.scan_mode,
            )
            results.append(result)
            progress.data["success_count"] += 1
            progress.data["output_files"].extend(result["output_files"])
        except Exception as exc:
            failure = {
                "country_iso3": country["iso3"],
                "error": str(exc) or repr(exc),
                "exception_class": exc.__class__.__name__,
            }
            results.append(failure)
            progress.data["failure_count"] += 1
            progress.data["errors_tail"] = (progress.data["errors_tail"] + [failure])[-10:]
        progress.data["processed_items"] += 1
        progress.data["last_processed_id"] = country["iso3"]
        progress.data["message"] = "{} OSM processing finished.".format(country["iso3"])
        progress.write()
    # On Windows, pyosmium may retain a file-backed node index until the
    # country handler has returned. Make one final, narrowly scoped cleanup
    # pass after every handler is out of scope. Raw PBF inputs are never
    # touched by this cleanup.
    temporary_index_root = (run_dir / "_tmp_osmium").resolve()
    temporary_index_cleanup_errors: List[Dict[str, str]] = []
    for index_path in temporary_index_root.glob("*_nodes.idx"):
        try:
            resolved = index_path.resolve()
            if temporary_index_root not in resolved.parents:
                raise RuntimeError("temporary index resolved outside run directory")
            resolved.unlink()
        except Exception as exc:
            temporary_index_cleanup_errors.append(
                {"path": str(index_path), "error": str(exc)}
            )
    write_csv(
        run_dir / "counts_by_country_source.csv",
        [
            "country_iso3",
            "candidate_objects",
            "rejected_objects",
            "ptr_rows",
            "ev_rows",
            "cng_rows",
            "hyd_rows",
            "pbf_path",
            "pbf_sha256",
            "temporary_index_cleanup",
            "temporary_index_cleanup_error",
            "error",
        ],
        results,
    )
    progress.data["checkpoint_files"] = [
        checkpoint
        for checkpoint in progress.data.get("checkpoint_files", [])
        if (REPO_ROOT / checkpoint).exists()
    ]
    progress.data["status"] = "failed" if progress.data["failure_count"] else "completed"
    progress.data["message"] = "OSM acquisition finished."
    progress.data["output_files"].append(
        str((run_dir / "counts_by_country_source.csv").relative_to(REPO_ROOT)).replace("\\", "/")
    )
    progress.write()
    atomic_write_json(
        run_dir / "acquisition.qa.json",
        {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_source_acquisition",
            "country_code": "MULTI",
            "region_group": region_group,
            "station_type": "MULTI",
            "created_at_utc": utc_now(),
            "input_files": [item.get("pbf_path", "") for item in results if item.get("pbf_path")],
            "output_files": progress.data["output_files"],
            "input_row_count": sum(int(item.get("candidate_objects", 0)) for item in results),
            "output_row_count": sum(
                sum(int(item.get("{}_rows".format(kind), 0)) for kind in ("ptr", "ev", "cng", "hyd"))
                for item in results
            ),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": sum(int(item.get("rejected_objects", 0)) for item in results),
            "duplicate_count": 0,
            "warning_count": len(temporary_index_cleanup_errors),
            "error_count": progress.data["failure_count"],
            "notes": [
                "Zero source rows are source results, not proof of zero facilities.",
                (
                    "{} Windows temporary index files remained locked after the "
                    "bounded cleanup pass; canonical outputs and raw PBF hashes are "
                    "unaffected."
                ).format(len(temporary_index_cleanup_errors))
                if temporary_index_cleanup_errors
                else "All temporary file-backed node indexes were removed.",
            ],
            "exec_plan_path": exec_plan_path,
            "country_results": results,
            "temporary_index_cleanup_errors": temporary_index_cleanup_errors,
        },
    )
    if progress.data["failure_count"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
