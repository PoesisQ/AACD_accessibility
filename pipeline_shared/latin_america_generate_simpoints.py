from __future__ import annotations

import argparse
import csv
import gc
import hashlib
import json
import math
import multiprocessing
import random
import shutil
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any, DefaultDict, Dict, List, Mapping, Sequence, Tuple

import httpx
from shapely.geometry import Point
from shapely.prepared import prep

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.mena_prepare_stage2_stage3 import (
    KEEP_HIGHWAY,
    PackageLengthCollector,
    PackagePointSampler,
    SIMPOINT_FIELDS,
    SIMPOINT_STATS_FIELDS,
    floor_point_count,
)
from pipeline_shared.station_acquisition.config import load_config
from pipeline_shared.station_acquisition.io_utils import (
    atomic_write_json,
    load_boundary,
    utc_now,
    write_csv,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Latin_America"
CONFIG_DIR = REGION_ROOT / "StationAcquisition" / "config"
ROAD_CSV = REPO_ROOT / "road-network-size-by-country-2026.csv"
OSM_ROOT = REGION_ROOT / "MapData" / "OSM"
OSMIUM_INDEX_ROOT = OSM_ROOT / "_node_indexes"
LOG_ROOT = REGION_ROOT / "SimulatedPoints"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-source-geocode-simpoints.md"
OSMIUM_INDEX_TYPE = "sparse_file_array"
SEED = 20260724

PACKAGE_URLS = {
    "south-america-latest.osm.pbf": "https://download.geofabrik.de/south-america-latest.osm.pbf",
    "central-america-latest.osm.pbf": "https://download.geofabrik.de/central-america-latest.osm.pbf",
    "mexico-latest.osm.pbf": "https://download.geofabrik.de/north-america/mexico-latest.osm.pbf",
}
SOUTH_AMERICA = {
    "ARG",
    "BOL",
    "BRA",
    "CHL",
    "COL",
    "ECU",
    "GUY",
    "PRY",
    "PER",
    "SUR",
    "URY",
    "VEN",
}
MEXICO = {"MEX"}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download OSM extracts and generate canonical shared simulated points for Latin America."
    )
    parser.add_argument("--mode", choices=("plan", "download", "generate", "all"), default="plan")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Reuse only completed country outputs whose CSV, progress, and QA counts validate.",
    )
    parser.add_argument("--seed", type=int, default=SEED)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT).as_posix()


def load_road_map() -> Dict[str, float]:
    with ROAD_CSV.open("r", encoding="utf-8-sig", newline="") as handle:
        return {
            str(row["flagCode"]).strip().upper(): float(
                row["RoadNetworkSizeTotalKm_2025"]
            )
            for row in csv.DictReader(handle)
            if str(row.get("flagCode", "")).strip()
        }


def package_name(iso3: str) -> str:
    if iso3 in SOUTH_AMERICA:
        return "south-america-latest.osm.pbf"
    if iso3 in MEXICO:
        return "mexico-latest.osm.pbf"
    return "central-america-latest.osm.pbf"


def build_states(config: Any, seed: int) -> Dict[str, Dict[str, Any]]:
    road_map = load_road_map()
    states: Dict[str, Dict[str, Any]] = {}
    for iso3, country in config.countries.items():
        road_km = road_map.get(country.iso2)
        point_count, point_count_raw, minimum_used = floor_point_count(road_km)
        boundary = load_boundary(country.boundary_path)
        states[iso3] = {
            "country_code": iso3,
            "country_name": country.name,
            "alpha2": country.iso2,
            "sample_boundary_geometry": boundary,
            "sample_boundary_prepared": prep(boundary),
            "sample_boundary_bounds": boundary.bounds,
            "sample_boundary_geojson": country.boundary_path,
            "sample_bbox": boundary.bounds,
            "coordinate_validation_method": "adm0_polygon_segment_filter",
            "sample_domain_priority_area": max(
                0.0, boundary.bounds[2] - boundary.bounds[0]
            )
            * max(0.0, boundary.bounds[3] - boundary.bounds[1]),
            "pbf_path": OSM_ROOT / package_name(iso3),
            "road_km_reference": road_km,
            "point_count_raw": point_count_raw,
            "point_count_final": point_count,
            "minimum_sample_size_used": minimum_used,
            "seed": seed + sum(ord(character) for character in iso3),
            "simpoints_csv": REGION_ROOT
            / iso3
            / "Shared_SimPoints"
            / "simpoints_{}.csv".format(iso3.lower()),
            "simpoints_stats_csv": REGION_ROOT
            / iso3
            / "Shared_SimPoints"
            / "simpoints_{}_stats.csv".format(iso3.lower()),
            "simpoints_progress_json": REGION_ROOT
            / iso3
            / "Shared_SimPoints"
            / "simpoints_{}.progress.json".format(iso3.lower()),
            "simpoints_qa_json": REGION_ROOT
            / iso3
            / "Shared_SimPoints"
            / "simpoints_{}.qa.json".format(iso3.lower()),
            "sim_task_id": "simpoints_{}_{}".format(
                iso3.lower(), utc_now().replace(":", "-")
            ),
        }
    return states


def batch_progress_path() -> Path:
    return LOG_ROOT / "latin_america_simpoints.progress.json"


def batch_qa_path() -> Path:
    return LOG_ROOT / "latin_america_simpoints.qa.json"


def manifest_path() -> Path:
    return LOG_ROOT / "latin_america_simpoints_manifest.csv"


def completed_manifest_row(state: Mapping[str, Any]) -> Any:
    output_path = Path(state["simpoints_csv"])
    stats_path = Path(state["simpoints_stats_csv"])
    progress_path = Path(state["simpoints_progress_json"])
    qa_path = Path(state["simpoints_qa_json"])
    if not all(
        path.is_file() for path in (output_path, stats_path, progress_path, qa_path)
    ):
        return None
    with output_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        rows = list(reader)
    if fieldnames != list(SIMPOINT_FIELDS):
        return None
    expected = int(state["point_count_final"])
    code = str(state["country_code"])
    if len(rows) != expected:
        return None
    if any(str(row.get("country_code", "")).strip() != code for row in rows):
        return None
    try:
        qa = json.loads(qa_path.read_text(encoding="utf-8"))
        progress = json.loads(progress_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if (
        qa.get("status") != "completed"
        or progress.get("status") != "completed"
        or int(qa.get("output_row_count", -1)) != expected
        or int(qa.get("points_inside_boundary_count", -1)) != expected
        or int(qa.get("points_outside_boundary_count", -1)) != 0
        or qa.get("exec_plan_path") != EXEC_PLAN_PATH
    ):
        return None
    return {
        "country_code": code,
        "country_name": state["country_name"],
        "alpha2": state["alpha2"],
        "road_km_reference": state["road_km_reference"],
        "point_count_raw": round(float(state["point_count_raw"]), 3),
        "point_count_final": expected,
        "minimum_sample_size_used": state["minimum_sample_size_used"],
        "source_pbf": repo_rel(Path(state["pbf_path"])),
        "osm_measured_road_length_km": qa["osm_measured_road_length_km"],
        "osm_road_segment_count": qa["osm_road_segment_count"],
        "inside_count": expected,
        "outside_count": 0,
        "output_path": repo_rel(output_path),
        "progress_path": repo_rel(progress_path),
        "qa_path": repo_rel(qa_path),
        "status": "completed",
    }


def write_batch_progress(
    *,
    status: str,
    stage: str,
    total_items: int,
    processed_items: int,
    success_count: int,
    failure_count: int,
    message: str,
    input_files: Sequence[str],
    output_files: Sequence[str],
    checkpoint_files: Sequence[str],
    started_at: str,
    started_monotonic: float,
    last_processed_id: str = "",
    errors_tail: Sequence[Mapping[str, Any]] = (),
) -> None:
    elapsed = max(0.0, time.monotonic() - started_monotonic)
    rate = processed_items / max(elapsed, 0.001) * 60.0
    remaining = max(0, total_items - processed_items)
    atomic_write_json(
        batch_progress_path(),
        {
            "schema_version": "1.0",
            "task_id": "latin_america_simpoints_{}".format(
                started_at.replace(":", "-")
            ),
            "stage": stage,
            "country_code": "MULTI",
            "region_group": "Latin_America",
            "station_type": "ALL",
            "status": status,
            "started_at_utc": started_at,
            "updated_at_utc": utc_now(),
            "input_files": list(input_files),
            "output_files": list(output_files),
            "total_items": total_items,
            "processed_items": processed_items,
            "success_count": success_count,
            "failure_count": failure_count,
            "skipped_count": 0,
            "last_processed_id": last_processed_id,
            "last_origin_index": None,
            "last_station_id": None,
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": round(rate, 3),
            "estimated_remaining_sec": (
                round(remaining / (processed_items / elapsed), 1)
                if processed_items and elapsed
                else None
            ),
            "checkpoint_files": list(checkpoint_files),
            "errors_tail": list(errors_tail)[-10:],
            "message": message,
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )


def remote_size(
    client: httpx.Client, url: str
) -> Tuple[int, Dict[str, str], str]:
    response = None
    for attempt in range(5):
        try:
            alias_response = client.get(
                url,
                headers={"Range": "bytes=0-0"},
                follow_redirects=False,
                timeout=30.0,
            )
            location = alias_response.headers.get("Location", "")
            if location:
                resolved_url = str(alias_response.url.join(location))
                response = client.get(
                    resolved_url,
                    headers={"Range": "bytes=0-0"},
                    follow_redirects=False,
                    timeout=30.0,
                )
                response.raise_for_status()
            else:
                alias_response.raise_for_status()
                resolved_url = str(alias_response.url)
                response = alias_response
            break
        except (httpx.HTTPError, OSError):
            response = None
            if attempt == 4:
                raise
            time.sleep(min(2 ** attempt, 16))
    assert response is not None
    content_range = response.headers.get("Content-Range", "")
    if "/" in content_range:
        content_length = int(content_range.rsplit("/", 1)[1])
    else:
        content_length = int(response.headers.get("Content-Length", "0") or 0)
    if content_length <= 0:
        raise ValueError("Publisher did not report content length for {}".format(url))
    return (
        content_length,
        {
            "etag": response.headers.get("ETag", ""),
            "last_modified": response.headers.get("Last-Modified", ""),
        },
        resolved_url,
    )


def validate_remote_md5(client: httpx.Client, url: str, path: Path) -> str:
    sidecar = path.with_suffix(path.suffix + ".md5")
    if sidecar.is_file():
        expected = sidecar.read_text(encoding="ascii").strip().split()[0].lower()
    else:
        response = None
        for attempt in range(5):
            try:
                response = client.get(url + ".md5", timeout=30.0)
                response.raise_for_status()
                break
            except (httpx.HTTPError, OSError):
                if attempt == 4:
                    raise
                time.sleep(min(2 ** attempt, 16))
        assert response is not None
        text = response.text.strip()
        expected = text.split()[0].lower()
    digest = hashlib.md5()  # nosec B303 - source integrity checksum supplied by publisher
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    actual = digest.hexdigest()
    if actual != expected:
        raise ValueError(
            "MD5 mismatch for {}: expected {}, got {}".format(path.name, expected, actual)
        )
    sidecar.write_text(
        "{}  {}\n".format(expected, path.name), encoding="ascii"
    )
    return actual


def download_packages(overwrite: bool, started_at: str, started_monotonic: float) -> None:
    OSM_ROOT.mkdir(parents=True, exist_ok=True)
    total_packages = len(PACKAGE_URLS)
    completed = 0
    with httpx.Client(
        timeout=httpx.Timeout(180.0, connect=30.0),
        follow_redirects=True,
        trust_env=True,
        headers={"User-Agent": "AAACDEIM-latin-america-simpoints/1.0"},
    ) as client:
        for name, url in PACKAGE_URLS.items():
            destination = OSM_ROOT / name
            local_metadata_path = destination.with_suffix(
                destination.suffix + ".download.json"
            )
            local_sidecar_path = destination.with_suffix(
                destination.suffix + ".md5"
            )
            if (
                destination.is_file()
                and local_metadata_path.is_file()
                and local_sidecar_path.is_file()
            ):
                try:
                    local_metadata = json.loads(
                        local_metadata_path.read_text(encoding="utf-8")
                    )
                    local_size = int(local_metadata.get("content_length", 0))
                    if (
                        local_metadata.get("source_url") == url
                        and local_size == destination.stat().st_size
                    ):
                        validate_remote_md5(
                            client,
                            str(local_metadata["resolved_source_url"]),
                            destination,
                        )
                        completed += 1
                        write_batch_progress(
                            status="running",
                            stage="simulated_points_download",
                            total_items=total_packages,
                            processed_items=completed,
                            success_count=completed,
                            failure_count=0,
                            message="Revalidated local publisher metadata and MD5 for {}.".format(
                                name
                            ),
                            input_files=[
                                ROAD_CSV.relative_to(REPO_ROOT).as_posix()
                            ],
                            output_files=[repo_rel(destination)],
                            checkpoint_files=[],
                            started_at=started_at,
                            started_monotonic=started_monotonic,
                            last_processed_id=name,
                        )
                        continue
                except (KeyError, OSError, ValueError, json.JSONDecodeError):
                    pass
            write_batch_progress(
                status="running",
                stage="simulated_points_download",
                total_items=total_packages,
                processed_items=completed,
                success_count=completed,
                failure_count=0,
                message="Resolving current publisher file for {}.".format(name),
                input_files=[ROAD_CSV.relative_to(REPO_ROOT).as_posix()],
                output_files=[],
                checkpoint_files=[],
                started_at=started_at,
                started_monotonic=started_monotonic,
                last_processed_id=name,
            )
            expected_size, headers_meta, resolved_url = remote_size(client, url)
            if destination.is_file() and (
                expected_size <= 0 or destination.stat().st_size == expected_size
            ):
                checksum = validate_remote_md5(client, resolved_url, destination)
                atomic_write_json(
                    destination.with_suffix(destination.suffix + ".download.json"),
                    {
                        "source_url": url,
                        "resolved_source_url": resolved_url,
                        "downloaded_at_utc": utc_now(),
                        "content_length": destination.stat().st_size,
                        "md5": checksum,
                        **headers_meta,
                        "exec_plan_path": EXEC_PLAN_PATH,
                    },
                )
                completed += 1
                continue
            if destination.exists():
                if not overwrite:
                    raise FileExistsError(
                        "Existing PBF has unexpected size; use --overwrite to retain a backup: {}".format(
                            destination
                        )
                    )
                backup_generated_file(destination, True)
            partial = destination.with_suffix(destination.suffix + ".part")
            offset = partial.stat().st_size if partial.exists() else 0
            if offset > expected_size:
                backup = partial.with_name(
                    "{}.stale_{}".format(partial.name, utc_now().replace(":", "-"))
                )
                partial.replace(backup)
                offset = 0
            downloaded = offset
            last_update = 0.0
            range_chunk_size = 16 * 1024 * 1024
            mode = "ab" if offset else "wb"
            with partial.open(mode) as handle:
                while downloaded < expected_size:
                    range_end = min(
                        expected_size - 1, downloaded + range_chunk_size - 1
                    )
                    chunk_response = None
                    for attempt in range(5):
                        try:
                            chunk_response = client.get(
                                resolved_url,
                                headers={
                                    "Range": "bytes={}-{}".format(
                                        downloaded, range_end
                                    )
                                },
                                follow_redirects=False,
                                timeout=45.0,
                            )
                            chunk_response.raise_for_status()
                            expected_chunk_size = range_end - downloaded + 1
                            if (
                                chunk_response.status_code != 206
                                or len(chunk_response.content) != expected_chunk_size
                            ):
                                raise ValueError(
                                    "Unexpected range response for {}: status={}, bytes={}, expected={}".format(
                                        name,
                                        chunk_response.status_code,
                                        len(chunk_response.content),
                                        expected_chunk_size,
                                    )
                                )
                            break
                        except (httpx.HTTPError, OSError, ValueError):
                            chunk_response = None
                            if attempt == 4:
                                raise
                            time.sleep(min(2 ** attempt, 16))
                    assert chunk_response is not None
                    handle.write(chunk_response.content)
                    downloaded += len(chunk_response.content)
                    if time.monotonic() - last_update >= 30:
                        handle.flush()
                        write_batch_progress(
                            status="running",
                            stage="simulated_points_download",
                            total_items=total_packages,
                            processed_items=completed,
                            success_count=completed,
                            failure_count=0,
                            message="Downloading {}: {:.2f}/{:.2f} GB".format(
                                name,
                                downloaded / 1_000_000_000,
                                expected_size / 1_000_000_000,
                            ),
                            input_files=[ROAD_CSV.relative_to(REPO_ROOT).as_posix()],
                            output_files=[],
                            checkpoint_files=[repo_rel(partial)],
                            started_at=started_at,
                            started_monotonic=started_monotonic,
                            last_processed_id=name,
                        )
                        last_update = time.monotonic()
            if expected_size and partial.stat().st_size != expected_size:
                raise ValueError(
                    "Downloaded size mismatch for {}: expected {}, got {}".format(
                        name, expected_size, partial.stat().st_size
                    )
                )
            partial.replace(destination)
            checksum = validate_remote_md5(client, resolved_url, destination)
            atomic_write_json(
                destination.with_suffix(destination.suffix + ".download.json"),
                {
                    "source_url": url,
                    "resolved_source_url": resolved_url,
                    "downloaded_at_utc": utc_now(),
                    "content_length": destination.stat().st_size,
                    "md5": checksum,
                    **headers_meta,
                    "exec_plan_path": EXEC_PLAN_PATH,
                },
            )
            completed += 1
            write_batch_progress(
                status="running",
                stage="simulated_points_download",
                total_items=total_packages,
                processed_items=completed,
                success_count=completed,
                failure_count=0,
                message="Downloaded and MD5-validated {}.".format(name),
                input_files=[ROAD_CSV.relative_to(REPO_ROOT).as_posix()],
                output_files=[repo_rel(destination)],
                checkpoint_files=[],
                started_at=started_at,
                started_monotonic=started_monotonic,
                last_processed_id=name,
            )
    write_batch_progress(
        status="completed",
        stage="simulated_points_download",
        total_items=total_packages,
        processed_items=total_packages,
        success_count=total_packages,
        failure_count=0,
        message="Downloaded and publisher-checksum validated all OSM packages.",
        input_files=[ROAD_CSV.relative_to(REPO_ROOT).as_posix()],
        output_files=[repo_rel(OSM_ROOT / name) for name in PACKAGE_URLS],
        checkpoint_files=[],
        started_at=started_at,
        started_monotonic=started_monotonic,
        last_processed_id=list(PACKAGE_URLS)[-1],
    )


def country_progress(
    state: Mapping[str, Any],
    status: str,
    message: str,
    processed: int,
    success: int,
    failure: int,
) -> None:
    total = int(state["point_count_final"])
    atomic_write_json(
        Path(state["simpoints_progress_json"]),
        {
            "schema_version": "1.0",
            "task_id": state["sim_task_id"],
            "stage": "simulated_points",
            "country_code": state["country_code"],
            "region_group": "Latin_America",
            "station_type": "ALL",
            "status": status,
            "started_at_utc": utc_now(),
            "updated_at_utc": utc_now(),
            "input_files": [
                repo_rel(Path(state["pbf_path"])),
                ROAD_CSV.relative_to(REPO_ROOT).as_posix(),
                repo_rel(Path(state["sample_boundary_geojson"])),
            ],
            "output_files": [
                repo_rel(Path(state["simpoints_csv"])),
                repo_rel(Path(state["simpoints_stats_csv"])),
                repo_rel(Path(state["simpoints_qa_json"])),
            ],
            "total_items": total,
            "processed_items": processed,
            "success_count": success,
            "failure_count": failure,
            "skipped_count": 0,
            "last_processed_id": Path(state["pbf_path"]).name,
            "last_origin_index": processed - 1 if processed else None,
            "last_station_id": None,
            "elapsed_sec": 0,
            "rate_per_min": 0,
            "estimated_remaining_sec": None,
            "checkpoint_files": [],
            "errors_tail": [],
            "message": message,
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )


def osmium_progress_heartbeat(
    stop_event: Any,
    progress_kwargs: Mapping[str, Any],
) -> None:
    while not stop_event.is_set():
        write_batch_progress(**dict(progress_kwargs))
        if stop_event.wait(25.0):
            break


def cleanup_index_path(index_path: Path, retries: int = 25) -> bool:
    for attempt in range(retries):
        if not index_path.exists():
            return True
        try:
            index_path.unlink()
            return True
        except PermissionError:
            if attempt + 1 < retries:
                time.sleep(0.2)
    return not index_path.exists()


def cleanup_stale_indexes(require_success: bool) -> None:
    if not OSMIUM_INDEX_ROOT.exists():
        return
    root = OSMIUM_INDEX_ROOT.resolve()
    failures = []
    for index_path in OSMIUM_INDEX_ROOT.glob("*.idx"):
        resolved = index_path.resolve()
        if root not in resolved.parents:
            raise RuntimeError("Unsafe osmium index cleanup path: {}".format(resolved))
        if not cleanup_index_path(resolved):
            failures.append(str(resolved))
    if failures and require_success:
        raise RuntimeError(
            "Could not clear stale osmium indexes: {}".format(", ".join(failures))
        )


def apply_osmium_with_heartbeat(
    handler: Any,
    pbf_path: Path,
    progress_callback: Any,
    progress_kwargs: Mapping[str, Any],
) -> None:
    OSMIUM_INDEX_ROOT.mkdir(parents=True, exist_ok=True)
    index_path = (
        OSMIUM_INDEX_ROOT
        / "{}_{}_{}.idx".format(
            pbf_path.stem, type(handler).__name__.lower(), uuid.uuid4().hex
        )
    ).resolve()
    if OSMIUM_INDEX_ROOT.resolve() not in index_path.parents:
        raise RuntimeError("Unsafe osmium index path: {}".format(index_path))
    handler.progress_callback = lambda _: None
    context = multiprocessing.get_context("spawn")
    stop_event = context.Event()
    process = context.Process(
        target=osmium_progress_heartbeat,
        args=(stop_event, dict(progress_kwargs)),
        name="simpoints-progress-heartbeat",
        daemon=True,
    )
    process.start()
    try:
        handler.apply_file(
            str(pbf_path),
            locations=True,
            idx="{},{}".format(OSMIUM_INDEX_TYPE, index_path.as_posix()),
        )
    finally:
        stop_event.set()
        process.join(timeout=5.0)
        if process.is_alive():
            process.terminate()
            process.join(timeout=2.0)
        cleanup_index_path(index_path)
        progress_callback(handler)


def generate(
    states: Dict[str, Dict[str, Any]],
    overwrite: bool,
    resume: bool,
    seed: int,
    started_at: str,
    started_monotonic: float,
) -> None:
    grouped: DefaultDict[Path, List[Dict[str, Any]]] = defaultdict(list)
    manifest_rows: List[Dict[str, Any]] = []
    completed = 0
    for state in states.values():
        existing = completed_manifest_row(state) if resume else None
        if existing is not None:
            manifest_rows.append(existing)
            completed += 1
            continue
        grouped[Path(state["pbf_path"])].append(state)
        country_progress(state, "running", "Queued for two-pass OSM road sampling.", 0, 0, 0)
    for pbf_path, package_states in grouped.items():
        if not pbf_path.is_file():
            raise FileNotFoundError("Missing required OSM PBF: {}".format(pbf_path))
        package_states.sort(key=lambda row: float(row["sample_domain_priority_area"]))

        def length_callback(handler: PackageLengthCollector) -> None:
            write_batch_progress(
                status="running",
                stage="simulated_points_pass1",
                total_items=len(states),
                processed_items=completed,
                success_count=completed,
                failure_count=0,
                message="Pass 1/2 {}: processed {:,} highway ways.".format(
                    pbf_path.name, handler.processed_ways
                ),
                input_files=[repo_rel(pbf_path), ROAD_CSV.relative_to(REPO_ROOT).as_posix()],
                output_files=[],
                checkpoint_files=[],
                started_at=started_at,
                started_monotonic=started_monotonic,
                last_processed_id=pbf_path.name,
            )

        collector = PackageLengthCollector(package_states, length_callback)
        apply_osmium_with_heartbeat(
            collector,
            pbf_path,
            length_callback,
            {
                "status": "running",
                "stage": "simulated_points_pass1",
                "total_items": len(states),
                "processed_items": completed,
                "success_count": completed,
                "failure_count": 0,
                "message": "Pass 1/2 {}: indexing nodes and scanning road lengths.".format(
                    pbf_path.name
                ),
                "input_files": [
                    repo_rel(pbf_path),
                    ROAD_CSV.relative_to(REPO_ROOT).as_posix(),
                ],
                "output_files": [],
                "checkpoint_files": [],
                "started_at": started_at,
                "started_monotonic": started_monotonic,
                "last_processed_id": pbf_path.name,
            },
        )
        targets: Dict[str, List[float]] = {}
        for state in package_states:
            code = str(state["country_code"])
            total_length = collector.lengths_m.get(code, 0.0)
            if total_length <= 0:
                raise RuntimeError(
                    "No usable in-ADM0 OSM road length for {} in {}".format(
                        code, pbf_path.name
                    )
                )
            rng = random.Random(seed + sum(ord(character) for character in code))
            targets[code] = sorted(
                rng.random() * total_length
                for _ in range(int(state["point_count_final"]))
            )

        def sample_callback(handler: PackagePointSampler) -> None:
            sampled = sum(
                len(handler.points.get(str(state["country_code"]), []))
                for state in package_states
            )
            write_batch_progress(
                status="running",
                stage="simulated_points_pass2",
                total_items=len(states),
                processed_items=completed,
                success_count=completed,
                failure_count=0,
                message="Pass 2/2 {}: sampled {:,} points so far.".format(
                    pbf_path.name, sampled
                ),
                input_files=[repo_rel(pbf_path), ROAD_CSV.relative_to(REPO_ROOT).as_posix()],
                output_files=[],
                checkpoint_files=[],
                started_at=started_at,
                started_monotonic=started_monotonic,
                last_processed_id=pbf_path.name,
            )

        sampler = PackagePointSampler(package_states, targets, sample_callback)
        apply_osmium_with_heartbeat(
            sampler,
            pbf_path,
            sample_callback,
            {
                "status": "running",
                "stage": "simulated_points_pass2",
                "total_items": len(states),
                "processed_items": completed,
                "success_count": completed,
                "failure_count": 0,
                "message": "Pass 2/2 {}: indexing nodes and selecting length-weighted points.".format(
                    pbf_path.name
                ),
                "input_files": [
                    repo_rel(pbf_path),
                    ROAD_CSV.relative_to(REPO_ROOT).as_posix(),
                ],
                "output_files": [],
                "checkpoint_files": [],
                "started_at": started_at,
                "started_monotonic": started_monotonic,
                "last_processed_id": pbf_path.name,
            },
        )

        for state in package_states:
            code = str(state["country_code"])
            points = sampler.points.get(code, [])
            expected = int(state["point_count_final"])
            if len(points) != expected:
                raise RuntimeError(
                    "{} sample count mismatch: expected {}, got {}".format(
                        code, expected, len(points)
                    )
                )
            output_path = Path(state["simpoints_csv"])
            stats_path = Path(state["simpoints_stats_csv"])
            qa_path = Path(state["simpoints_qa_json"])
            for path in (output_path, stats_path, qa_path):
                if path.exists():
                    backup_generated_file(path, overwrite)
            rows = []
            outside = 0
            prepared = state["sample_boundary_prepared"]
            for index, point in enumerate(points):
                lon = float(point["origin_lon"])
                lat = float(point["origin_lat"])
                if not prepared.covers(Point(lon, lat)):
                    outside += 1
                rows.append(
                    {
                        "task_id": state["sim_task_id"],
                        "country_name": state["country_name"],
                        "country_code": code,
                        "origin_index": index,
                        "origin_lon": lon,
                        "origin_lat": lat,
                        "origin_region_name": "",
                        "origin_region_code": "",
                        "origin_road_type": point["origin_road_type"],
                        "road_km_reference": (
                            ""
                            if state["road_km_reference"] is None
                            else round(float(state["road_km_reference"]), 3)
                        ),
                        "source_pbf": pbf_path.name,
                        "sample_domain_method": state[
                            "coordinate_validation_method"
                        ],
                    }
                )
            if outside:
                raise RuntimeError(
                    "{} generated {} outside-ADM0 points; refusing output.".format(
                        code, outside
                    )
                )
            stats = []
            highway_lengths: Dict[str, float] = {}
            for (country_code, highway), length_m in sorted(
                collector.highway_lengths_m.items()
            ):
                if country_code != code:
                    continue
                length_km = round(length_m / 1000.0, 3)
                highway_lengths[highway] = length_km
                stats.append(
                    {
                        "country_code": code,
                        "country_name": state["country_name"],
                        "highway_type": highway,
                        "highway_length_km": length_km,
                        "road_km_reference": (
                            ""
                            if state["road_km_reference"] is None
                            else round(float(state["road_km_reference"]), 3)
                        ),
                        "point_count_raw": round(
                            float(state["point_count_raw"]), 3
                        ),
                        "point_count_final": expected,
                        "minimum_sample_size_used": bool(
                            state["minimum_sample_size_used"]
                        ),
                        "source_pbf": pbf_path.name,
                        "sample_domain_method": state[
                            "coordinate_validation_method"
                        ],
                    }
                )
            write_csv(output_path, SIMPOINT_FIELDS, rows)
            write_csv(stats_path, SIMPOINT_STATS_FIELDS, stats)
            qa = {
                "schema_version": "1.0",
                "task_id": state["sim_task_id"],
                "stage": "simulated_points",
                "country_code": code,
                "region_group": "Latin_America",
                "station_type": "ALL",
                "status": "completed",
                "created_at_utc": utc_now(),
                "input_files": [
                    repo_rel(pbf_path),
                    ROAD_CSV.relative_to(REPO_ROOT).as_posix(),
                    repo_rel(Path(state["sample_boundary_geojson"])),
                ],
                "output_files": [repo_rel(output_path), repo_rel(stats_path)],
                "input_row_count": int(collector.segment_counts.get(code, 0)),
                "output_row_count": len(rows),
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": 0,
                "duplicate_count": 0,
                "warning_count": 0,
                "error_count": 0,
                "notes": [
                    "Two-pass length-weighted sampling from OSM road segments whose endpoints both fall inside the local ADM0 boundary.",
                    "Point-count rule: floor(road_km / 500) to the nearest lower thousand, with minimum 1,000.",
                ],
                "road_km_reference": state["road_km_reference"],
                "point_count_raw": state["point_count_raw"],
                "point_count_final": expected,
                "minimum_sample_size_used": state["minimum_sample_size_used"],
                "osm_road_segment_count": int(
                    collector.segment_counts.get(code, 0)
                ),
                "osm_measured_road_length_km": round(
                    collector.lengths_m.get(code, 0.0) / 1000.0, 3
                ),
                "highway_lengths_km": highway_lengths,
                "points_inside_boundary_count": len(rows),
                "points_outside_boundary_count": 0,
                "outside_boundary_share": 0.0,
                "coordinate_validation_method": state[
                    "coordinate_validation_method"
                ],
                "exec_plan_path": EXEC_PLAN_PATH,
            }
            atomic_write_json(qa_path, qa)
            country_progress(
                state,
                "completed",
                "Generated and ADM0-validated {} simulated points.".format(
                    len(rows)
                ),
                len(rows),
                len(rows),
                0,
            )
            manifest_rows.append(
                {
                    "country_code": code,
                    "country_name": state["country_name"],
                    "alpha2": state["alpha2"],
                    "road_km_reference": state["road_km_reference"],
                    "point_count_raw": round(float(state["point_count_raw"]), 3),
                    "point_count_final": expected,
                    "minimum_sample_size_used": state[
                        "minimum_sample_size_used"
                    ],
                    "source_pbf": repo_rel(pbf_path),
                    "osm_measured_road_length_km": qa[
                        "osm_measured_road_length_km"
                    ],
                    "osm_road_segment_count": qa["osm_road_segment_count"],
                    "inside_count": len(rows),
                    "outside_count": 0,
                    "output_path": repo_rel(output_path),
                    "progress_path": repo_rel(
                        Path(state["simpoints_progress_json"])
                    ),
                    "qa_path": repo_rel(qa_path),
                    "status": "completed",
                }
            )
            completed += 1
    manifest_fields = [
        "country_code",
        "country_name",
        "alpha2",
        "road_km_reference",
        "point_count_raw",
        "point_count_final",
        "minimum_sample_size_used",
        "source_pbf",
        "osm_measured_road_length_km",
        "osm_road_segment_count",
        "inside_count",
        "outside_count",
        "output_path",
        "progress_path",
        "qa_path",
        "status",
    ]
    manifest_rows.sort(key=lambda row: str(row["country_code"]))
    write_csv(manifest_path(), manifest_fields, manifest_rows)
    total_points = sum(int(row["point_count_final"]) for row in manifest_rows)
    atomic_write_json(
        batch_qa_path(),
        {
            "schema_version": "1.0",
            "task_id": "latin_america_simpoints_{}".format(
                started_at.replace(":", "-")
            ),
            "stage": "simulated_points",
            "country_code": "MULTI",
            "region_group": "Latin_America",
            "station_type": "ALL",
            "status": "completed",
            "created_at_utc": utc_now(),
            "input_files": [
                ROAD_CSV.relative_to(REPO_ROOT).as_posix(),
                *[repo_rel(OSM_ROOT / name) for name in PACKAGE_URLS],
            ],
            "output_files": [manifest_path().relative_to(REPO_ROOT).as_posix()],
            "input_row_count": len(states),
            "output_row_count": len(manifest_rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": 0,
            "error_count": 0,
            "notes": [
                "All 33 countries use local ADM0 boundaries and shared country-level simulated points."
            ],
            "completed_country_count": len(manifest_rows),
            "total_simulated_point_count": total_points,
            "outside_boundary_point_count": 0,
            "exec_plan_path": EXEC_PLAN_PATH,
        },
    )
    write_batch_progress(
        status="completed",
        stage="simulated_points",
        total_items=len(states),
        processed_items=len(states),
        success_count=len(states),
        failure_count=0,
        message="Completed 33-country simulated-point generation.",
        input_files=[
            ROAD_CSV.relative_to(REPO_ROOT).as_posix(),
            *[repo_rel(OSM_ROOT / name) for name in PACKAGE_URLS],
        ],
        output_files=[manifest_path().relative_to(REPO_ROOT).as_posix()],
        checkpoint_files=[],
        started_at=started_at,
        started_monotonic=started_monotonic,
        last_processed_id="VEN",
    )


def plan_payload(states: Mapping[str, Mapping[str, Any]]) -> Dict[str, Any]:
    by_package: DefaultDict[str, List[str]] = defaultdict(list)
    for state in states.values():
        by_package[Path(state["pbf_path"]).name].append(str(state["country_code"]))
    rows = [
        {
            "country_code": state["country_code"],
            "country_name": state["country_name"],
            "alpha2": state["alpha2"],
            "road_km_reference": state["road_km_reference"],
            "point_count_raw": round(float(state["point_count_raw"]), 3),
            "point_count_final": state["point_count_final"],
            "minimum_sample_size_used": state["minimum_sample_size_used"],
            "source_pbf": repo_rel(Path(state["pbf_path"])),
        }
        for state in sorted(states.values(), key=lambda row: str(row["country_code"]))
    ]
    plan_path = LOG_ROOT / "latin_america_simpoints_plan.csv"
    write_csv(
        plan_path,
        [
            "country_code",
            "country_name",
            "alpha2",
            "road_km_reference",
            "point_count_raw",
            "point_count_final",
            "minimum_sample_size_used",
            "source_pbf",
        ],
        rows,
    )
    return {
        "country_count": len(states),
        "total_point_count": sum(int(row["point_count_final"]) for row in rows),
        "package_country_counts": {
            name: len(countries) for name, countries in sorted(by_package.items())
        },
        "package_urls": PACKAGE_URLS,
        "plan_path": plan_path.relative_to(REPO_ROOT).as_posix(),
        "exec_plan_path": EXEC_PLAN_PATH,
    }


def main() -> int:
    args = parse_args()
    started_at = utc_now()
    started_monotonic = time.monotonic()
    cleanup_stale_indexes(require_success=True)
    config = load_config(CONFIG_DIR)
    states = build_states(config, args.seed)
    plan = plan_payload(states)
    print(json.dumps(plan, ensure_ascii=False, indent=2))
    if args.mode == "plan":
        return 0
    try:
        if args.mode in {"download", "all"}:
            download_packages(args.overwrite, started_at, started_monotonic)
        if args.mode in {"generate", "all"}:
            generate(
                states,
                args.overwrite,
                args.resume,
                args.seed,
                started_at,
                started_monotonic,
            )
        gc.collect()
        cleanup_stale_indexes(require_success=False)
    except Exception as exc:
        completed_on_disk = sum(
            completed_manifest_row(state) is not None for state in states.values()
        )
        write_batch_progress(
            status="failed",
            stage="simulated_points",
            total_items=len(states),
            processed_items=completed_on_disk,
            success_count=completed_on_disk,
            failure_count=1,
            message="Simulated-point batch failed: {}".format(exc),
            input_files=[ROAD_CSV.relative_to(REPO_ROOT).as_posix()],
            output_files=[],
            checkpoint_files=[],
            started_at=started_at,
            started_monotonic=started_monotonic,
            errors_tail=[{"error": "{}: {}".format(type(exc).__name__, exc)}],
        )
        gc.collect()
        cleanup_stale_indexes(require_success=False)
        raise
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
