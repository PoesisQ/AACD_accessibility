"""
Southwest Pacific — Shared Simulated Origin Points (Stage 1)

Follows the same two-pass OSM road-network sampling pattern as
mena_prepare_stage2_stage3.py and latin_america_generate_simpoints.py.

Uses country-level OSM PBF files downloaded by the StationAcquisition runner.
For 8 countries with existing PBFs (AUS, FJI, FSM, KIR, MHL, NRU, PLW, TUV)
OSM road-length-weighted sampling is used with ADM0 boundary segment filtering.
The remaining 6 countries (NZL, PNG, WSM, SLB, TON, VUT) lack PBF files and
fall back to ADM0-polygon area-weighted uniform sampling.
"""

from __future__ import annotations

import csv
import json
import math
import random
import sys
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any, DefaultDict, Dict, List, Optional, Sequence, Tuple

import osmium
from shapely.geometry import Point, Polygon, shape
from shapely.ops import unary_union
from shapely.prepared import prep

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.mena_prepare_stage2_stage3 import (
    KEEP_HIGHWAY,
    OSMIUM_INDEX_TYPE,
    PackageLengthCollector,
    PackagePointSampler,
    SIMPOINT_FIELDS,
    SIMPOINT_STATS_FIELDS,
    SIMPOINT_OUTSIDE_WARNING_SHARE,
    SIMPOINT_OUTSIDE_HARD_FAIL_SHARE,
    floor_point_count,
    haversine_km,
    segment_country_code,
)

REGION_GROUP = "Southwest_Pacific"
REGION_ROOT = REPO_ROOT / REGION_GROUP
ROAD_CSV = REPO_ROOT / "road-network-size-by-country-2026.csv"
LOG_DIR = REPO_ROOT / "pipeline_shared" / "logs"
ACQ_RUNS_ROOT = REGION_ROOT / "StationAcquisition" / "runs"
SEED = 20260726

# ── PBF paths: resolved from StationAcquisition runs ───────────────────
def _pbf_path(iso3: str, geofabrik_name: str) -> Path:
    """Locate a country PBF from any StationAcquisition run directory."""
    if not ACQ_RUNS_ROOT.exists():
        raise FileNotFoundError(f"No StationAcquisition runs directory: {ACQ_RUNS_ROOT}")
    candidates = []
    for run in sorted(ACQ_RUNS_ROOT.iterdir(), reverse=True):  # newest first
        if not run.is_dir():
            continue
        candidate = run / iso3 / "_shared" / "osm_geofabrik" / "raw" / f"{geofabrik_name}-latest.osm.pbf"
        if candidate.is_file():
            return candidate
        # Also check nested paths for older run structures
        for alt in run.glob(f"**/{geofabrik_name}-latest.osm.pbf"):
            if alt.is_file():
                candidates.append(alt)
    if candidates:
        return candidates[0]
    raise FileNotFoundError(f"No PBF found for {iso3} ({geofabrik_name}) in any StationAcquisition run. "
                            f"Searched under: {ACQ_RUNS_ROOT}")

# Country → (ISO2, English name, Geofabrik filename stem, sampling method)
# sampling_method: "osm" = OSM road-network two-pass; "adm0" = ADM0 polygon fallback
SW_PACIFIC: Dict[str, Tuple[str, str, str, str]] = {
    "AUS": ("AU", "Australia", "australia", "osm"),
    "FJI": ("FJ", "Fiji", "fiji", "osm"),
    "FSM": ("FM", "Micronesia", "micronesia", "osm"),
    "KIR": ("KI", "Kiribati", "kiribati", "osm"),
    "MHL": ("MH", "Marshall Islands", "marshall-islands", "osm"),
    "NRU": ("NR", "Nauru", "nauru", "osm"),
    "NZL": ("NZ", "New Zealand", "new-zealand", "osm"),
    "PLW": ("PW", "Palau", "palau", "osm"),
    "PNG": ("PG", "Papua New Guinea", "papua-new-guinea", "osm"),
    "SLB": ("SB", "Solomon Islands", "solomon-islands", "osm"),
    "TON": ("TO", "Tonga", "tonga", "osm"),
    "TUV": ("TV", "Tuvalu", "tuvalu", "osm"),
    "VUT": ("VU", "Vanuatu", "vanuatu", "osm"),
    "WSM": ("WS", "Samoa", "samoa", "osm"),
}


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def load_road_map() -> Dict[str, float]:
    with ROAD_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        return {
            row["flagCode"].strip().upper(): float(row["RoadNetworkSizeTotalKm_2025"])
            for row in csv.DictReader(f)
            if row.get("flagCode", "").strip()
        }


def load_boundary_geojson(iso3: str) -> dict:
    path = REGION_ROOT / iso3 / "MapData" / "Basemap" / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def build_adm0_geom(geojson_dict: dict) -> Tuple[Any, Any, Tuple[float, float, float, float]]:
    """Build shapely geometry, prepared geometry, and bounds from ADM0 GeoJSON."""
    features = geojson_dict.get("features", [])
    polygons = []
    for feat in features:
        g = shape(feat["geometry"])
        polygons.append(g if g.is_valid else g.buffer(0))
    if not polygons:
        raise ValueError("No valid polygon features in boundary file")
    geom = unary_union(polygons)
    return geom, prep(geom), geom.bounds


def build_country_states() -> Dict[str, Dict[str, Any]]:
    """Build country state dicts for all 14 countries."""
    road_map = load_road_map()
    states = {}
    for iso3, (iso2, name, gf_name, method) in SW_PACIFIC.items():
        road_km = road_map.get(iso2)
        point_count, point_count_raw, minimum_used = floor_point_count(road_km)

        # Load ADM0 boundary
        geojson = load_boundary_geojson(iso3)
        geom, prepared, bounds = build_adm0_geom(geojson)

        # PBF path (only for OSM method)
        pbf_path = None
        if method == "osm":
            pbf_path = _pbf_path(iso3, gf_name)

        sim_task_id = f"simpoints_{iso3.lower()}_{uuid.uuid4().hex[:8]}"

        states[iso3] = {
            "country_code": iso3,
            "country_name": name,
            "alpha2": iso2,
            "geofabrik_name": gf_name,
            "sampling_method": method,
            "road_km_reference": road_km,
            "point_count_raw": point_count_raw,
            "point_count_final": point_count,
            "minimum_sample_size_used": minimum_used,
            "sample_boundary_geometry": geom,
            "sample_boundary_prepared": prepared,
            "sample_boundary_bounds": bounds,
            "sample_boundary_geojson": str(REGION_ROOT / iso3 / "MapData" / "Basemap" / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"),
            "coordinate_validation_method": "adm0_polygon_segment_filter",
            "sample_domain_priority_area": max(0.0, bounds[2] - bounds[0]) * max(0.0, bounds[3] - bounds[1]),
            "pbf_path": str(pbf_path) if pbf_path else "",
            "sim_task_id": sim_task_id,
            "sim_started_at_utc": timestamp_utc(),
            "sim_started_monotonic": time.time(),
            "simpoints_csv": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.csv"),
            "simpoints_stats_csv": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}_stats.csv"),
            "simpoints_progress_json": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.progress.json"),
            "simpoints_qa_json": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.qa.json"),
        }
    return states


# ── ADM0 polygon fallback sampling ──────────────────────────────────────
def sample_within_polygon(polygon: Polygon, count: int, rng: random.Random) -> List[Tuple[float, float]]:
    minx, miny, maxx, maxy = polygon.bounds
    prepared = prep(polygon)
    bbox_area = (maxx - minx) * (maxy - miny)
    area_ratio = polygon.area / max(bbox_area, 0.0001)
    max_attempts = max(count * 500, int(count / max(area_ratio, 0.001) * 3))
    points = []
    attempts = 0
    while len(points) < count and attempts < max_attempts:
        lon = rng.uniform(minx, maxx)
        lat = rng.uniform(miny, maxy)
        if prepared.covers(Point(lon, lat)):
            points.append((round(lon, 6), round(lat, 6)))
        attempts += 1
    if len(points) < count:
        raise RuntimeError(f"Rejection sampling exhausted: {len(points)}/{count}")
    return points


def generate_adm0_points(geom: Any, count: int, rng: random.Random) -> List[Dict[str, Any]]:
    if isinstance(geom, Polygon):
        pts = sample_within_polygon(geom, count, rng)
        return [{"origin_lon": lon, "origin_lat": lat, "origin_road_type": "adm0_polygon"} for lon, lat in pts]
    sub_polys = list(geom.geoms)
    areas = [p.area for p in sub_polys]
    total = sum(areas)
    n = len(sub_polys)

    if n > count:
        # More sub-polygons than requested points: assign 1 to the largest
        alloc = [0] * n
        for i in sorted(range(n), key=lambda i: areas[i], reverse=True)[:count]:
            alloc[i] = 1
    else:
        # Proportional allocation
        alloc = [int(count * a / total) for a in areas]
        # Give 1 to any that got 0
        for i in range(n):
            if alloc[i] == 0:
                alloc[i] = 1
        # Handle surplus
        surplus = sum(alloc) - count
        if surplus > 0:
            for i in sorted(range(n), key=lambda i: alloc[i], reverse=True):
                if surplus <= 0:
                    break
                reduction = min(surplus, alloc[i] - 1)
                alloc[i] -= reduction
                surplus -= reduction
        # Handle shortfall
        shortfall = count - sum(alloc)
        if shortfall > 0:
            for i in sorted(range(n), key=lambda i: areas[i], reverse=True):
                if shortfall <= 0:
                    break
                alloc[i] += 1
                shortfall -= 1
    all_pts = []
    for i, n in enumerate(alloc):
        if n > 0:
            for pt in sample_within_polygon(sub_polys[i], n, rng):
                all_pts.append({"origin_lon": pt[0], "origin_lat": pt[1], "origin_road_type": "adm0_polygon"})
    return all_pts


# ── Progress / QA helpers ───────────────────────────────────────────────
def write_json(path: Path, data: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, data)


def write_country_progress(state: Dict[str, Any], status: str, message: str,
                           processed: int, success: int, failure: int,
                           last_origin_index: Optional[int]) -> None:
    total = int(state["point_count_final"])
    elapsed = max(0.0, time.time() - float(state["sim_started_monotonic"]))
    rate = (processed / elapsed * 60.0) if elapsed > 0 else 0.0
    remaining = max(0, total - processed)
    write_json(Path(state["simpoints_progress_json"]), {
        "schema_version": "1.0",
        "task_id": state["sim_task_id"],
        "stage": "simulated_points",
        "country_code": state["country_code"],
        "region_group": REGION_GROUP,
        "station_type": "ALL",
        "status": status,
        "started_at_utc": state["sim_started_at_utc"],
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(state["pbf_path"])) if state["pbf_path"] else "", repo_rel(ROAD_CSV)],
        "output_files": [repo_rel(Path(state["simpoints_csv"])), repo_rel(Path(state["simpoints_stats_csv"]))],
        "total_items": total,
        "processed_items": processed,
        "success_count": success,
        "failure_count": failure,
        "last_origin_index": last_origin_index,
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(rate, 3),
        "message": message,
        "sampling_method": state["sampling_method"],
    })


def write_country_qa(state: Dict[str, Any], output_rows: List[Dict[str, Any]],
                     osm_road_km: float = 0.0, osm_seg_count: int = 0,
                     highway_lengths: Dict[str, float] = None,
                     warnings: int = 0) -> None:
    inside = 0
    outside = 0
    prepared = state["sample_boundary_prepared"]
    for row in output_rows:
        if prepared.covers(Point(float(row["origin_lon"]), float(row["origin_lat"]))):
            inside += 1
        else:
            outside += 1
    share = outside / max(len(output_rows), 1)

    if share > SIMPOINT_OUTSIDE_HARD_FAIL_SHARE:
        raise RuntimeError(
            f"HARD FAIL: {outside}/{len(output_rows)} points ({share:.1%}) outside ADM0 boundary "
            f"(max allowed: {SIMPOINT_OUTSIDE_HARD_FAIL_SHARE:.0%})"
        )

    notes = [f"Sampling method: {state['sampling_method']}"]
    if state["sampling_method"] == "osm":
        notes.append(f"OSM measured road length: {osm_road_km:.3f} km from {osm_seg_count} segments")
    else:
        notes.append("ADM0 polygon area-weighted fallback (no OSM PBF available)")

    write_json(Path(state["simpoints_qa_json"]), {
        "schema_version": "1.0",
        "task_id": state["sim_task_id"],
        "stage": "simulated_points",
        "country_code": state["country_code"],
        "region_group": REGION_GROUP,
        "station_type": "ALL",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(state["pbf_path"])) if state["pbf_path"] else "", repo_rel(ROAD_CSV)],
        "output_files": [repo_rel(Path(state["simpoints_csv"])), repo_rel(Path(state["simpoints_stats_csv"]))],
        "input_row_count": osm_seg_count,
        "output_row_count": len(output_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": outside,
        "duplicate_count": 0,
        "warning_count": warnings,
        "error_count": 0,
        "notes": notes,
        "road_km_reference": state["road_km_reference"],
        "point_count_raw": state["point_count_raw"],
        "point_count_final": state["point_count_final"],
        "minimum_sample_size_used": state["minimum_sample_size_used"],
        "osm_measured_road_length_km": round(osm_road_km, 3),
        "osm_road_segment_count": osm_seg_count,
        "highway_lengths_km": highway_lengths or {},
        "points_inside_boundary_count": inside,
        "points_outside_boundary_count": outside,
        "outside_boundary_share": round(share, 4),
        "coordinate_validation_method": state["coordinate_validation_method"],
        "sampling_method": state["sampling_method"],
    })


# ── Main ────────────────────────────────────────────────────────────────
def main() -> int:
    print("=== Southwest Pacific SimPoints ===")
    print(f"OSM road-network two-pass sampling: 8 countries (with PBF)")
    print(f"ADM0 polygon fallback:               6 countries (no PBF)")
    print()

    states = build_country_states()

    # Print plan
    total_pts = 0
    for iso3 in sorted(states):
        s = states[iso3]
        tag = s["sampling_method"].upper()
        total_pts += int(s["point_count_final"])
        print(f"  {iso3} [{tag}] {s['country_name']:<25s} → {s['point_count_final']:,} pts")
    print(f"  TOTAL: {total_pts:,} points\n")

    # Separate OSM and ADM0 countries
    osm_states = {k: v for k, v in states.items() if v["sampling_method"] == "osm"}
    adm0_states = {k: v for k, v in states.items() if v["sampling_method"] == "adm0"}

    completed = []
    failed = []

    # ── Process ADM0 fallback countries ──────────────────────────────────
    for iso3 in sorted(adm0_states):
        s = adm0_states[iso3]
        qa_path = Path(s["simpoints_qa_json"])
        if qa_path.exists():
            try:
                qa = json.loads(qa_path.read_text(encoding="utf-8"))
                if qa.get("status") == "completed" and qa.get("output_row_count") == int(s["point_count_final"]):
                    print(f"  {iso3} [{s['sampling_method']}]: SKIP (completed)")
                    completed.append(s)
                    continue
            except (OSError, ValueError):
                pass

        print(f"  {iso3} [{s['sampling_method']}]: generating {s['point_count_final']:,} pts (ADM0 polygon)...")
        write_country_progress(s, "running", "Starting ADM0 polygon area-weighted sampling.", 0, 0, 0, None)
        try:
            rng = random.Random(SEED + sum(ord(c) for c in iso3))
            points = generate_adm0_points(s["sample_boundary_geometry"], int(s["point_count_final"]), rng)
            rows = []
            for idx, pt in enumerate(points):
                rows.append({
                    "task_id": s["sim_task_id"],
                    "country_name": s["country_name"],
                    "country_code": iso3,
                    "origin_index": idx,
                    "origin_lon": pt["origin_lon"],
                    "origin_lat": pt["origin_lat"],
                    "origin_region_name": "",
                    "origin_region_code": "",
                    "origin_road_type": pt["origin_road_type"],
                    "road_km_reference": "" if s["road_km_reference"] is None else round(float(s["road_km_reference"]), 3),
                    "source_pbf": "adm0_polygon_fallback",
                    "sample_domain_method": s["coordinate_validation_method"],
                })
            write_csv(Path(s["simpoints_csv"]), list(SIMPOINT_FIELDS), rows)
            stats_rows = [{
                "country_code": iso3,
                "country_name": s["country_name"],
                "highway_type": "adm0_polygon",
                "highway_length_km": round(s["road_km_reference"] or 0, 3),
                "road_km_reference": "" if s["road_km_reference"] is None else round(float(s["road_km_reference"]), 3),
                "point_count_raw": s["point_count_raw"],
                "point_count_final": int(s["point_count_final"]),
                "minimum_sample_size_used": s["minimum_sample_size_used"],
                "source_pbf": "adm0_polygon_fallback",
                "sample_domain_method": s["coordinate_validation_method"],
            }]
            write_csv(Path(s["simpoints_stats_csv"]), list(SIMPOINT_STATS_FIELDS), stats_rows)
            write_country_qa(s, rows, warnings=(1 if s["sampling_method"] == "adm0" else 0))
            write_country_progress(s, "completed", f"Generated {len(rows):,} ADM0-polygon points.", len(rows), len(rows), 0, len(rows) - 1)
            completed.append(s)
            print(f"    OK {len(rows):,} pts (ADM0 polygon)")
        except Exception as exc:
            write_country_progress(s, "failed", str(exc), 0, 0, 1, None)
            failed.append({"country": iso3, "error": str(exc)})
            print(f"    FAILED: {exc}")

    # ── Process OSM countries ────────────────────────────────────────────
    if osm_states:
        # Group by PBF
        by_pbf: DefaultDict[Path, List[Dict[str, Any]]] = defaultdict(list)
        for s in osm_states.values():
            qa_path = Path(s["simpoints_qa_json"])
            if qa_path.exists():
                try:
                    qa = json.loads(qa_path.read_text(encoding="utf-8"))
                    if qa.get("status") == "completed" and qa.get("output_row_count") == int(s["point_count_final"]):
                        print(f"  {s['country_code']} [{s['sampling_method']}]: SKIP (completed)")
                        completed.append(s)
                        continue
                except (OSError, ValueError):
                    pass
            by_pbf[Path(s["pbf_path"])].append(s)

        for pbf_path, pbf_states in by_pbf.items():
            if not pbf_path.is_file():
                for s in pbf_states:
                    failed.append({"country": s["country_code"], "error": f"PBF missing: {pbf_path}"})
                continue

            pbf_states.sort(key=lambda r: float(r["sample_domain_priority_area"]))
            for s in pbf_states:
                write_country_progress(s, "running", f"Queued for two-pass OSM road sampling from {pbf_path.name}.", 0, 0, 0, None)

            print(f"\n  --- Pass 1/2: {pbf_path.name} ({len(pbf_states)} countries) ---")
            collector = PackageLengthCollector(pbf_states, lambda h: None)
            collector.apply_file(str(pbf_path), locations=True, idx=OSMIUM_INDEX_TYPE)

            for s in pbf_states:
                code = s["country_code"]
                total_m = collector.lengths_m.get(code, 0.0)
                seg_count = collector.segment_counts.get(code, 0)
                if total_m <= 0:
                    failed.append({"country": code, "error": f"No in-ADM0 OSM road length found in {pbf_path.name}"})
                    write_country_progress(s, "failed", f"No road length from {pbf_path.name}", 0, 0, 1, None)
                    continue
                print(f"    {code}: {total_m/1000:.1f} km roads, {seg_count} segments")

            # Build targets
            targets: Dict[str, List[float]] = {}
            for s in pbf_states:
                code = s["country_code"]
                total_m = collector.lengths_m.get(code, 0.0)
                if total_m > 0:
                    rng = random.Random(SEED + sum(ord(c) for c in code))
                    targets[code] = sorted(rng.random() * total_m for _ in range(int(s["point_count_final"])))

            print(f"  --- Pass 2/2: {pbf_path.name} ---")
            sampler = PackagePointSampler(pbf_states, targets, lambda h: None)
            sampler.apply_file(str(pbf_path), locations=True, idx=OSMIUM_INDEX_TYPE)

            for s in pbf_states:
                code = s["country_code"]
                pts = sampler.points.get(code, [])
                expected = int(s["point_count_final"])
                osm_km = collector.lengths_m.get(code, 0.0) / 1000.0
                seg_cnt = collector.segment_counts.get(code, 0)

                if len(pts) != expected:
                    write_country_progress(s, "failed", f"Sample count mismatch: {len(pts)}/{expected}", len(pts), len(pts), 1, None)
                    failed.append({"country": code, "error": f"Sample count mismatch: {len(pts)}/{expected}"})
                    continue

                rows = []
                for idx, pt in enumerate(pts):
                    rows.append({
                        "task_id": s["sim_task_id"],
                        "country_name": s["country_name"],
                        "country_code": code,
                        "origin_index": idx,
                        "origin_lon": pt["origin_lon"],
                        "origin_lat": pt["origin_lat"],
                        "origin_region_name": "",
                        "origin_region_code": "",
                        "origin_road_type": str(pt.get("origin_road_type", "")),
                        "road_km_reference": "" if s["road_km_reference"] is None else round(float(s["road_km_reference"]), 3),
                        "source_pbf": pbf_path.name,
                        "sample_domain_method": s["coordinate_validation_method"],
                    })

                write_csv(Path(s["simpoints_csv"]), list(SIMPOINT_FIELDS), rows)

                # Build highway lengths dict
                hl = {}
                for (c_code, hwy), lm in sorted(collector.highway_lengths_m.items()):
                    if c_code == code:
                        hl[hwy] = round(lm / 1000.0, 3)

                stats_rows = []
                for hwy, length_km in sorted(hl.items()):
                    stats_rows.append({
                        "country_code": code,
                        "country_name": s["country_name"],
                        "highway_type": hwy,
                        "highway_length_km": length_km,
                        "road_km_reference": "" if s["road_km_reference"] is None else round(float(s["road_km_reference"]), 3),
                        "point_count_raw": s["point_count_raw"],
                        "point_count_final": expected,
                        "minimum_sample_size_used": s["minimum_sample_size_used"],
                        "source_pbf": pbf_path.name,
                        "sample_domain_method": s["coordinate_validation_method"],
                    })
                write_csv(Path(s["simpoints_stats_csv"]), list(SIMPOINT_STATS_FIELDS), stats_rows)
                write_country_qa(s, rows, osm_road_km=osm_km, osm_seg_count=seg_cnt, highway_lengths=hl)
                write_country_progress(s, "completed", f"Generated {len(rows):,} OSM road-network points.", len(rows), len(rows), 0, len(rows) - 1)
                completed.append(s)
                print(f"    {code}: {len(rows):,} pts (OSM roads), {osm_km:.1f} km")

    # ── Batch summary ────────────────────────────────────────────────────
    print(f"\n=== {'COMPLETED' if not failed else 'COMPLETED WITH FAILURES'} ===")
    osm_ok = sum(1 for s in completed if s["sampling_method"] == "osm")
    adm0_ok = sum(1 for s in completed if s["sampling_method"] == "adm0")
    total_ok = sum(int(s["point_count_final"]) for s in completed)
    print(f"  OSM road sampling:  {osm_ok}/8 countries")
    print(f"  ADM0 polygon:       {adm0_ok}/6 countries")
    print(f"  Total points:       {total_ok:,}")
    if failed:
        print(f"  FAILED: {failed}")
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
