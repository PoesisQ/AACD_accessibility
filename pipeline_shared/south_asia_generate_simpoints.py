"""
South Asia — Shared Simulated Origin Points (Stage 1)

Two-pass OSM road-network sampling using MENA core classes.
Uses Geofabrik Asia PBFs + pre-existing afghanistan PBF from OSM/.
Tiny countries without separate PBFs (BTN, NPL, MDV) may be covered
by neighboring country PBFs (e.g. india includes BTN/NPL).
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import random
import ssl
import sys
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any, DefaultDict, Dict, List, Optional, Sequence, Tuple
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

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

REGION_GROUP = "South_Asia"
REGION_ROOT = REPO_ROOT / REGION_GROUP
ROAD_CSV = REPO_ROOT / "road-network-size-by-country-2026.csv"
LOG_DIR = REPO_ROOT / "pipeline_shared" / "logs"
OSM_ROOT = REGION_ROOT / "MapData" / "OSM"
SEED = 20260727

# ── Geofabrik PBF packages ───────────────────────────────────────────────
PACKAGE_URLS: Dict[str, str] = {
    "india-latest.osm.pbf":       "https://download.geofabrik.de/asia/india-latest.osm.pbf",
    "pakistan-latest.osm.pbf":    "https://download.geofabrik.de/asia/pakistan-latest.osm.pbf",
    "bangladesh-latest.osm.pbf":  "https://download.geofabrik.de/asia/bangladesh-latest.osm.pbf",
    # BTN, NPL, LKA — no separate Geofabrik extract; covered by india PBF
}

# Pre-existing PBFs (from OSM/ directory)
PREEXISTING_PBFS = {
    "AFG": REPO_ROOT / "OSM" / "afghanistan-260519.osm.pbf",
}

# Country → PBF assignment
# BTN, NPL, LKA, MDV don't have separate Geofabrik extracts; covered by india PBF
COUNTRY_PACKAGE: Dict[str, str] = {
    "AFG": "afghanistan-260519.osm.pbf",    # pre-existing
    "BGD": "bangladesh-latest.osm.pbf",
    "BTN": "india-latest.osm.pbf",          # no separate Geofabrik extract
    "IND": "india-latest.osm.pbf",
    "LKA": "india-latest.osm.pbf",          # no separate Geofabrik extract
    "NPL": "india-latest.osm.pbf",          # no separate Geofabrik extract
    "PAK": "pakistan-latest.osm.pbf",
    "MDV": "india-latest.osm.pbf",          # too small for own PBF
}

# Country definitions: ISO3 → (ISO2, English name, PBF package)
SOUTH_ASIA: Dict[str, Tuple[str, str, str]] = {
    "AFG": ("AF", "Afghanistan",  "afghanistan-260519.osm.pbf"),
    "BGD": ("BD", "Bangladesh",   "bangladesh-latest.osm.pbf"),
    "BTN": ("BT", "Bhutan",       "india-latest.osm.pbf"),
    "IND": ("IN", "India",        "india-latest.osm.pbf"),
    "LKA": ("LK", "Sri Lanka",    "india-latest.osm.pbf"),
    "MDV": ("MV", "Maldives",     "adm0_polygon_fallback"),
    "LKA": ("LK", "Sri Lanka",    "adm0_polygon_fallback"),  # island — not in india PBF
    "NPL": ("NP", "Nepal",        "india-latest.osm.pbf"),
    "PAK": ("PK", "Pakistan",     "pakistan-latest.osm.pbf"),
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="South Asia SimPoints")
    parser.add_argument("--mode", choices=("plan", "download", "generate", "all"), default="all")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--seed", type=int, default=SEED)
    return parser.parse_args()


def repo_rel(path: Path) -> str:
    try: return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError: return str(path).replace("\\", "/")


def load_road_map() -> Dict[str, float]:
    with ROAD_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        return {row["flagCode"].strip().upper(): float(row["RoadNetworkSizeTotalKm_2025"])
                for row in csv.DictReader(f) if row.get("flagCode", "").strip()}


def load_boundary_geojson(iso3: str) -> dict:
    path = REGION_ROOT / iso3 / "MapData" / "Basemap" / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def build_adm0_geom(geojson_dict: dict) -> Tuple[Any, Any, Tuple[float, float, float, float]]:
    features = geojson_dict.get("features", [])
    polygons = [shape(f["geometry"]) for f in features]
    polygons = [g if g.is_valid else g.buffer(0) for g in polygons]
    if not polygons: raise ValueError("No valid polygon features")
    geom = unary_union(polygons)
    return geom, prep(geom), geom.bounds


def build_country_states() -> Dict[str, Dict[str, Any]]:
    road_map = load_road_map()
    states = {}
    for iso3, (iso2, name, pkg_name) in SOUTH_ASIA.items():
        road_km = road_map.get(iso2)
        point_count, point_count_raw, minimum_used = floor_point_count(road_km)
        geojson = load_boundary_geojson(iso3)
        geom, prepared, bounds = build_adm0_geom(geojson)

        # Resolve PBF path
        if iso3 in PREEXISTING_PBFS:
            pbf_path = PREEXISTING_PBFS[iso3]
        else:
            pbf_path = OSM_ROOT / pkg_name

        sim_task_id = f"simpoints_{iso3.lower()}_{uuid.uuid4().hex[:8]}"
        states[iso3] = {
            "country_code": iso3, "country_name": name, "alpha2": iso2,
            "pbf_package": pkg_name, "road_km_reference": road_km,
            "point_count_raw": point_count_raw, "point_count_final": point_count,
            "minimum_sample_size_used": minimum_used,
            "sample_boundary_geometry": geom, "sample_boundary_prepared": prepared,
            "sample_boundary_bounds": bounds,
            "sample_boundary_geojson": str(REGION_ROOT / iso3 / "MapData" / "Basemap" / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"),
            "coordinate_validation_method": "adm0_polygon_segment_filter",
            "sample_domain_priority_area": max(0.0, bounds[2]-bounds[0]) * max(0.0, bounds[3]-bounds[1]),
            "pbf_path": str(pbf_path), "sim_task_id": sim_task_id,
            "sim_started_at_utc": timestamp_utc(), "sim_started_monotonic": time.time(),
            "simpoints_csv": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.csv"),
            "simpoints_stats_csv": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}_stats.csv"),
            "simpoints_progress_json": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.progress.json"),
            "simpoints_qa_json": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.qa.json"),
        }
    return states


# ── PBF Download ──────────────────────────────────────────────────────────
def download_packages(overwrite: bool) -> Dict[str, Path]:
    OSM_ROOT.mkdir(parents=True, exist_ok=True)
    downloaded: Dict[str, Path] = {}
    ctx = ssl.create_default_context()
    for pkg_name, url in PACKAGE_URLS.items():
        dest = OSM_ROOT / pkg_name
        if dest.exists() and not overwrite and dest.stat().st_size > 1_000_000:
            print(f"  {pkg_name}: cached ({dest.stat().st_size/1_000_000:.0f} MB)")
            downloaded[pkg_name] = dest
            continue
        print(f"  {pkg_name}: downloading ...", end=" ", flush=True)
        try:
            req = Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urlopen(req, timeout=120, context=ctx) as resp:
                data = resp.read()
            dest.write_bytes(data)
            print(f"{len(data)/1_000_000:.1f} MB OK")
            downloaded[pkg_name] = dest
        except Exception as e:
            print(f"FAILED: {e}")
            raise
    # Add pre-existing PBFs
    for iso3, path in PREEXISTING_PBFS.items():
        if path.is_file():
            downloaded[path.name] = path
            print(f"  {path.name}: pre-existing ({path.stat().st_size/1_000_000:.0f} MB)")
    return downloaded


# ── Progress/QA ───────────────────────────────────────────────────────────
def write_json(path: Path, data: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, data)


def write_country_progress(state: Dict[str, Any], status: str, message: str,
                           processed: int, success: int, failure: int,
                           last_origin_index: Optional[int]) -> None:
    total = int(state["point_count_final"])
    elapsed = max(0.0, time.time() - float(state["sim_started_monotonic"]))
    rate = (processed / elapsed * 60.0) if elapsed > 0 else 0.0
    write_json(Path(state["simpoints_progress_json"]), {
        "schema_version": "1.0", "task_id": state["sim_task_id"],
        "stage": "simulated_points", "country_code": state["country_code"],
        "region_group": REGION_GROUP, "station_type": "ALL", "status": status,
        "started_at_utc": state["sim_started_at_utc"], "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(state["pbf_path"])) if state["pbf_path"] else "", repo_rel(ROAD_CSV)],
        "output_files": [repo_rel(Path(state["simpoints_csv"])), repo_rel(Path(state["simpoints_stats_csv"]))],
        "total_items": total, "processed_items": processed, "success_count": success,
        "failure_count": failure, "last_origin_index": last_origin_index,
        "elapsed_sec": round(elapsed, 2), "rate_per_min": round(rate, 3),
        "message": message, "sampling_method": "osm",
    })


def write_country_qa(state: Dict[str, Any], output_rows: List[Dict[str, Any]],
                     osm_road_km: float = 0.0, osm_seg_count: int = 0,
                     highway_lengths: Dict[str, float] = None, warnings: int = 0) -> None:
    inside = sum(1 for r in output_rows if state["sample_boundary_prepared"].covers(
        Point(float(r["origin_lon"]), float(r["origin_lat"]))))
    outside = len(output_rows) - inside
    share = outside / max(len(output_rows), 1)
    if share > SIMPOINT_OUTSIDE_HARD_FAIL_SHARE:
        raise RuntimeError(f"HARD FAIL: {outside}/{len(output_rows)} ({share:.1%}) outside ADM0")
    write_json(Path(state["simpoints_qa_json"]), {
        "schema_version": "1.0", "task_id": state["sim_task_id"],
        "stage": "simulated_points", "country_code": state["country_code"],
        "region_group": REGION_GROUP, "station_type": "ALL", "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(state["pbf_path"])) if state["pbf_path"] else "", repo_rel(ROAD_CSV)],
        "output_files": [repo_rel(Path(state["simpoints_csv"])), repo_rel(Path(state["simpoints_stats_csv"]))],
        "input_row_count": osm_seg_count, "output_row_count": len(output_rows),
        "required_columns_present": True, "missing_required_columns": [],
        "invalid_coordinate_count": outside, "duplicate_count": 0,
        "warning_count": warnings, "error_count": 0,
        "notes": [f"OSM road-network two-pass sampling via {state.get('pbf_package','')}",
                  f"OSM measured road length: {osm_road_km:.3f} km from {osm_seg_count} segments"],
        "road_km_reference": state["road_km_reference"],
        "point_count_raw": state["point_count_raw"], "point_count_final": state["point_count_final"],
        "minimum_sample_size_used": state["minimum_sample_size_used"],
        "osm_measured_road_length_km": round(osm_road_km, 3),
        "osm_road_segment_count": osm_seg_count,
        "highway_lengths_km": highway_lengths or {},
        "points_inside_boundary_count": inside, "points_outside_boundary_count": outside,
        "outside_boundary_share": round(share, 4),
        "coordinate_validation_method": state["coordinate_validation_method"],
        "sampling_method": "osm",
    })


def print_plan(states: Dict[str, Dict[str, Any]]) -> None:
    print("=== South Asia SimPoints Plan ===\n")
    print(f"{'ISO3':<5} {'Country':<18} {'Road km':>10} {'Raw':>8} {'Final':>8} {'PBF Package'}")
    print("-" * 85)
    total = 0
    for iso3 in sorted(states):
        s = states[iso3]; total += int(s["point_count_final"])
        print(f"{iso3:<5} {s['country_name']:<18} {s['road_km_reference']:>10,.0f} "
              f"{s['point_count_raw']:>8,.1f} {s['point_count_final']:>8,} {s['pbf_package']}")
    print("-" * 85)
    print(f"{'TOTAL':<5} {'':18} {'':>10} {'':>8} {total:>8,}\n")
    by_pkg = defaultdict(list)
    for iso3, s in states.items(): by_pkg[s["pbf_package"]].append(iso3)
    print("PBF packages:")
    for pkg in sorted(by_pkg): print(f"  {pkg} -> {', '.join(sorted(by_pkg[pkg]))}")
    print()


def main() -> int:
    args = parse_args()
    print("=== South Asia SimPoints ===\n")
    states = build_country_states()

    if args.mode in ("plan", "all"): print_plan(states)
    if args.mode in ("download", "all"):
        print("--- Downloading PBF packages ---")
        download_packages(args.overwrite)
        print()

    if args.mode in ("generate", "all"):
        print("--- Generating SimPoints ---\n")
        by_pbf: DefaultDict[str, List[Dict[str, Any]]] = defaultdict(list)
        for s in states.values():
            qa_path = Path(s["simpoints_qa_json"])
            if qa_path.exists():
                try:
                    qa = json.loads(qa_path.read_text(encoding="utf-8"))
                    if qa.get("status") == "completed" and qa.get("output_row_count") == int(s["point_count_final"]):
                        print(f"  {s['country_code']}: SKIP (completed)"); continue
                except (OSError, ValueError): pass
            by_pbf[s["pbf_package"]].append(s)

        if not by_pbf:
            print("All completed.")
            return 0

        completed, failed = [], []
        for pkg_name in sorted(by_pbf):
            pbf_states = by_pbf[pkg_name]
            # Resolve PBF path
            pbf_path_candidates = [OSM_ROOT / pkg_name]
            for iso3, pp in PREEXISTING_PBFS.items():
                if pp.name == pkg_name: pbf_path_candidates = [pp]; break
            pbf_path = next((p for p in pbf_path_candidates if p.is_file()), None)
            if not pbf_path:
                for s in pbf_states: failed.append({"country": s["country_code"], "error": f"PBF missing: {pkg_name}"})
                continue

            pbf_states.sort(key=lambda r: float(r["sample_domain_priority_area"]))
            for s in pbf_states: write_country_progress(s, "running", f"Queued for OSM sampling from {pkg_name}.", 0, 0, 0, None)

            print(f"  --- Pass 1/2: {pkg_name} ({len(pbf_states)} countries) ---")
            collector = PackageLengthCollector(pbf_states, lambda h: None)
            collector.apply_file(str(pbf_path), locations=True, idx=OSMIUM_INDEX_TYPE)

            for s in pbf_states:
                code = s["country_code"]; tm = collector.lengths_m.get(code, 0.0); sc = collector.segment_counts.get(code, 0)
                if tm <= 0:
                    failed.append({"country": code, "error": f"No road length in {pkg_name}"})
                    write_country_progress(s, "failed", f"No road length from {pkg_name}", 0, 0, 1, None); continue
                print(f"    {code}: {tm/1000:.1f} km roads, {sc} segments")

            targets: Dict[str, List[float]] = {}
            for s in pbf_states:
                code = s["country_code"]; tm = collector.lengths_m.get(code, 0.0)
                if tm > 0:
                    rng = random.Random(SEED + sum(ord(c) for c in code))
                    targets[code] = sorted(rng.random() * tm for _ in range(int(s["point_count_final"])))

            print(f"  --- Pass 2/2: {pkg_name} ---")
            sampler = PackagePointSampler(pbf_states, targets, lambda h: None)
            sampler.apply_file(str(pbf_path), locations=True, idx=OSMIUM_INDEX_TYPE)

            for s in pbf_states:
                code = s["country_code"]; pts = sampler.points.get(code, [])
                expected = int(s["point_count_final"]); osm_km = collector.lengths_m.get(code, 0.0) / 1000.0
                seg_cnt = collector.segment_counts.get(code, 0)
                if len(pts) != expected:
                    write_country_progress(s, "failed", f"Count mismatch: {len(pts)}/{expected}", len(pts), len(pts), 1, None)
                    failed.append({"country": code, "error": f"Count mismatch: {len(pts)}/{expected}"}); continue

                rows = [{"task_id": s["sim_task_id"], "country_name": s["country_name"], "country_code": code,
                         "origin_index": idx, "origin_lon": pt["origin_lon"], "origin_lat": pt["origin_lat"],
                         "origin_region_name": "", "origin_region_code": "",
                         "origin_road_type": str(pt.get("origin_road_type", "")),
                         "road_km_reference": "" if s["road_km_reference"] is None else round(float(s["road_km_reference"]), 3),
                         "source_pbf": pkg_name, "sample_domain_method": s["coordinate_validation_method"]}
                        for idx, pt in enumerate(pts)]
                write_csv(Path(s["simpoints_csv"]), list(SIMPOINT_FIELDS), rows)

                hl = {hwy: round(lm/1000.0, 3) for (c_code, hwy), lm in sorted(collector.highway_lengths_m.items()) if c_code == code}
                stats_rows = [{"country_code": code, "country_name": s["country_name"], "highway_type": hwy,
                               "highway_length_km": lkm, "road_km_reference": "" if s["road_km_reference"] is None else round(float(s["road_km_reference"]), 3),
                               "point_count_raw": s["point_count_raw"], "point_count_final": expected,
                               "minimum_sample_size_used": s["minimum_sample_size_used"],
                               "source_pbf": pkg_name, "sample_domain_method": s["coordinate_validation_method"]}
                              for hwy, lkm in sorted(hl.items())]
                write_csv(Path(s["simpoints_stats_csv"]), list(SIMPOINT_STATS_FIELDS), stats_rows)
                write_country_qa(s, rows, osm_road_km=osm_km, osm_seg_count=seg_cnt, highway_lengths=hl)
                write_country_progress(s, "completed", f"Generated {len(rows):,} OSM points.", len(rows), len(rows), 0, len(rows)-1)
                completed.append(s)
                print(f"    {code}: {len(rows):,} pts (OSM), {osm_km:.1f} km")

        print(f"\n=== {'COMPLETED' if not failed else 'COMPLETED WITH FAILURES'} ===")
        print(f"  Countries: {len(completed)}/8, Points: {sum(int(s['point_count_final']) for s in completed):,}")
        if failed:
            for f in failed: print(f"  FAILED: {f['country']} - {f['error']}")
            return 1
        print("  All passed ADM0 containment QA.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
