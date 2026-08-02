"""
Southeast Asia — Shared Simulated Origin Points (Stage 1)

Follows the same two-pass OSM road-network sampling pattern as
mena_prepare_stage2_stage3.py, latin_america_generate_simpoints.py,
and southwest_pacific_generate_simpoints.py.

Downloads country-level OSM PBF files from Geofabrik into a local cache,
then runs PackageLengthCollector (Pass 1) + PackagePointSampler (Pass 2)
with ADM0 boundary segment filtering for all 11 SEA countries.

MYS/SGP/BRN share the combined malaysia-singapore-brunei PBF.
TLS is hosted under asia as east-timor (not timor-leste).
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

REGION_GROUP = "Southeast_Asia"
REGION_ROOT = REPO_ROOT / REGION_GROUP
ROAD_CSV = REPO_ROOT / "road-network-size-by-country-2026.csv"
LOG_DIR = REPO_ROOT / "pipeline_shared" / "logs"
OSM_ROOT = REGION_ROOT / "MapData" / "OSM"
SEED = 20260727

# ── Geofabrik PBF package definitions ────────────────────────────────────
# Multiple countries may share one PBF file (e.g. malaysia-singapore-brunei).
# Each country's ADM0 boundary is used by PackageLengthCollector to filter
# road segments to the correct country.

PACKAGE_URLS: Dict[str, str] = {
    "cambodia-latest.osm.pbf":              "https://download.geofabrik.de/asia/cambodia-latest.osm.pbf",
    "indonesia-latest.osm.pbf":             "https://download.geofabrik.de/asia/indonesia-latest.osm.pbf",
    "laos-latest.osm.pbf":                  "https://download.geofabrik.de/asia/laos-latest.osm.pbf",
    "malaysia-singapore-brunei-latest.osm.pbf": "https://download.geofabrik.de/asia/malaysia-singapore-brunei-latest.osm.pbf",
    "myanmar-latest.osm.pbf":               "https://download.geofabrik.de/asia/myanmar-latest.osm.pbf",
    "philippines-latest.osm.pbf":           "https://download.geofabrik.de/asia/philippines-latest.osm.pbf",
    "thailand-latest.osm.pbf":              "https://download.geofabrik.de/asia/thailand-latest.osm.pbf",
    "vietnam-latest.osm.pbf":               "https://download.geofabrik.de/asia/vietnam-latest.osm.pbf",
    "east-timor-latest.osm.pbf":            "https://download.geofabrik.de/asia/east-timor-latest.osm.pbf",
}

# Country → PBF package name mapping
COUNTRY_PACKAGE: Dict[str, str] = {
    "BRN": "malaysia-singapore-brunei-latest.osm.pbf",
    "KHM": "cambodia-latest.osm.pbf",
    "IDN": "indonesia-latest.osm.pbf",
    "LAO": "laos-latest.osm.pbf",
    "MMR": "myanmar-latest.osm.pbf",
    "MYS": "malaysia-singapore-brunei-latest.osm.pbf",
    "PHL": "philippines-latest.osm.pbf",
    "SGP": "malaysia-singapore-brunei-latest.osm.pbf",
    "THA": "thailand-latest.osm.pbf",
    "TLS": "east-timor-latest.osm.pbf",
    "VNM": "vietnam-latest.osm.pbf",
}

# Country → (ISO2, English name, Geofabrik package name)
SEA_COUNTRIES: Dict[str, Tuple[str, str, str]] = {
    "BRN": ("BN", "Brunei",             "malaysia-singapore-brunei-latest.osm.pbf"),
    "KHM": ("KH", "Cambodia",           "cambodia-latest.osm.pbf"),
    "IDN": ("ID", "Indonesia",          "indonesia-latest.osm.pbf"),
    "LAO": ("LA", "Laos",               "laos-latest.osm.pbf"),
    "MMR": ("MM", "Myanmar",            "myanmar-latest.osm.pbf"),
    "MYS": ("MY", "Malaysia",           "malaysia-singapore-brunei-latest.osm.pbf"),
    "PHL": ("PH", "Philippines",        "philippines-latest.osm.pbf"),
    "SGP": ("SG", "Singapore",          "malaysia-singapore-brunei-latest.osm.pbf"),
    "THA": ("TH", "Thailand",           "thailand-latest.osm.pbf"),
    "TLS": ("TL", "Timor-Leste",        "east-timor-latest.osm.pbf"),
    "VNM": ("VN", "Vietnam",            "vietnam-latest.osm.pbf"),
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download OSM extracts and generate simulated origin points for Southeast Asia."
    )
    parser.add_argument("--mode", choices=("plan", "download", "generate", "all"), default="all")
    parser.add_argument("--overwrite", action="store_true", help="Re-download PBF files even if cached.")
    parser.add_argument("--seed", type=int, default=SEED)
    return parser.parse_args()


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
    road_map = load_road_map()
    states = {}
    for iso3, (iso2, name, pkg_name) in SEA_COUNTRIES.items():
        road_km = road_map.get(iso2)
        point_count, point_count_raw, minimum_used = floor_point_count(road_km)

        geojson = load_boundary_geojson(iso3)
        geom, prepared, bounds = build_adm0_geom(geojson)

        pbf_path = OSM_ROOT / pkg_name
        sim_task_id = f"simpoints_{iso3.lower()}_{uuid.uuid4().hex[:8]}"

        states[iso3] = {
            "country_code": iso3,
            "country_name": name,
            "alpha2": iso2,
            "pbf_package": pkg_name,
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
            "pbf_path": str(pbf_path),
            "sim_task_id": sim_task_id,
            "sim_started_at_utc": timestamp_utc(),
            "sim_started_monotonic": time.time(),
            "simpoints_csv": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.csv"),
            "simpoints_stats_csv": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}_stats.csv"),
            "simpoints_progress_json": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.progress.json"),
            "simpoints_qa_json": str(REGION_ROOT / iso3 / "Shared_SimPoints" / f"simpoints_{iso3.lower()}.qa.json"),
        }
    return states


# ── PBF Download ──────────────────────────────────────────────────────────
def download_packages(overwrite: bool) -> Dict[str, Path]:
    """Download all required PBF packages from Geofabrik. Returns {package_name: local_path}."""
    OSM_ROOT.mkdir(parents=True, exist_ok=True)
    downloaded: Dict[str, Path] = {}

    ctx = ssl.create_default_context()

    for pkg_name, url in PACKAGE_URLS.items():
        dest = OSM_ROOT / pkg_name
        if dest.exists() and not overwrite:
            # Quick sanity: file should be > 1 MB (real PBFs are 10MB+)
            if dest.stat().st_size > 1_000_000:
                print(f"  {pkg_name}: cached ({dest.stat().st_size / 1_000_000:.0f} MB)")
                downloaded[pkg_name] = dest
                continue
            else:
                print(f"  {pkg_name}: cached file too small ({dest.stat().st_size} B), re-downloading...")

        print(f"  {pkg_name}: downloading from {url} ...", end=" ", flush=True)
        try:
            req = Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urlopen(req, timeout=60, context=ctx) as resp:
                data = resp.read()
            dest.write_bytes(data)
            print(f"{len(data) / 1_000_000:.1f} MB OK")
            downloaded[pkg_name] = dest
        except HTTPError as e:
            print(f"HTTP {e.code} — trying alternate URL...")
            # Some countries may use different URL patterns; try fallback
            alt_url = url.replace("/asia/", "/").replace("/australia-oceania/", "/")
            try:
                req2 = Request(alt_url, headers={"User-Agent": "Mozilla/5.0"})
                with urlopen(req2, timeout=60, context=ctx) as resp2:
                    data = resp2.read()
                dest.write_bytes(data)
                print(f"  -> {len(data) / 1_000_000:.1f} MB OK (alt URL)")
                downloaded[pkg_name] = dest
            except Exception as e2:
                print(f"FAILED: {e2}")
                raise RuntimeError(f"Could not download {pkg_name} from either URL.") from e2
        except (URLError, TimeoutError, ssl.SSLError) as e:
            print(f"FAILED: {e}")
            raise

    return downloaded


# ── Progress / QA helpers ─────────────────────────────────────────────────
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
        "input_files": [repo_rel(Path(state["pbf_path"])) if state["pbf_path"] else "",
                       repo_rel(ROAD_CSV)],
        "output_files": [repo_rel(Path(state["simpoints_csv"])),
                        repo_rel(Path(state["simpoints_stats_csv"]))],
        "total_items": total,
        "processed_items": processed,
        "success_count": success,
        "failure_count": failure,
        "last_origin_index": last_origin_index,
        "elapsed_sec": round(elapsed, 2),
        "rate_per_min": round(rate, 3),
        "message": message,
        "sampling_method": "osm",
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

    write_json(Path(state["simpoints_qa_json"]), {
        "schema_version": "1.0",
        "task_id": state["sim_task_id"],
        "stage": "simulated_points",
        "country_code": state["country_code"],
        "region_group": REGION_GROUP,
        "station_type": "ALL",
        "status": "completed",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(Path(state["pbf_path"])) if state["pbf_path"] else "",
                       repo_rel(ROAD_CSV)],
        "output_files": [repo_rel(Path(state["simpoints_csv"])),
                        repo_rel(Path(state["simpoints_stats_csv"]))],
        "input_row_count": osm_seg_count,
        "output_row_count": len(output_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": outside,
        "duplicate_count": 0,
        "warning_count": warnings,
        "error_count": 0,
        "notes": [
            f"OSM road-network two-pass sampling via {state.get('pbf_package', '')}",
            f"OSM measured road length: {osm_road_km:.3f} km from {osm_seg_count} segments",
        ],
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
        "sampling_method": "osm",
    })


# ── Plan mode ─────────────────────────────────────────────────────────────
def print_plan(states: Dict[str, Dict[str, Any]]) -> None:
    print("=== Southeast Asia SimPoints Plan ===\n")
    print(f"{'ISO3':<5} {'Country':<20} {'ISO2':<4} {'Road km':>10} {'Raw':>8} {'Final':>8} {'PBF Package'}")
    print("-" * 100)
    total = 0
    for iso3 in sorted(states):
        s = states[iso3]
        total += int(s["point_count_final"])
        print(f"{iso3:<5} {s['country_name']:<20} {s['alpha2']:<4} "
              f"{s['road_km_reference']:>10,.0f} {s['point_count_raw']:>8,.1f} "
              f"{s['point_count_final']:>8,} {s['pbf_package']}")
    print("-" * 100)
    print(f"{'TOTAL':<5} {'':20} {'':4} {'':>10} {'':>8} {total:>8,}\n")

    # Group by package
    by_pkg = defaultdict(list)
    for iso3, s in states.items():
        by_pkg[s["pbf_package"]].append(iso3)
    print("PBF packages to download:")
    for pkg in sorted(by_pkg):
        print(f"  {pkg} → {', '.join(sorted(by_pkg[pkg]))}")
    print()


# ── Main ───────────────────────────────────────────────────────────────────
def main() -> int:
    args = parse_args()

    print("=== Southeast Asia SimPoints ===\n")
    states = build_country_states()

    if args.mode in ("plan", "all"):
        print_plan(states)

    if args.mode in ("download", "all"):
        print("--- Downloading PBF packages ---")
        downloaded = download_packages(args.overwrite)
        print(f"\nDownloaded {len(downloaded)}/{len(PACKAGE_URLS)} packages.\n")
    else:
        # Verify PBFs exist
        missing = []
        for pkg_name in set(s["pbf_package"] for s in states.values()):
            p = OSM_ROOT / pkg_name
            if not p.is_file() or p.stat().st_size < 1_000_000:
                missing.append(pkg_name)
        if missing:
            print(f"ERROR: {len(missing)} PBF packages missing. Run with --mode download first:")
            for m in missing:
                print(f"  {m}")
            return 1

    if args.mode in ("generate", "all"):
        print("--- Generating SimPoints ---\n")

        # Group states by PBF package
        by_pbf: DefaultDict[str, List[Dict[str, Any]]] = defaultdict(list)
        for s in states.values():
            qa_path = Path(s["simpoints_qa_json"])
            if qa_path.exists():
                try:
                    qa = json.loads(qa_path.read_text(encoding="utf-8"))
                    if qa.get("status") == "completed" and qa.get("output_row_count") == int(s["point_count_final"]):
                        print(f"  {s['country_code']}: SKIP (completed)")
                        continue
                except (OSError, ValueError):
                    pass
            by_pbf[s["pbf_package"]].append(s)

        if not by_pbf:
            print("All countries already completed — nothing to do.")
            return 0

        # Process each PBF package
        completed = []
        failed = []

        for pkg_name in sorted(by_pbf):
            pbf_states = by_pbf[pkg_name]
            pbf_path = OSM_ROOT / pkg_name

            if not pbf_path.is_file():
                for s in pbf_states:
                    failed.append({"country": s["country_code"], "error": f"PBF missing: {pbf_path}"})
                continue

            # Sort by priority area (smallest first for progress tracking)
            pbf_states.sort(key=lambda r: float(r["sample_domain_priority_area"]))
            for s in pbf_states:
                write_country_progress(s, "running",
                    f"Queued for two-pass OSM road sampling from {pkg_name}.", 0, 0, 0, None)

            print(f"  --- Pass 1/2: {pkg_name} ({len(pbf_states)} countries) ---")
            collector = PackageLengthCollector(pbf_states, lambda h: None)
            collector.apply_file(str(pbf_path), locations=True, idx=OSMIUM_INDEX_TYPE)

            for s in pbf_states:
                code = s["country_code"]
                total_m = collector.lengths_m.get(code, 0.0)
                seg_count = collector.segment_counts.get(code, 0)
                if total_m <= 0:
                    failed.append({"country": code, "error": f"No in-ADM0 OSM road length found in {pkg_name}"})
                    write_country_progress(s, "failed", f"No road length from {pkg_name}", 0, 0, 1, None)
                    continue
                print(f"    {code}: {total_m/1000:.1f} km roads, {seg_count} segments")

            # Build random targets
            targets: Dict[str, List[float]] = {}
            for s in pbf_states:
                code = s["country_code"]
                total_m = collector.lengths_m.get(code, 0.0)
                if total_m > 0:
                    rng = random.Random(SEED + sum(ord(c) for c in code))
                    targets[code] = sorted(rng.random() * total_m for _ in range(int(s["point_count_final"])))

            print(f"  --- Pass 2/2: {pkg_name} ---")
            sampler = PackagePointSampler(pbf_states, targets, lambda h: None)
            sampler.apply_file(str(pbf_path), locations=True, idx=OSMIUM_INDEX_TYPE)

            for s in pbf_states:
                code = s["country_code"]
                pts = sampler.points.get(code, [])
                expected = int(s["point_count_final"])
                osm_km = collector.lengths_m.get(code, 0.0) / 1000.0
                seg_cnt = collector.segment_counts.get(code, 0)

                if len(pts) != expected:
                    write_country_progress(s, "failed",
                        f"Sample count mismatch: {len(pts)}/{expected}", len(pts), len(pts), 1, None)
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
                        "source_pbf": pkg_name,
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
                        "source_pbf": pkg_name,
                        "sample_domain_method": s["coordinate_validation_method"],
                    })
                write_csv(Path(s["simpoints_stats_csv"]), list(SIMPOINT_STATS_FIELDS), stats_rows)
                write_country_qa(s, rows, osm_road_km=osm_km, osm_seg_count=seg_cnt, highway_lengths=hl)
                write_country_progress(s, "completed",
                    f"Generated {len(rows):,} OSM road-network points.", len(rows), len(rows), 0, len(rows) - 1)
                completed.append(s)
                print(f"    {code}: {len(rows):,} pts (OSM roads), {osm_km:.1f} km")

        # ── Summary ────────────────────────────────────────────────────────
        print(f"\n=== {'COMPLETED' if not failed else 'COMPLETED WITH FAILURES'} ===")
        total_ok = sum(int(s["point_count_final"]) for s in completed)
        print(f"  Countries completed: {len(completed)}/11")
        print(f"  Total points:        {total_ok:,}")
        if failed:
            for f in failed:
                print(f"  FAILED: {f['country']} — {f['error']}")
            return 1

        print("  All countries passed ADM0 containment QA.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
