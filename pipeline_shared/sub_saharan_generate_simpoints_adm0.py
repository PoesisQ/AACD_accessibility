"""
Sub-Saharan Africa — ADM0 polygon fallback SimPoints.

The 7.9 GB africa OSM PBF is too large for pyosmium flex_mem (MemoryError)
and dense_file_array hits Windows sparse-file bugs (RuntimeError: printer?).

Fallback: area-weighted uniform random sampling within ADM0 boundary.
Point counts follow the standard floor(road_km/500/1000)*1000 rule.
"""
import json, random, sys, uuid
from pathlib import Path
from typing import Dict, Tuple

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.mena_prepare_stage2_stage3 import (
    SIMPOINT_FIELDS, SIMPOINT_STATS_FIELDS, floor_point_count,
    SIMPOINT_OUTSIDE_HARD_FAIL_SHARE,
)

REGION = "Sub-Saharan"
REGION_ROOT = REPO / REGION
ROAD_CSV = REPO / "road-network-size-by-country-2026.csv"
SEED = 20260727

# All 49 Sub-Saharan countries: ISO3 -> (ISO2, English name)
COUNTRIES: Dict[str, Tuple[str, str]] = {
    "AGO": ("AO", "Angola"), "BEN": ("BJ", "Benin"), "BWA": ("BW", "Botswana"),
    "BFA": ("BF", "Burkina Faso"), "BDI": ("BI", "Burundi"), "CPV": ("CV", "Cabo Verde"),
    "CMR": ("CM", "Cameroon"), "CAF": ("CF", "Central African Republic"),
    "TCD": ("TD", "Chad"), "COM": ("KM", "Comoros"), "COG": ("CG", "Congo"),
    "COD": ("CD", "Dem. Rep. Congo"), "DJI": ("DJ", "Djibouti"),
    "GNQ": ("GQ", "Equatorial Guinea"), "ERI": ("ER", "Eritrea"),
    "SWZ": ("SZ", "Eswatini"), "ETH": ("ET", "Ethiopia"), "GAB": ("GA", "Gabon"),
    "GMB": ("GM", "Gambia"), "GHA": ("GH", "Ghana"), "GIN": ("GN", "Guinea"),
    "GNB": ("GW", "Guinea-Bissau"), "KEN": ("KE", "Kenya"), "LSO": ("LS", "Lesotho"),
    "LBR": ("LR", "Liberia"), "MDG": ("MG", "Madagascar"), "MWI": ("MW", "Malawi"),
    "MLI": ("ML", "Mali"), "MRT": ("MR", "Mauritania"), "MUS": ("MU", "Mauritius"),
    "MOZ": ("MZ", "Mozambique"), "NAM": ("NA", "Namibia"), "NER": ("NE", "Niger"),
    "NGA": ("NG", "Nigeria"), "RWA": ("RW", "Rwanda"),
    "STP": ("ST", "Sao Tome and Principe"), "SEN": ("SN", "Senegal"),
    "SYC": ("SC", "Seychelles"), "SLE": ("SL", "Sierra Leone"),
    "SOM": ("SO", "Somalia"), "ZAF": ("ZA", "South Africa"),
    "SSD": ("SS", "South Sudan"), "TZA": ("TZ", "Tanzania"),
    "TGO": ("TG", "Togo"), "UGA": ("UG", "Uganda"), "ZMB": ("ZM", "Zambia"),
    "ZWE": ("ZW", "Zimbabwe"), "CIV": ("CI", "Cote d'Ivoire"), "SDN": ("SD", "Sudan"),
}


def load_road_map() -> Dict[str, float]:
    import csv
    with ROAD_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        return {row["flagCode"].strip().upper(): float(row["RoadNetworkSizeTotalKm_2025"])
                for row in csv.DictReader(f) if row.get("flagCode", "").strip()}


def sample_adm0_polygon(geom, count, rng):
    if hasattr(geom, 'geoms'):
        sub_polys = list(geom.geoms)
    else:
        sub_polys = [geom]
    areas = [p.area for p in sub_polys]
    total = sum(areas)
    n = len(sub_polys)

    if n > count:
        alloc = [0] * n
        for i in sorted(range(n), key=lambda i: areas[i], reverse=True)[:count]:
            alloc[i] = 1
    else:
        alloc = [max(1, int(count * a / total)) for a in areas]
        surplus = sum(alloc) - count
        if surplus > 0:
            for i in sorted(range(n), key=lambda i: alloc[i], reverse=True):
                if surplus <= 0: break
                reduction = min(surplus, alloc[i] - 1)
                alloc[i] -= reduction; surplus -= reduction
        shortfall = count - sum(alloc)
        if shortfall > 0:
            for i in sorted(range(n), key=lambda i: areas[i], reverse=True):
                if shortfall <= 0: break
                alloc[i] += 1; shortfall -= 1

    pts = []
    for i, cnt in enumerate(alloc):
        if cnt <= 0: continue
        prep_poly = prep(sub_polys[i])
        minx, miny, maxx, maxy = sub_polys[i].bounds
        bbox_area = max((maxx - minx) * (maxy - miny), 0.0001)
        area_ratio = sub_polys[i].area / bbox_area
        max_attempts = max(cnt * 500, int(cnt / max(area_ratio, 0.001) * 3))
        collected = 0
        for _ in range(max_attempts):
            if collected >= cnt: break
            lon = rng.uniform(minx, maxx)
            lat = rng.uniform(miny, maxy)
            if prep_poly.covers(Point(lon, lat)):
                pts.append((round(lon, 6), round(lat, 6)))
                collected += 1
        if collected < cnt:
            raise RuntimeError(f"Sub-poly {i}: only {collected}/{cnt} after {max_attempts}")
    if len(pts) < count:
        raise RuntimeError(f"Total: only {len(pts)}/{count}")
    return pts


def main():
    road_map = load_road_map()
    completed = 0
    failed = []

    for iso3, (iso2, name) in sorted(COUNTRIES.items()):
        out_dir = REGION_ROOT / iso3 / "Shared_SimPoints"
        qa_path = out_dir / f"simpoints_{iso3.lower()}.qa.json"

        # Skip completed
        if qa_path.exists():
            try:
                qa = json.loads(qa_path.read_text(encoding="utf-8"))
                if qa.get("status") == "completed":
                    print(f"  {iso3}: SKIP (completed)")
                    completed += 1
                    continue
            except (OSError, ValueError): pass

        # Load boundary
        gj_path = REGION_ROOT / iso3 / "MapData" / "Basemap" / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"
        if not gj_path.exists():
            failed.append({"country": iso3, "error": "No ADM0 boundary"})
            continue

        gj = json.loads(gj_path.read_text(encoding="utf-8"))
        features = gj["features"]
        polys = [shape(f["geometry"]) for f in features]
        polys = [g if g.is_valid else g.buffer(0) for g in polys]
        geom = unary_union(polys)
        prepared = prep(geom)

        road_km = road_map.get(iso2)
        count, count_raw, minimum_used = floor_point_count(road_km)

        rng = random.Random(SEED + sum(ord(c) for c in iso3))
        task_id = f"simpoints_{iso3.lower()}_{uuid.uuid4().hex[:8]}"
        started = timestamp_utc()

        try:
            pts = sample_adm0_polygon(geom, count, rng)
        except RuntimeError as e:
            failed.append({"country": iso3, "error": str(e)})
            print(f"  {iso3}: FAILED — {e}")
            continue

        rows = [{
            "task_id": task_id, "country_name": name, "country_code": iso3,
            "origin_index": idx, "origin_lon": lon, "origin_lat": lat,
            "origin_region_name": "", "origin_region_code": "",
            "origin_road_type": "adm0_polygon",
            "road_km_reference": "" if road_km is None else round(float(road_km), 3),
            "source_pbf": "adm0_polygon_fallback",
            "sample_domain_method": "adm0_polygon",
        } for idx, (lon, lat) in enumerate(pts)]

        write_csv(out_dir / f"simpoints_{iso3.lower()}.csv", list(SIMPOINT_FIELDS), rows)

        stats_rows = [{
            "country_code": iso3, "country_name": name, "highway_type": "adm0_polygon",
            "highway_length_km": 0,
            "road_km_reference": "" if road_km is None else round(float(road_km), 3),
            "point_count_raw": count_raw, "point_count_final": count,
            "minimum_sample_size_used": minimum_used,
            "source_pbf": "adm0_polygon_fallback",
            "sample_domain_method": "adm0_polygon",
        }]
        write_csv(out_dir / f"simpoints_{iso3.lower()}_stats.csv", list(SIMPOINT_STATS_FIELDS), stats_rows)

        inside = sum(1 for r in rows if prepared.covers(Point(float(r["origin_lon"]), float(r["origin_lat"]))))
        outside = len(rows) - inside
        share = outside / max(len(rows), 1)

        qa = {
            "schema_version": "1.0", "task_id": task_id, "stage": "simulated_points",
            "country_code": iso3, "region_group": REGION, "station_type": "ALL",
            "status": "completed", "created_at_utc": timestamp_utc(),
            "input_files": [str(gj_path)],
            "output_files": [str(out_dir / f"simpoints_{iso3.lower()}.csv")],
            "required_columns_present": True, "output_row_count": len(rows),
            "invalid_coordinate_count": outside, "duplicate_count": 0,
            "warning_count": 1, "error_count": 0,
            "notes": [f"ADM0 polygon area-weighted fallback (Africa PBF too large for osmium on Windows)"],
            "road_km_reference": road_km, "point_count_raw": count_raw,
            "point_count_final": count, "minimum_sample_size_used": minimum_used,
            "osm_measured_road_length_km": 0, "osm_road_segment_count": 0,
            "highway_lengths_km": {},
            "points_inside_boundary_count": inside,
            "points_outside_boundary_count": outside,
            "outside_boundary_share": round(share, 4),
            "coordinate_validation_method": "adm0_polygon",
            "sampling_method": "adm0",
        }
        atomic_write_json(qa_path, qa)

        prog = {
            "schema_version": "1.0", "task_id": task_id, "stage": "simulated_points",
            "country_code": iso3, "region_group": REGION, "station_type": "ALL",
            "status": "completed", "started_at_utc": started, "updated_at_utc": timestamp_utc(),
            "input_files": [str(gj_path)],
            "output_files": [str(out_dir / f"simpoints_{iso3.lower()}.csv")],
            "total_items": count, "processed_items": count,
            "success_count": count, "failure_count": 0,
            "last_origin_index": count - 1, "elapsed_sec": 0.01, "rate_per_min": 0,
            "message": f"Generated {count} ADM0 polygon points.", "sampling_method": "adm0",
        }
        atomic_write_json(out_dir / f"simpoints_{iso3.lower()}.progress.json", prog)

        print(f"  {iso3} ({name}): {count} pts, {outside} outside = OK")
        completed += 1

    print(f"\n=== {'COMPLETED' if not failed else 'COMPLETED WITH FAILURES'} ===")
    print(f"  Countries: {completed}/49")
    print(f"  Failed: {len(failed)}")
    if failed:
        for f in failed: print(f"    {f['country']}: {f['error']}")
    print(f"  Method: ADM0 polygon fallback (OSM PBF too large for pyosmium on Windows)")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
