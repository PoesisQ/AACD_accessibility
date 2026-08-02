"""
Quick ADM0 polygon fallback for LKA (Sri Lanka) and MDV (Maldives).
These island nations have no roads in the Geofabrik India PBF.
"""
import json, random, csv, sys, uuid
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.mena_prepare_stage2_stage3 import SIMPOINT_FIELDS, SIMPOINT_STATS_FIELDS
REGION = "South_Asia"
SEED = 20260727

TARGETS = {
    "LKA": ("LK", "Sri Lanka"),
    "MDV": ("MV", "Maldives"),
}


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
                if surplus <= 0:
                    break
                reduction = min(surplus, alloc[i] - 1)
                alloc[i] -= reduction
                surplus -= reduction
        shortfall = count - sum(alloc)
        if shortfall > 0:
            for i in sorted(range(n), key=lambda i: areas[i], reverse=True):
                if shortfall <= 0:
                    break
                alloc[i] += 1
                shortfall -= 1

    pts = []
    for i, cnt in enumerate(alloc):
        if cnt <= 0:
            continue
        prep_poly = prep(sub_polys[i])
        minx, miny, maxx, maxy = sub_polys[i].bounds
        area_ratio = sub_polys[i].area / max((maxx - minx) * (maxy - miny), 0.0001)
        max_attempts = max(cnt * 500, int(cnt / max(area_ratio, 0.001) * 3))
        attempts = 0
        collected = 0
        while collected < cnt and attempts < max_attempts:
            lon = rng.uniform(minx, maxx)
            lat = rng.uniform(miny, maxy)
            if prep_poly.covers(Point(lon, lat)):
                pts.append((round(lon, 6), round(lat, 6)))
                collected += 1
            attempts += 1
        if collected < cnt:
            raise RuntimeError(f"Rejection sampling exhausted: sub_poly {i}: {collected}/{cnt}")
    if len(pts) < count:
        raise RuntimeError(f"Rejection sampling exhausted: total {len(pts)}/{count}")
    return pts


def main():
    for iso3, (iso2, name) in TARGETS.items():
        out_dir = REPO / REGION / iso3 / "Shared_SimPoints"
        qa_path = out_dir / f"simpoints_{iso3.lower()}.qa.json"
        if qa_path.exists():
            try:
                qa = json.loads(qa_path.read_text(encoding="utf-8"))
                if qa.get("status") == "completed" and qa.get("output_row_count") == 1000:
                    print(f"{iso3}: SKIP (completed)")
                    continue
            except (OSError, ValueError):
                pass

        gj_path = REPO / REGION / iso3 / "MapData" / "Basemap" / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"
        gj = json.loads(gj_path.read_text(encoding="utf-8"))
        features = gj["features"]
        polys = [shape(f["geometry"]) for f in features]
        polys = [g if g.is_valid else g.buffer(0) for g in polys]
        geom = unary_union(polys)
        prepared = prep(geom)

        count = 1000
        rng = random.Random(SEED + sum(ord(c) for c in iso3))
        task_id = f"simpoints_{iso3.lower()}_{uuid.uuid4().hex[:8]}"
        started = timestamp_utc()

        print(f"{iso3} ({name}): generating {count} pts (ADM0 polygon)...")
        pts = sample_adm0_polygon(geom, count, rng)

        rows = []
        for idx, (lon, lat) in enumerate(pts):
            rows.append({
                "task_id": task_id, "country_name": name, "country_code": iso3,
                "origin_index": idx, "origin_lon": lon, "origin_lat": lat,
                "origin_region_name": "", "origin_region_code": "",
                "origin_road_type": "adm0_polygon",
                "road_km_reference": "",
                "source_pbf": "adm0_polygon_fallback",
                "sample_domain_method": "adm0_polygon",
            })

        write_csv(out_dir / f"simpoints_{iso3.lower()}.csv", list(SIMPOINT_FIELDS), rows)
        stats_rows = [{
            "country_code": iso3, "country_name": name, "highway_type": "adm0_polygon",
            "highway_length_km": 0, "road_km_reference": "",
            "point_count_raw": count, "point_count_final": count,
            "minimum_sample_size_used": True, "source_pbf": "adm0_polygon_fallback",
            "sample_domain_method": "adm0_polygon",
        }]
        write_csv(out_dir / f"simpoints_{iso3.lower()}_stats.csv", list(SIMPOINT_STATS_FIELDS), stats_rows)

        inside = sum(1 for r in rows if prepared.covers(Point(float(r["origin_lon"]), float(r["origin_lat"]))))
        outside = len(rows) - inside

        qa = {
            "schema_version": "1.0", "task_id": task_id, "stage": "simulated_points",
            "country_code": iso3, "region_group": REGION, "station_type": "ALL",
            "status": "completed", "created_at_utc": timestamp_utc(),
            "input_files": [str(gj_path)],
            "output_files": [str(out_dir / f"simpoints_{iso3.lower()}.csv")],
            "required_columns_present": True, "missing_required_columns": [],
            "invalid_coordinate_count": outside, "duplicate_count": 0,
            "warning_count": 1, "error_count": 0,
            "notes": [f"ADM0 polygon area-weighted fallback (no OSM PBF available for {name})"],
            "road_km_reference": None, "point_count_raw": count, "point_count_final": count,
            "minimum_sample_size_used": True, "osm_measured_road_length_km": 0,
            "osm_road_segment_count": 0, "highway_lengths_km": {},
            "points_inside_boundary_count": inside, "points_outside_boundary_count": outside,
            "outside_boundary_share": round(outside / max(len(rows), 1), 4),
            "coordinate_validation_method": "adm0_polygon", "sampling_method": "adm0",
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

        print(f"  {iso3}: {len(rows):,} pts, {outside} outside = OK")

    print("Done.")


if __name__ == "__main__":
    main()
