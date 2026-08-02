import argparse
import json
import math
import random
from bisect import bisect_right
from collections import defaultdict
from pathlib import Path

import osmium
import pandas as pd

KEEP_HIGHWAY = {
    "motorway",
    "trunk",
    "primary",
    "secondary",
    "tertiary",
    "motorway_link",
    "trunk_link",
    "primary_link",
    "secondary_link",
    "tertiary_link",
    "residential",
    "unclassified",
    "living_street",
    "service",
    "road",
    "track",
    "cycleway",
    "busway",
    "construction",
}


def write_progress(progress_path, payload):
    progress_path.parent.mkdir(parents=True, exist_ok=True)
    progress_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def haversine_m(lat1, lon1, lat2, lon2):
    radius_m = 6371000.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return 2 * radius_m * math.asin(math.sqrt(a))


def way_coords_and_length(way):
    coords = []
    total_len = 0.0
    prev = None
    for node in way.nodes:
        if not node.location.valid():
            prev = None
            continue
        lat = node.location.lat
        lon = node.location.lon
        if prev is not None:
            total_len += haversine_m(prev[0], prev[1], lat, lon)
        coords.append((lat, lon))
        prev = (lat, lon)
    return coords, total_len


class LengthCollector(osmium.SimpleHandler):
    def __init__(self):
        super().__init__()
        self.total_length_m = 0.0
        self.highway_lengths_m = defaultdict(float)
        self.road_count = 0

    def way(self, way):
        highway = way.tags.get("highway")
        if highway not in KEEP_HIGHWAY:
            return
        _, length_m = way_coords_and_length(way)
        if length_m <= 0:
            return
        self.total_length_m += length_m
        self.highway_lengths_m[highway] += length_m
        self.road_count += 1


class ExactPointSampler(osmium.SimpleHandler):
    def __init__(self, target_distances_m, source_file_name, country_name, country_code):
        super().__init__()
        self.target_distances_m = target_distances_m
        self.source_file_name = source_file_name
        self.country_name = country_name
        self.country_code = country_code
        self.target_index = 0
        self.cumulative_length_before_way_m = 0.0
        self.points = []

    def _append_point(self, lat, lon, highway):
        self.points.append(
            {
                "origin_index": len(self.points),
                "country": self.country_name,
                "country_code": self.country_code,
                "highway": highway,
                "lat": round(lat, 6),
                "lon": round(lon, 6),
                "source_pbf": self.source_file_name,
            }
        )

    def way(self, way):
        if self.target_index >= len(self.target_distances_m):
            return
        highway = way.tags.get("highway")
        if highway not in KEEP_HIGHWAY:
            return
        coords, length_m = way_coords_and_length(way)
        if length_m <= 0 or len(coords) < 2:
            return

        way_start_m = self.cumulative_length_before_way_m
        way_end_m = way_start_m + length_m
        if self.target_distances_m[self.target_index] > way_end_m:
            self.cumulative_length_before_way_m = way_end_m
            return

        cumulative_in_way = [0.0]
        for i in range(1, len(coords)):
            segment_length_m = haversine_m(
                coords[i - 1][0],
                coords[i - 1][1],
                coords[i][0],
                coords[i][1],
            )
            cumulative_in_way.append(cumulative_in_way[-1] + segment_length_m)

        while self.target_index < len(self.target_distances_m):
            target_distance_m = self.target_distances_m[self.target_index]
            if target_distance_m > way_end_m:
                break

            distance_in_way_m = max(target_distance_m - way_start_m, 0.0)
            segment_idx = bisect_right(cumulative_in_way, distance_in_way_m) - 1
            segment_idx = max(0, min(segment_idx, len(coords) - 2))

            segment_start = cumulative_in_way[segment_idx]
            segment_end = cumulative_in_way[segment_idx + 1]
            segment_length_m = segment_end - segment_start
            if segment_length_m <= 0:
                interp = 0.0
            else:
                interp = (distance_in_way_m - segment_start) / segment_length_m
                interp = max(0.0, min(1.0, interp))

            lat1, lon1 = coords[segment_idx]
            lat2, lon2 = coords[segment_idx + 1]
            sample_lat = lat1 + (lat2 - lat1) * interp
            sample_lon = lon1 + (lon2 - lon1) * interp
            self._append_point(sample_lat, sample_lon, highway)
            self.target_index += 1

        self.cumulative_length_before_way_m = way_end_m


def calculate_target_count(road_km):
    rough_points = road_km / 500.0
    rounded = int(math.ceil(rough_points / 1000.0) * 1000)
    return max(1000, rounded)


def save_dataframe(df, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8-sig")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--country-name", required=True)
    parser.add_argument("--country-code", required=True)
    parser.add_argument("--road-km", type=float, required=True)
    parser.add_argument("--pbf", required=True)
    parser.add_argument("--output-csv", required=True)
    parser.add_argument("--stats-csv", required=True)
    parser.add_argument("--progress-json", required=True)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    random.seed(args.seed)

    pbf_path = Path(args.pbf)
    output_csv = Path(args.output_csv)
    stats_csv = Path(args.stats_csv)
    progress_json = Path(args.progress_json)

    if not pbf_path.exists():
        raise FileNotFoundError(f"PBF file not found: {pbf_path}")

    total_points = calculate_target_count(args.road_km)
    progress = {
        "stage": "starting",
        "country_name": args.country_name,
        "country_code": args.country_code,
        "road_km": args.road_km,
        "target_points": total_points,
        "pbf": str(pbf_path),
        "output_csv": str(output_csv),
        "stats_csv": str(stats_csv),
        "seed": args.seed,
        "status": "running",
    }
    write_progress(progress_json, progress)

    collector = LengthCollector()
    collector.apply_file(str(pbf_path), locations=True, idx="sparse_file_array")

    progress.update(
        {
            "stage": "pass1_complete",
            "total_length_m": collector.total_length_m,
            "total_length_km": round(collector.total_length_m / 1000.0, 3),
            "road_count": collector.road_count,
            "highway_lengths_km": {
                key: round(value / 1000.0, 3)
                for key, value in sorted(collector.highway_lengths_m.items())
            },
        }
    )
    write_progress(progress_json, progress)

    if collector.total_length_m <= 0:
        raise RuntimeError("No usable road length was collected from the PBF file.")

    target_distances_m = sorted(random.random() * collector.total_length_m for _ in range(total_points))

    sampler = ExactPointSampler(
        target_distances_m=target_distances_m,
        source_file_name=pbf_path.name,
        country_name=args.country_name,
        country_code=args.country_code,
    )
    sampler.apply_file(str(pbf_path), locations=True, idx="sparse_file_array")

    if len(sampler.points) != total_points:
        raise RuntimeError(
            f"Sampled point count mismatch: expected {total_points}, got {len(sampler.points)}"
        )

    progress.update(
        {
            "stage": "pass2_complete",
            "sampled_points": len(sampler.points),
        }
    )
    write_progress(progress_json, progress)

    points_df = pd.DataFrame(sampler.points)
    stats_df = pd.DataFrame(
        [
            {
                "country": args.country_name,
                "country_code": args.country_code,
                "road_km_reference": args.road_km,
                "sampled_points": total_points,
                "sampled_length_km": round(collector.total_length_m / 1000.0, 3),
                "road_count": collector.road_count,
                "highway": key,
                "length_km": round(value / 1000.0, 3),
            }
            for key, value in sorted(collector.highway_lengths_m.items())
        ]
    )

    save_dataframe(points_df, output_csv)
    save_dataframe(stats_df, stats_csv)

    progress.update(
        {
            "stage": "completed",
            "status": "completed",
            "sampled_points": len(points_df),
            "output_exists": output_csv.exists(),
            "stats_exists": stats_csv.exists(),
        }
    )
    write_progress(progress_json, progress)

    print(json.dumps(progress, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()