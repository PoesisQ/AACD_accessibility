import argparse
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

R_KM = 6371.0
K_NEAREST = 2


def write_progress(progress_path, payload):
    progress_path.parent.mkdir(parents=True, exist_ok=True)
    progress_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def project_latlon_to_xy_km(lat_series, lon_series, mean_lat_deg=None):
    if mean_lat_deg is None:
        mean_lat_deg = float(np.nanmean(lat_series.astype(float)))
    mean_lat_rad = math.radians(mean_lat_deg)
    lat_rad = np.deg2rad(lat_series.astype(float))
    lon_rad = np.deg2rad(lon_series.astype(float))
    x = R_KM * lon_rad * math.cos(mean_lat_rad)
    y = R_KM * lat_rad
    return np.column_stack((x, y))


def load_points(path):
    df = pd.read_csv(path, low_memory=False)
    for col in ["origin_index", "lat", "lon"]:
        if col not in df.columns:
            raise KeyError(f"Point file missing required column: {col}")
    df = df.copy()
    df["lat"] = pd.to_numeric(df["lat"], errors="coerce")
    df["lon"] = pd.to_numeric(df["lon"], errors="coerce")
    df = df.dropna(subset=["lat", "lon"]).reset_index(drop=True)
    return df


def load_stations(path):
    df = pd.read_csv(path, low_memory=False)
    for col in ["station_id", "station_name", "lat", "lon"]:
        if col not in df.columns:
            raise KeyError(f"Station file missing required column: {col}")
    df = df.copy()
    df["lat"] = pd.to_numeric(df["lat"], errors="coerce")
    df["lon"] = pd.to_numeric(df["lon"], errors="coerce")
    df = df.dropna(subset=["lat", "lon"]).reset_index(drop=True)
    return df


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-id", required=True)
    parser.add_argument("--origins-csv", required=True)
    parser.add_argument("--stations-csv", required=True)
    parser.add_argument("--output-csv", required=True)
    parser.add_argument("--progress-json", required=True)
    args = parser.parse_args()

    origins_csv = Path(args.origins_csv)
    stations_csv = Path(args.stations_csv)
    output_csv = Path(args.output_csv)
    progress_json = Path(args.progress_json)

    progress = {
        "stage": "starting",
        "dataset_id": args.dataset_id,
        "origins_csv": str(origins_csv),
        "stations_csv": str(stations_csv),
        "output_csv": str(output_csv),
        "status": "running",
        "k_nearest": K_NEAREST,
    }
    write_progress(progress_json, progress)

    origins_df = load_points(origins_csv)
    stations_df = load_stations(stations_csv)

    actual_k = min(K_NEAREST, len(stations_df))
    if actual_k <= 0:
        raise RuntimeError("No valid stations were available for matching.")

    progress.update(
        {
            "stage": "loaded",
            "origin_rows": int(len(origins_df)),
            "station_rows": int(len(stations_df)),
            "k_used": int(actual_k),
        }
    )
    write_progress(progress_json, progress)

    mean_lat = float(np.nanmean(origins_df["lat"].astype(float)))
    origins_xy = project_latlon_to_xy_km(origins_df["lat"], origins_df["lon"], mean_lat_deg=mean_lat)
    stations_xy = project_latlon_to_xy_km(stations_df["lat"], stations_df["lon"], mean_lat_deg=mean_lat)

    tree = cKDTree(stations_xy)
    dists, idxs = tree.query(origins_xy, k=actual_k)

    if actual_k == 1:
        dists = dists.reshape(-1, 1)
        idxs = idxs.reshape(-1, 1)

    results = []
    for origin_pos, origin in origins_df.iterrows():
        for rank, (dist_km, station_idx) in enumerate(zip(dists[origin_pos], idxs[origin_pos]), start=1):
            station = stations_df.iloc[int(station_idx)]
            record = {
                "origin_index": int(origin["origin_index"]),
                "origin_lat": origin["lat"],
                "origin_lon": origin["lon"],
                "rank": rank,
                "euclidean_km": float(dist_km),
                "station_index": int(station_idx),
                "station_id": station["station_id"],
                "station_name": station["station_name"],
                "station_lat": station["lat"],
                "station_lon": station["lon"],
            }
            for col in origins_df.columns:
                if col not in {"lat", "lon"}:
                    record[f"origin_{col}"] = origin.get(col, None)
            for col in stations_df.columns:
                if col not in {"lat", "lon", "station_name"}:
                    record[f"station_{col}"] = station.get(col, None)
            results.append(record)

    results_df = pd.DataFrame(results)
    preferred_cols = [
        "origin_index",
        "origin_country",
        "origin_country_code",
        "origin_highway",
        "origin_lat",
        "origin_lon",
        "rank",
        "euclidean_km",
        "station_id",
        "station_name",
        "station_lat",
        "station_lon",
        "station_country",
        "station_country_code",
        "station_station_type",
        "station_address",
    ]
    available_cols = [col for col in preferred_cols if col in results_df.columns]
    remaining_cols = [col for col in results_df.columns if col not in available_cols]
    results_df = results_df[available_cols + remaining_cols]

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    results_df.to_csv(output_csv, index=False, encoding="utf-8-sig")

    progress.update(
        {
            "stage": "completed",
            "status": "completed",
            "output_rows": int(len(results_df)),
            "unique_origins": int(results_df["origin_index"].nunique()),
            "unique_station_ids": int(results_df["station_id"].nunique()),
            "output_exists": output_csv.exists(),
            "min_distance_km": float(results_df["euclidean_km"].min()),
            "median_distance_km": float(results_df["euclidean_km"].median()),
            "max_distance_km": float(results_df["euclidean_km"].max()),
        }
    )
    write_progress(progress_json, progress)
    print(json.dumps(progress, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()