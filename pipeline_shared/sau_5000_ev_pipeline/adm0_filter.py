from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, Optional, Tuple

import pandas as pd
from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep


REPO_ROOT = Path(__file__).resolve().parents[1]


def detect_adm0_boundary(
    *,
    country_code: str,
    region_group: str = "",
    fallback_country_root: Optional[Path] = None,
) -> Optional[Path]:
    candidate_dirs = []
    if fallback_country_root is not None:
        candidate_dirs.append(fallback_country_root / "MapData" / "Basemap")
    if region_group and country_code:
        candidate_dirs.append(REPO_ROOT / region_group / country_code / "MapData" / "Basemap")

    seen = set()
    for boundary_dir in candidate_dirs:
        boundary_dir = boundary_dir.resolve()
        if boundary_dir in seen or not boundary_dir.exists():
            continue
        seen.add(boundary_dir)
        geojsons = sorted(boundary_dir.glob("*.geojson"))
        if not geojsons:
            continue
        preferred = [path for path in geojsons if "adm0" in path.name.lower()]
        return preferred[0] if preferred else geojsons[0]
    return None


def load_adm0_boundary(
    *,
    country_code: str,
    region_group: str = "",
    fallback_country_root: Optional[Path] = None,
):
    boundary_path = detect_adm0_boundary(
        country_code=country_code,
        region_group=region_group,
        fallback_country_root=fallback_country_root,
    )
    if boundary_path is None:
        return None, None, None, None, "no_adm0_boundary"
    data = json.loads(boundary_path.read_text(encoding="utf-8"))
    features = [shape(feature["geometry"]) for feature in data.get("features", []) if feature.get("geometry")]
    if not features:
        return None, None, None, boundary_path, "empty_adm0_boundary"
    merged = unary_union(features)
    return merged, prep(merged), merged.bounds, boundary_path, "adm0_polygon_filter"


def filter_origin_frames_to_adm0(
    *,
    best_df: pd.DataFrame,
    all_df: pd.DataFrame,
    country_code: str,
    region_group: str = "",
    fallback_country_root: Optional[Path] = None,
    origin_index_col: str = "origin_index",
    lon_col: str = "origin_lon",
    lat_col: str = "origin_lat",
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, object]]:
    boundary_geom, boundary_prepared, boundary_bounds, boundary_path, method = load_adm0_boundary(
        country_code=country_code,
        region_group=region_group,
        fallback_country_root=fallback_country_root,
    )
    audit: Dict[str, object] = {
        "filter_applied": False,
        "filter_method": method,
        "boundary_geojson": str(boundary_path).replace("\\", "/") if boundary_path is not None else "",
        "total_origin_count": 0,
        "inside_origin_count": 0,
        "outside_origin_count": 0,
        "invalid_origin_count": 0,
        "outside_origin_share": 0.0,
        "filtered_outside_best_rows": 0,
        "filtered_outside_candidate_rows": 0,
    }
    if boundary_prepared is None or boundary_bounds is None:
        return best_df.copy(), all_df.copy(), audit

    required_cols = {origin_index_col, lon_col, lat_col}
    if not required_cols.issubset(best_df.columns):
        missing = sorted(required_cols - set(best_df.columns))
        raise KeyError(f"ADM0 origin filter requires columns missing from best_df: {missing}")
    if origin_index_col not in all_df.columns:
        raise KeyError(f"ADM0 origin filter requires column missing from all_df: {origin_index_col}")

    origin_points = (
        best_df[[origin_index_col, lon_col, lat_col]]
        .drop_duplicates(subset=[origin_index_col])
        .reset_index(drop=True)
        .copy()
    )
    total_origin_count = int(len(origin_points))
    min_lon, min_lat, max_lon, max_lat = boundary_bounds

    inside_flags = []
    invalid_origin_count = 0
    for row in origin_points.itertuples(index=False):
        lon = pd.to_numeric(pd.Series([getattr(row, lon_col)]), errors="coerce").iloc[0]
        lat = pd.to_numeric(pd.Series([getattr(row, lat_col)]), errors="coerce").iloc[0]
        if pd.isna(lon) or pd.isna(lat):
            inside_flags.append(False)
            invalid_origin_count += 1
            continue
        lon = float(lon)
        lat = float(lat)
        if not (min_lon <= lon <= max_lon and min_lat <= lat <= max_lat):
            inside_flags.append(False)
            continue
        inside_flags.append(bool(boundary_prepared.covers(Point(lon, lat))))

    origin_points["inside_country"] = inside_flags
    inside_origin_ids = set(origin_points.loc[origin_points["inside_country"], origin_index_col].tolist())
    inside_origin_count = len(inside_origin_ids)
    outside_origin_count = total_origin_count - inside_origin_count

    filtered_best = best_df.loc[best_df[origin_index_col].isin(inside_origin_ids)].copy()
    filtered_all = all_df.loc[all_df[origin_index_col].isin(inside_origin_ids)].copy()

    audit.update(
        {
            "filter_applied": True,
            "total_origin_count": total_origin_count,
            "inside_origin_count": inside_origin_count,
            "outside_origin_count": outside_origin_count,
            "invalid_origin_count": int(invalid_origin_count),
            "outside_origin_share": round((outside_origin_count / total_origin_count), 6) if total_origin_count else 0.0,
            "filtered_outside_best_rows": int(len(best_df) - len(filtered_best)),
            "filtered_outside_candidate_rows": int(len(all_df) - len(filtered_all)),
        }
    )
    return filtered_best, filtered_all, audit
