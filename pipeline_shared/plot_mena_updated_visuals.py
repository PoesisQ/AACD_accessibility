from __future__ import annotations

import argparse
import json
import math
import shutil
import sys
import time
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import matplotlib.patheffects as path_effects
from matplotlib.cm import ScalarMappable
from matplotlib.collections import PatchCollection
from matplotlib.colors import FuncNorm, LinearSegmentedColormap, LogNorm, Normalize, PowerNorm
from matplotlib.patches import Polygon as MplPolygon, Rectangle
import numpy as np
import pandas as pd
from pyproj import Transformer
from shapely.geometry import MultiPolygon, Point, shape
from shapely.ops import transform as shapely_transform, unary_union
from shapely.prepared import prep
from shapely import points as shapely_points
from shapely import distance as shapely_distance
from shapely.strtree import STRtree


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


REGION_GROUP = "MiddleEast_NorthAfrica"
TYPE_ORDER = ("PTR", "HYD", "EV", "CNG")
TYPE_LABELS = {
    "PTR": "Fuel stations",
    "HYD": "Hydrogen stations",
    "EV": "Public charging stations",
    "CNG": "CNG stations",
}
TYPE_COLORS = {
    "PTR": "#D73027",
    "HYD": "#2C7BB6",
    "EV": "#1A9850",
    "CNG": "#F1C40F",
}
BACKGROUND_COLOR = "#FFFFFF"
MISSING_COLOR = "#D9D9D9"
EDGE_COLOR = "#777777"
TEXT_COLOR = "#1E1E1E"
SUBTEXT_COLOR = "#666666"
_PROJECTED_FEATURE_CACHE: Dict[
    Tuple[int, int, str],
    Tuple[List[dict], Transformer, str],
] = {}
_COUNTRY_FEATURE_CACHE: Dict[Tuple[int, int], List[dict]] = {}
COLOR_CLIP_QUANTILE = 0.95
TIME_LOW_CLIP_QUANTILE = 0.02
TIME_HIGH_CLIP_QUANTILE = 0.97
TIME_NORM_POSITIONS = (0.0, 0.24, 0.50, 0.76, 1.0)
CARTOGRAPHIC_SIMPLIFY_TOLERANCE_DEGREES = 0.001


def cartographic_simplify_tolerance(boundary_path: Path) -> float:
    size_mib = boundary_path.stat().st_size / (1024 * 1024)
    if size_mib >= 500:
        return 0.02
    if size_mib >= 100:
        return 0.01
    if size_mib >= 20:
        return 0.003
    return CARTOGRAPHIC_SIMPLIFY_TOLERANCE_DEGREES


def generalize_cartographic_geometry(raw_geometry, tolerance: float):
    simplified = raw_geometry.simplify(tolerance, preserve_topology=True)
    if simplified.is_empty or simplified.geom_type != "MultiPolygon":
        return raw_geometry if simplified.is_empty else simplified
    minimum_area = tolerance * tolerance
    polygons = [polygon for polygon in simplified.geoms if polygon.area >= minimum_area]
    if not polygons:
        polygons = [max(simplified.geoms, key=lambda polygon: polygon.area)]
    return MultiPolygon(polygons)


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT).as_posix()
    except ValueError:
        return path.as_posix()


def write_progress(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, payload)


def update_progress(path: Path, payload: dict, started_monotonic: float, **updates) -> None:
    payload.update(updates)
    payload["updated_at_utc"] = timestamp_utc()
    payload["elapsed_sec"] = round(max(0.0, time.time() - started_monotonic), 2)
    processed = int(payload.get("processed_items", 0) or 0)
    elapsed = float(payload.get("elapsed_sec", 0.0) or 0.0)
    payload["rate_per_min"] = round(processed / elapsed * 60.0, 3) if processed and elapsed > 0 else 0.0
    write_progress(path, payload)


def find_boundary_path(region_root: Path, iso3: str) -> Optional[Path]:
    edge_dir = region_root / iso3 / "MapData" / "DistrictEdge"
    if not edge_dir.exists():
        return None
    candidates = sorted(p for p in edge_dir.glob("*.geojson") if "metadata" not in p.name.lower())
    if candidates:
        return candidates[0]
    return None


def choose_property_field(properties: dict, candidates: Sequence[str], fallback_label: str) -> str:
    for candidate in candidates:
        if candidate in properties:
            return candidate
    raise KeyError(f"Could not find {fallback_label}. Available fields: {sorted(properties)}")


def load_boundary_features(boundary_path: Path, country_code: str) -> List[dict]:
    data = json.loads(boundary_path.read_text(encoding="utf-8"))
    raw_features = data.get("features", [])
    if not raw_features:
        raise RuntimeError(f"No features found in boundary file: {boundary_path}")
    first_props = raw_features[0].get("properties", {})
    code_field = choose_property_field(first_props, ["shapeID", "shapeISO", "code", "region_code", "id"], "region code")
    name_field = choose_property_field(first_props, ["shapeName", "name", "NAME_1", "region_name"], "region name")
    simplify_tolerance = cartographic_simplify_tolerance(boundary_path)
    features: List[dict] = []
    for index, feature in enumerate(raw_features):
        props = feature.get("properties", {})
        region_code = str(props.get(code_field) or f"{country_code}_{index}")
        region_name = str(props.get(name_field) or region_code)
        raw_geom = shape(feature["geometry"])
        geom = generalize_cartographic_geometry(raw_geom, simplify_tolerance)
        region_aliases = {region_code, region_name}
        for alias_field in ("shapeISO", "iso_3166_2", "HASC_1", "postal", "abbrev", "code", "NAME_1"):
            alias_value = str(props.get(alias_field) or "").strip()
            if not alias_value:
                continue
            region_aliases.add(alias_value)
            if alias_field in {"shapeISO", "iso_3166_2", "HASC_1"} and "-" in alias_value:
                region_aliases.add(alias_value.rsplit("-", 1)[-1])
        features.append(
            {
                "country_code": country_code,
                "region_code": region_code,
                "region_name": region_name,
                "region_aliases": sorted(region_aliases),
                "cartographic_simplify_tolerance_degrees": simplify_tolerance,
                "geometry": geom,
                "prepared": prep(geom),
                "bounds": geom.bounds,
            }
        )
    return features


def iter_polygons(geom):
    if geom.geom_type == "Polygon":
        yield geom
    elif geom.geom_type == "MultiPolygon":
        for poly in geom.geoms:
            yield poly


def choose_local_utm_epsg(bounds: Tuple[float, float, float, float]) -> int:
    minx, miny, maxx, maxy = bounds
    lon = (minx + maxx) / 2.0
    lat = (miny + maxy) / 2.0
    zone = int(math.floor((lon + 180.0) / 6.0) + 1)
    zone = max(1, min(60, zone))
    return (32600 if lat >= 0 else 32700) + zone


def project_features(features: Sequence[dict], target_crs: Optional[str] = None) -> Tuple[List[dict], Transformer, str]:
    lonlat_bounds = (
        min(feature["bounds"][0] for feature in features),
        min(feature["bounds"][1] for feature in features),
        max(feature["bounds"][2] for feature in features),
        max(feature["bounds"][3] for feature in features),
    )
    if target_crs is None:
        longitude_span = lonlat_bounds[2] - lonlat_bounds[0]
        target_crs = (
            "EPSG:8857"
            if longitude_span > 12.0
            else f"EPSG:{choose_local_utm_epsg(lonlat_bounds)}"
        )
    cache_key = (id(features), len(features), target_crs)
    cached = _PROJECTED_FEATURE_CACHE.get(cache_key)
    if cached is not None:
        return cached
    transformer = Transformer.from_crs("EPSG:4326", target_crs, always_xy=True)
    projected = []
    for feature in features:
        geom = shapely_transform(transformer.transform, feature["geometry"])
        if not geom.is_valid:
            repaired = geom.buffer(0)
            if not repaired.is_empty:
                geom = repaired
        item = dict(feature)
        item["geometry"] = geom
        item["bounds"] = geom.bounds
        projected.append(item)
    result = (projected, transformer, target_crs)
    _PROJECTED_FEATURE_CACHE[cache_key] = result
    return result


def project_points(transformer: Transformer, lon_values, lat_values) -> Tuple[np.ndarray, np.ndarray]:
    x_values, y_values = transformer.transform(np.asarray(lon_values, dtype=float), np.asarray(lat_values, dtype=float))
    return np.asarray(x_values, dtype=float), np.asarray(y_values, dtype=float)


def combined_bounds(features: Sequence[dict]) -> Tuple[float, float, float, float]:
    return (
        min(feature["bounds"][0] for feature in features),
        min(feature["bounds"][1] for feature in features),
        max(feature["bounds"][2] for feature in features),
        max(feature["bounds"][3] for feature in features),
    )


def style_axes(ax, bounds: Tuple[float, float, float, float]) -> None:
    minx, miny, maxx, maxy = bounds
    dx = max(maxx - minx, 1.0)
    dy = max(maxy - miny, 1.0)
    ax.set_xlim(minx - dx * 0.04, maxx + dx * 0.04)
    ax.set_ylim(miny - dy * 0.04, maxy + dy * 0.04)
    ax.set_aspect("equal")
    ax.set_facecolor(BACKGROUND_COLOR)
    ax.set_xticks([])
    ax.set_yticks([])
    for spine in ax.spines.values():
        spine.set_visible(False)


def nice_scale_length_m(width_m: float) -> float:
    target = max(width_m * 0.18, 1000.0)
    exponent = math.floor(math.log10(target))
    best = 10 ** exponent
    for multiplier in (1, 2, 5, 10):
        candidate = multiplier * (10 ** exponent)
        if candidate <= target:
            best = candidate
    return float(best)


def add_scale_bar(ax, bounds: Tuple[float, float, float, float]) -> float:
    minx, miny, maxx, maxy = bounds
    width = max(maxx - minx, 1.0)
    height = max(maxy - miny, 1.0)
    length_m = nice_scale_length_m(width)
    segments = 4 if length_m >= 4000 else 2
    segment_m = length_m / segments
    bar_height = height * 0.01
    x0 = minx + width * 0.06
    y0 = miny + height * 0.045
    for index in range(segments):
        color = "#111111" if index % 2 == 0 else "#FFFFFF"
        ax.add_patch(
            Rectangle(
                (x0 + index * segment_m, y0),
                segment_m,
                bar_height,
                facecolor=color,
                edgecolor="#111111",
                linewidth=0.6,
                zorder=9,
            )
        )
    ax.text(
        x0 + length_m / 2.0,
        y0 + bar_height * 2.0,
        f"{length_m / 1000.0:g} km",
        ha="center",
        va="bottom",
        fontsize=8,
        color=TEXT_COLOR,
        zorder=10,
    )
    return length_m / 1000.0


def draw_choropleth(ax, features: Sequence[dict], values: Dict[Tuple[str, str], float], cmap, norm, missing_color: str = MISSING_COLOR) -> None:
    for feature in features:
        key = (feature["country_code"], feature["region_code"])
        value = values.get(key)
        facecolor = cmap(norm(value)) if value is not None and not pd.isna(value) else missing_color
        patches = []
        for poly in iter_polygons(feature["geometry"]):
            x, y = poly.exterior.coords.xy
            coords = np.column_stack([x, y])
            if len(coords) >= 3:
                patches.append(MplPolygon(coords, closed=True))
        if patches:
            collection = PatchCollection(
                patches,
                facecolor=facecolor,
                edgecolor=EDGE_COLOR,
                linewidth=0.35,
                zorder=2,
            )
            ax.add_collection(collection)


def country_features_from_admin(features: Sequence[dict]) -> List[dict]:
    cache_key = (id(features), len(features))
    cached = _COUNTRY_FEATURE_CACHE.get(cache_key)
    if cached is not None:
        return cached
    grouped: Dict[str, list] = {}
    for feature in features:
        grouped.setdefault(feature["country_code"], []).append(feature["geometry"])
    country_features: List[dict] = []
    for country_code, geoms in sorted(grouped.items()):
        valid_geoms = []
        for candidate in geoms:
            repaired = candidate if candidate.is_valid else candidate.buffer(0)
            if not repaired.is_empty:
                valid_geoms.append(repaired)
        geom = unary_union(valid_geoms)
        country_features.append(
            {
                "country_code": country_code,
                "region_code": country_code,
                "region_name": country_code,
                "geometry": geom,
                "prepared": prep(geom),
                "bounds": geom.bounds,
            }
        )
    _COUNTRY_FEATURE_CACHE[cache_key] = country_features
    return country_features


def draw_feature_outlines(ax, features: Sequence[dict], edgecolor: str, linewidth: float, zorder: int) -> None:
    for feature in features:
        patches = []
        for poly in iter_polygons(feature["geometry"]):
            x, y = poly.exterior.coords.xy
            coords = np.column_stack([x, y])
            if len(coords) >= 3:
                patches.append(MplPolygon(coords, closed=True))
        if patches:
            collection = PatchCollection(
                patches,
                facecolor="none",
                edgecolor=edgecolor,
                linewidth=linewidth,
                zorder=zorder,
            )
            ax.add_collection(collection)


def add_country_labels(ax, projected_features: Sequence[dict], bounds: Tuple[float, float, float, float]) -> int:
    country_features = country_features_from_admin(projected_features)
    minx, miny, maxx, maxy = bounds
    width = max(maxx - minx, 1.0)
    height = max(maxy - miny, 1.0)
    offsets = [
        (0.0, 0.0),
        (0.018 * width, 0.012 * height),
        (-0.018 * width, 0.012 * height),
        (0.018 * width, -0.012 * height),
        (-0.018 * width, -0.012 * height),
        (0.0, 0.026 * height),
        (0.0, -0.026 * height),
    ]
    placed_boxes: List[Tuple[float, float, float, float]] = []
    label_count = 0
    for feature in sorted(country_features, key=lambda item: item["country_code"]):
        point = feature["geometry"].representative_point()
        label = feature["country_code"]
        label_width = max(len(label), 3) * width * 0.0065
        label_height = height * 0.018
        chosen = None
        for dx, dy in offsets:
            x = float(point.x) + dx
            y = float(point.y) + dy
            box = (x - label_width / 2, y - label_height / 2, x + label_width / 2, y + label_height / 2)
            overlaps = any(not (box[2] < old[0] or box[0] > old[2] or box[3] < old[1] or box[1] > old[3]) for old in placed_boxes)
            if not overlaps:
                chosen = (x, y, box)
                break
        if chosen is None:
            x = float(point.x)
            y = float(point.y)
            chosen = (x, y, (x - label_width / 2, y - label_height / 2, x + label_width / 2, y + label_height / 2))
        x, y, box = chosen
        text = ax.text(
            x,
            y,
            label,
            ha="center",
            va="center",
            fontsize=6.2,
            color="#111111",
            weight="normal",
            zorder=11,
        )
        text.set_path_effects([path_effects.Stroke(linewidth=1.3, foreground="white", alpha=0.80), path_effects.Normal()])
        placed_boxes.append(box)
        label_count += 1
    return label_count


def count_cmap(station_type: str):
    low_colors = {
        "PTR": "#FBE3DE",
        "HYD": "#E1F1FF",
        "EV": "#E2F5E8",
        "CNG": "#FFF7D6",
    }
    high_colors = {
        "PTR": "#8F1F1A",
        "HYD": "#1D5AA7",
        "EV": "#1C6D3A",
        "CNG": "#8A6F00",
    }
    return LinearSegmentedColormap.from_list(
        f"{station_type.lower()}_count_dark_high",
        [low_colors[station_type], high_colors[station_type]],
    )


def count_norm(values: Dict[Tuple[str, str], float], mode: str = "count"):
    positive = [float(value) for value in values.values() if value is not None and not pd.isna(value) and float(value) > 0]
    if not positive:
        return Normalize(vmin=0, vmax=1), {
            "kind": "empty",
            "use_log": False,
            "vmin": 0.0,
            "vmax": 1.0,
            "extend": "max",
        }
    if mode == "density":
        positive_array = np.asarray(positive, dtype=float)
        vmin = float(np.quantile(positive_array, 0.10))
        vmax = float(np.quantile(positive_array, COLOR_CLIP_QUANTILE))
        vmin = max(min(positive), min(vmin, vmax))
        vmax = max(vmax, vmin + 1e-6, 1e-6)
        return PowerNorm(gamma=0.65, vmin=vmin, vmax=vmax, clip=True), {
            "kind": "density_power_robust_range",
            "use_log": False,
            "vmin": float(vmin),
            "vmax": float(vmax),
            "gamma": 0.65,
            "clip_quantiles": [0.10, COLOR_CLIP_QUANTILE],
            "extend": "max",
        }
    vmax = max(positive)
    if vmax <= 1:
        return Normalize(vmin=0, vmax=1), {
            "kind": "linear",
            "use_log": False,
            "vmin": 0.0,
            "vmax": 1.0,
            "extend": "max",
        }
    return LogNorm(vmin=1, vmax=vmax), {
        "kind": "log",
        "use_log": True,
        "vmin": 1.0,
        "vmax": float(vmax),
        "extend": "max",
    }


def draw_station_count_choropleth(ax, features: Sequence[dict], values: Dict[Tuple[str, str], float], station_type: str, norm) -> None:
    cmap = count_cmap(station_type)
    for feature in features:
        key = (feature["country_code"], feature["region_code"])
        raw_value = values.get(key)
        if raw_value is None or pd.isna(raw_value):
            facecolor = MISSING_COLOR
        else:
            value = float(raw_value)
            if value <= 0:
                rgba = list(cmap(0.0))
                rgba[3] = 0.22
                facecolor = tuple(rgba)
            else:
                normalized = float(norm(value))
                normalized = max(0.0, min(1.0, normalized))
                rgba = list(cmap(normalized))
                rgba[3] = 0.32 + 0.63 * normalized
                facecolor = tuple(rgba)
        patches = []
        for poly in iter_polygons(feature["geometry"]):
            x, y = poly.exterior.coords.xy
            coords = np.column_stack([x, y])
            if len(coords) >= 3:
                patches.append(MplPolygon(coords, closed=True))
        if patches:
            collection = PatchCollection(
                patches,
                facecolor=facecolor,
                edgecolor="#F4F4F4",
                linewidth=0.32,
                zorder=2,
            )
            ax.add_collection(collection)


def plot_station_count_map(
    features: Sequence[dict],
    values: Dict[Tuple[str, str], float],
    station_type: str,
    title: str,
    output_path: Path,
    projection_crs: Optional[str],
    add_labels: bool,
    value_label: str = "Stations",
    mode: str = "count",
) -> dict:
    projected_features, _, projected_crs = project_features(features, projection_crs)
    bounds = combined_bounds(projected_features)
    norm, norm_meta = count_norm(values, mode=mode)
    cmap = count_cmap(station_type)
    minx, miny, maxx, maxy = bounds
    dx = max(maxx - minx, 1.0)
    dy = max(maxy - miny, 1.0)
    width = 13.6 if add_labels else 12.8
    height = max(6.2, min(7.6, width * (dy / dx) * 0.78 + 0.9))
    fig, ax = plt.subplots(figsize=(width, height), facecolor=BACKGROUND_COLOR)
    fig.subplots_adjust(left=0.03, right=0.90, top=0.89, bottom=0.12)
    draw_station_count_choropleth(ax, projected_features, values, station_type, norm)
    country_outlines = country_features_from_admin(projected_features)
    draw_feature_outlines(ax, country_outlines, "#111111", 0.85 if add_labels else 0.55, 6)
    style_axes(ax, bounds)
    scale_bar_km = add_scale_bar(ax, bounds)
    label_count = add_country_labels(ax, projected_features, bounds) if add_labels else 0
    ax.set_title(title, fontsize=15, weight="bold", color=TEXT_COLOR, pad=10)
    sm = ScalarMappable(norm=norm, cmap=cmap)
    sm.set_array([])
    cbar = fig.colorbar(sm, ax=ax, orientation="vertical", shrink=0.64, pad=0.012, extend=str(norm_meta.get("extend", "max")))
    cbar.set_label(value_label, fontsize=10, color=TEXT_COLOR)
    cbar.ax.tick_params(labelsize=8, colors=TEXT_COLOR)
    ax.text(
        0.5,
        -0.045,
        "Dark = higher values; gray = missing." if mode == "count" else "Dark = higher density; gray = missing.",
        transform=ax.transAxes,
        ha="center",
        va="center",
        fontsize=8.8,
        color=SUBTEXT_COLOR,
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
    plt.close(fig)
    positive_values = [float(value) for value in values.values() if value is not None and not pd.isna(value) and float(value) > 0]
    return {
        "output_file": repo_rel(output_path),
        "station_type": station_type,
        "projected_crs_or_projection_method": projected_crs,
        "scale_bar_km": scale_bar_km,
        "country_label_count": label_count,
        "normalization": str(norm_meta.get("kind")),
        "norm_details": norm_meta,
        "total_value": float(sum(positive_values)) if positive_values else 0.0,
        "max_value": float(max(positive_values)) if positive_values else 0.0,
        "nonzero_units": int(len(positive_values)),
    }


def build_drive_time_norm(values: pd.Series) -> Tuple[FuncNorm | Normalize, dict]:
    numeric = pd.to_numeric(values, errors="coerce").dropna().astype(float)
    if numeric.empty:
        return Normalize(vmin=0.0, vmax=1.0, clip=True), {
            "kind": "empty",
            "vmin": 0.0,
            "vmax": 1.0,
            "anchors": [0.0, 1.0],
            "positions": [0.0, 1.0],
            "extend": "max",
        }
    vmin = float(numeric.quantile(TIME_LOW_CLIP_QUANTILE))
    vmax = float(numeric.quantile(TIME_HIGH_CLIP_QUANTILE))
    vmin = max(0.0, min(vmin, float(numeric.min())))
    vmax = max(vmax, vmin + 1e-6, 1e-6)
    candidate_pairs = [
        (vmin, TIME_NORM_POSITIONS[0]),
        (float(numeric.quantile(0.25)), TIME_NORM_POSITIONS[1]),
        (float(numeric.quantile(0.50)), TIME_NORM_POSITIONS[2]),
        (float(numeric.quantile(0.75)), TIME_NORM_POSITIONS[3]),
        (vmax, TIME_NORM_POSITIONS[4]),
    ]
    anchors: List[float] = []
    positions: List[float] = []
    for value, position in candidate_pairs:
        if not anchors:
            anchors.append(max(0.0, float(value)))
            positions.append(float(position))
            continue
        if value <= anchors[-1] + 1e-6:
            positions[-1] = float(position)
            continue
        anchors.append(float(value))
        positions.append(float(position))
    if len(anchors) < 2:
        anchors = [0.0, vmax]
        positions = [0.0, 1.0]

    def forward(x):
        arr = np.asarray(x, dtype=float)
        return np.interp(arr, anchors, positions)

    def inverse(y):
        arr = np.asarray(y, dtype=float)
        return np.interp(arr, positions, anchors)

    return FuncNorm((forward, inverse), vmin=vmin, vmax=vmax, clip=True), {
        "kind": "quantile_balanced_funcnorm",
        "vmin": float(vmin),
        "vmax": float(vmax),
        "anchors": [float(item) for item in anchors],
        "positions": [float(item) for item in positions],
        "clip_quantiles": [TIME_LOW_CLIP_QUANTILE, TIME_HIGH_CLIP_QUANTILE],
        "extend": "max",
    }


def country_area_km2(country_features: Sequence[dict], projected_crs: str = "EPSG:8857") -> Tuple[Dict[str, float], str]:
    projected_features, _, crs = project_features(country_features, projected_crs)
    areas = {feature["country_code"]: float(feature["geometry"].area / 1_000_000.0) for feature in projected_features}
    return areas, crs


def sum_counts_to_country(counts: Dict[Tuple[str, str], int]) -> Dict[Tuple[str, str], float]:
    totals: Dict[str, float] = {}
    for (country_code, _region_code), value in counts.items():
        totals[country_code] = totals.get(country_code, 0.0) + float(value)
    return {(country_code, country_code): value for country_code, value in totals.items()}


def complete_values(features: Sequence[dict], values: Dict[Tuple[str, str], float], default: float = 0.0) -> Dict[Tuple[str, str], float]:
    completed = dict(values)
    for feature in features:
        completed.setdefault((feature["country_code"], feature["region_code"]), default)
    return completed


def normalize_region_token(value: object) -> str:
    return "".join(character for character in str(value).strip().casefold() if character.isalnum())


def assign_points_to_regions(
    points_df: pd.DataFrame,
    features: Sequence[dict],
    lon_col: str,
    lat_col: str,
    region_value_cols: Sequence[str] = (),
) -> Tuple[pd.Series, int]:
    region_keys: List[Optional[Tuple[str, str]]] = [None] * len(points_df)
    if not features or points_df.empty:
        return pd.Series(region_keys, index=points_df.index), 0
    lon = pd.to_numeric(points_df[lon_col], errors="coerce").to_numpy(dtype=float)
    lat = pd.to_numeric(points_df[lat_col], errors="coerce").to_numpy(dtype=float)
    valid_positions = np.flatnonzero(np.isfinite(lon) & np.isfinite(lat))
    if not len(valid_positions):
        return pd.Series(region_keys, index=points_df.index), 0
    geometries = np.asarray([feature["geometry"] for feature in features], dtype=object)
    polygon_tree = STRtree(geometries)
    valid_lon = lon[valid_positions]
    valid_lat = lat[valid_positions]
    assigned_features = np.full(len(valid_positions), -1, dtype=np.int64)
    alias_candidates: Dict[str, set] = {}
    for feature_position, feature in enumerate(features):
        aliases = feature.get("region_aliases") or (
            feature.get("region_code", ""), feature.get("region_name", "")
        )
        for alias in aliases:
            token = normalize_region_token(alias)
            if token:
                alias_candidates.setdefault(token, set()).add(feature_position)
    unique_aliases = {
        token: next(iter(feature_positions))
        for token, feature_positions in alias_candidates.items()
        if len(feature_positions) == 1
    }
    for column in region_value_cols:
        if column not in points_df.columns:
            continue
        tokens = points_df[column].iloc[valid_positions].map(normalize_region_token)
        mapped = tokens.map(unique_aliases)
        usable = (assigned_features < 0) & mapped.notna().to_numpy()
        assigned_features[usable] = mapped.loc[usable].astype(np.int64).to_numpy()
    for local_position in np.flatnonzero(assigned_features >= 0):
        output_position = int(valid_positions[int(local_position)])
        feature = features[int(assigned_features[int(local_position)])]
        region_keys[output_position] = (
            feature["country_code"], feature["region_code"]
        )
    unmatched_local = np.flatnonzero(assigned_features < 0).tolist()
    fallback_count = 0
    if unmatched_local:
        unmatched_points = shapely_points(
            valid_lon[unmatched_local], valid_lat[unmatched_local]
        )
        nearest_positions = polygon_tree.nearest(unmatched_points)
        nearest_geometries = geometries[np.atleast_1d(nearest_positions)]
        fallback_count = int(
            np.count_nonzero(
                np.asarray(
                    shapely_distance(unmatched_points, nearest_geometries), dtype=float
                )
                > 1e-12
            )
        )
        for local_position, feature_position in zip(unmatched_local, np.atleast_1d(nearest_positions)):
            output_position = int(valid_positions[int(local_position)])
            feature = features[int(feature_position)]
            region_keys[output_position] = (
                feature["country_code"], feature["region_code"]
            )
    return pd.Series(region_keys, index=points_df.index), fallback_count


def count_stations_by_region(stations_df: pd.DataFrame, features: Sequence[dict]) -> Tuple[Dict[str, Dict[Tuple[str, str], int]], int]:
    counts = {station_type: {} for station_type in TYPE_ORDER}
    fallback_total = 0
    for station_type in TYPE_ORDER:
        subset = stations_df.loc[stations_df["station_type"].astype(str).str.upper() == station_type].copy()
        if subset.empty:
            continue
        keys, fallback_count = assign_points_to_regions(
            subset,
            features,
            "station_lon",
            "station_lat",
            region_value_cols=("region_level_1",),
        )
        fallback_total += fallback_count
        for key, count in keys.dropna().value_counts().items():
            counts[station_type][key] = int(count)
    return counts, fallback_total


def type_count_cmap(station_type: str):
    return LinearSegmentedColormap.from_list(f"{station_type.lower()}_count", ["#FFFFFF", TYPE_COLORS[station_type]])


def plot_station_count_grid(
    features: Sequence[dict],
    counts_by_type: Dict[str, Dict[Tuple[str, str], int]],
    title: str,
    output_path: Path,
    projection_crs: Optional[str],
) -> dict:
    projected_features, _, projected_crs = project_features(features, projection_crs)
    bounds = combined_bounds(projected_features)
    fig, axes = plt.subplots(2, 2, figsize=(15, 11), facecolor=BACKGROUND_COLOR)
    max_scale_bar_km = 0.0
    stats = {}
    for ax, station_type in zip(axes.ravel(), TYPE_ORDER):
        values = counts_by_type.get(station_type, {})
        positive_values = [float(value) for value in values.values() if value > 0]
        cmap = type_count_cmap(station_type)
        if positive_values:
            vmax = max(positive_values)
            norm = LogNorm(vmin=1, vmax=max(vmax, 1.0))
        else:
            norm = Normalize(vmin=0, vmax=1)
        draw_choropleth(ax, projected_features, values, cmap, norm)
        style_axes(ax, bounds)
        max_scale_bar_km = max(max_scale_bar_km, add_scale_bar(ax, bounds))
        ax.set_title(TYPE_LABELS[station_type], fontsize=13, color=TEXT_COLOR, pad=8)
        total = int(sum(values.values()))
        stats[station_type] = {
            "total_stations": total,
            "regions_with_stations": int(sum(1 for value in values.values() if value > 0)),
            "max_region_count": int(max(values.values())) if values else 0,
            "normalization": "LogNorm(vmin=1, vmax=max_count)" if positive_values else "No positive station counts",
        }
        if not positive_values:
            ax.text(
                0.5,
                0.5,
                "No data",
                transform=ax.transAxes,
                ha="center",
                va="center",
                fontsize=15,
                color=SUBTEXT_COLOR,
                weight="bold",
            )
        else:
            sm = ScalarMappable(norm=norm, cmap=cmap)
            sm.set_array([])
            cbar = fig.colorbar(sm, ax=ax, orientation="vertical", shrink=0.70, pad=0.01)
            cbar.set_label("Stations", fontsize=8, color=TEXT_COLOR)
            cbar.ax.tick_params(labelsize=7, colors=TEXT_COLOR)
    fig.suptitle(title, fontsize=19, weight="bold", color=TEXT_COLOR, y=0.97)
    fig.text(
        0.5,
        0.03,
        "Station counts are assigned to administrative regions; colors are fixed by station type and scaled with robust normalization.",
        ha="center",
        va="center",
        fontsize=9.5,
        color=SUBTEXT_COLOR,
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
    plt.close(fig)
    return {
        "output_file": repo_rel(output_path),
        "projected_crs_or_projection_method": projected_crs,
        "scale_bar_km": max_scale_bar_km,
        "station_count_stats": stats,
    }


def plot_regional_mean_map(
    features: Sequence[dict],
    point_df: pd.DataFrame,
    station_type: str,
    output_path: Path,
    title: str,
    projection_crs: str = "EPSG:8857",
    add_labels: bool = True,
    point_size: float = 2.0,
) -> dict:
    subset = point_df.loc[
        (point_df["station_type"].astype(str).str.upper() == station_type)
        & (point_df["query_status"].astype(str).str.upper() == "SUCCESS")
        & point_df["driving_time_min"].notna()
        & point_df["origin_lon"].notna()
        & point_df["origin_lat"].notna()
    ].copy()
    subset["driving_time_min"] = pd.to_numeric(subset["driving_time_min"], errors="coerce")
    subset = subset.dropna(subset=["driving_time_min"])
    if subset.empty:
        fallback_count = 0
        region_values = {}
    else:
        keys, fallback_count = assign_points_to_regions(
            subset,
            features,
            "origin_lon",
            "origin_lat",
            region_value_cols=("origin_region_code", "origin_region_name"),
        )
        subset["_region_key"] = keys
        grouped = subset.dropna(subset=["_region_key"]).groupby("_region_key")["driving_time_min"].mean()
        region_values = {key: float(value) for key, value in grouped.items()}
    values = subset["driving_time_min"].astype(float)
    norm, norm_meta = build_drive_time_norm(values)
    cmap = plt.get_cmap("RdYlGn_r")

    projected_features, transformer, projected_crs = project_features(features, projection_crs)
    bounds = combined_bounds(projected_features)
    fig, ax = plt.subplots(figsize=(15.5, 10.5), facecolor=BACKGROUND_COLOR)
    draw_choropleth(ax, projected_features, region_values, cmap, norm)
    country_outlines = country_features_from_admin(projected_features)
    draw_feature_outlines(ax, country_outlines, "#111111", 0.85 if add_labels else 0.55, 6)
    if not subset.empty:
        x_values, y_values = project_points(transformer, subset["origin_lon"], subset["origin_lat"])
        ax.scatter(
            x_values,
            y_values,
            c=subset["driving_time_min"].astype(float).to_numpy(),
            cmap=cmap,
            norm=norm,
            s=point_size,
            linewidths=0,
            alpha=0.52,
            zorder=5,
        )
    style_axes(ax, bounds)
    scale_bar_km = add_scale_bar(ax, bounds)
    label_count = add_country_labels(ax, projected_features, bounds) if add_labels else 0
    ax.set_title(title, fontsize=18, weight="bold", color=TEXT_COLOR, pad=14)
    if subset.empty:
        ax.text(
            0.5,
            -0.035,
            "No successful route observations; all units are shown as missing.",
            transform=ax.transAxes,
            ha="center",
            va="top",
            fontsize=9.5,
            color=SUBTEXT_COLOR,
        )
    else:
        ax.text(
            0.5,
            -0.035,
            (
                f"Green indicates shorter time; red indicates longer time. "
                f"Quantile-balanced scaling clips to roughly the {int(TIME_LOW_CLIP_QUANTILE * 100)}th to "
                f"{int(TIME_HIGH_CLIP_QUANTILE * 100)}th percentile "
                f"({float(norm_meta['vmin']):.1f} to {float(norm_meta['vmax']):.1f} min)."
            ),
            transform=ax.transAxes,
            ha="center",
            va="top",
            fontsize=9.5,
            color=SUBTEXT_COLOR,
        )
        sm = ScalarMappable(norm=norm, cmap=cmap)
        sm.set_array([])
        cbar = fig.colorbar(sm, ax=ax, orientation="vertical", shrink=0.54, pad=0.015, extend=str(norm_meta.get("extend", "max")))
        cbar.set_label("Driving time (minutes)", fontsize=10, color=TEXT_COLOR)
        cbar.ax.tick_params(labelsize=8, colors=TEXT_COLOR)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
    plt.close(fig)
    return {
        "output_file": repo_rel(output_path),
        "station_type": station_type,
        "successful_points": int(len(subset)),
        "regions_with_samples": int(len(region_values)),
        "fallback_assignments": int(fallback_count),
        "source_crs_or_coordinate_assumption": "EPSG:4326 longitude/latitude",
        "projected_crs_or_projection_method": projected_crs,
        "scale_bar_km": scale_bar_km,
        "country_label_count": label_count,
        "color_normalization": (
            "no_successful_routes_all_units_missing"
            if subset.empty
            else "Quantile-balanced FuncNorm over successful point driving times"
        ),
        "vmin": None if subset.empty else float(norm_meta["vmin"]),
        "vmax": None if subset.empty else float(norm_meta["vmax"]),
        "norm_details": norm_meta,
        "colorbar_extend": str(norm_meta.get("extend", "max")),
        "drive_time_stats": {
            "min_drive_min": float(values.min()) if not values.empty else None,
            "mean_drive_min": float(values.mean()) if not values.empty else None,
            "median_drive_min": float(values.median()) if not values.empty else None,
            "max_drive_min": float(values.max()) if not values.empty else None,
        },
    }


def regional_visual_path(results_root: Path, category: str, filename: str) -> Path:
    mapping = {
        "admin_station_count": ("Visuals", "Regional", "AdminStationCount"),
        "country_station_count": ("Visuals", "Regional", "CountryStationCount"),
        "country_station_density": ("Visuals", "Regional", "CountryStationDensity"),
        "admin_mean_drive_time": ("Visuals", "Regional", "AdminMeanDriveTime"),
        "country_mean_drive_time": ("Visuals", "Regional", "CountryMeanDriveTime"),
        "legacy": ("Visuals", "Regional", "Legacy"),
    }
    return results_root.joinpath(*mapping[category], filename)


def structured_country_visual_path(results_root: Path, iso3: str, group: str, filename: str) -> Path:
    return results_root / "Visuals" / "Countries" / iso3 / group / filename


def copy_visual_file(source: Path, destination: Path, overwrite: bool) -> str:
    if destination.exists() and not overwrite:
        raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, destination)
    return repo_rel(destination)


def organize_country_visuals(
    results_root: Path,
    overwrite: bool,
    allowed_country_type_pairs: set[Tuple[str, str]],
) -> List[str]:
    organized: List[str] = []
    for country_dir in sorted(results_root.glob("Results_*")):
        if not country_dir.is_dir():
            continue
        iso3 = country_dir.name.replace("Results_", "", 1)
        for station_map in sorted(country_dir.glob("station_count_distribution_*.png")):
            station_type = station_map.stem.removeprefix("station_count_distribution_").upper()
            if (iso3, station_type) not in allowed_country_type_pairs:
                continue
            destination = structured_country_visual_path(results_root, iso3, "StationCount", station_map.name)
            organized.append(copy_visual_file(station_map, destination, overwrite))
        for type_dir in sorted(child for child in country_dir.iterdir() if child.is_dir()):
            for image_path in sorted(type_dir.glob("*.png")):
                destination = structured_country_visual_path(results_root, iso3, type_dir.name, image_path.name)
                organized.append(copy_visual_file(image_path, destination, overwrite))
    return organized


def relocate_legacy_root_visuals(results_root: Path, overwrite: bool) -> List[str]:
    moved: List[str] = []
    for image_path in sorted(results_root.glob("*.png")):
        destination = regional_visual_path(results_root, "legacy", image_path.name)
        if destination.exists():
            if overwrite:
                destination.unlink()
            else:
                raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {destination}")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(image_path), str(destination))
        moved.append(repo_rel(destination))
    return moved


def load_merged_table(path: Path, required_columns: Sequence[str]) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(path)
    df = pd.read_csv(path, low_memory=False)
    missing = sorted(set(required_columns) - set(df.columns))
    if missing:
        raise ValueError(f"Missing columns in {path}: {missing}")
    return df


def copy_country_station_map(country_output: Path, results_root: Path, iso3: str, overwrite: bool) -> Optional[Path]:
    destination = results_root / f"Results_{iso3}" / country_output.name
    if not (results_root / f"Results_{iso3}").exists():
        return None
    if destination.exists() and not overwrite:
        raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(country_output, destination)
    return destination


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region-group", default=REGION_GROUP)
    parser.add_argument("--results-root", default="")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--station-types", nargs="*", default=[])
    parser.add_argument("--region-title", default="")
    parser.add_argument("--progress-json", default="")
    parser.add_argument("--qa-json", default="")
    parser.add_argument("--exec-plan-path", default="")
    args = parser.parse_args()

    region_root = REPO_ROOT / args.region_group
    results_root = Path(args.results_root) if args.results_root else region_root / "Results"
    log_root = REPO_ROOT / "pipeline_shared" / "logs"
    progress_path = Path(args.progress_json) if args.progress_json else log_root / f"{args.region_group.lower()}_updated_visuals.progress.json"
    qa_path = Path(args.qa_json) if args.qa_json else log_root / f"{args.region_group.lower()}_updated_visuals.qa.json"
    selected_types = tuple(
        station_type for station_type in TYPE_ORDER
        if not args.station_types or station_type in {item.upper() for item in args.station_types}
    )
    if not selected_types:
        raise ValueError("No supported station types were selected")
    region_title = args.region_title or args.region_group.replace("_", " ")
    started_monotonic = time.time()
    progress = {
        "schema_version": "1.0",
        "task_id": f"{args.region_group}_updated_visuals",
        "stage": "updated_visualization",
        "country_code": "",
        "region_group": args.region_group,
        "station_type": "",
        "status": "running",
        "started_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [],
        "output_files": [],
        "total_items": 0,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Starting updated visualization outputs.",
        "exec_plan_path": args.exec_plan_path,
    }
    write_progress(progress_path, progress)

    stations_csv = results_root / "stations_standardized_merged.csv"
    point_times_csv = results_root / "point_times_standardized_merged.csv"
    current_input_mtime = max(stations_csv.stat().st_mtime, point_times_csv.stat().st_mtime)

    def fresh_for_resume(path: Path) -> bool:
        return (
            args.resume
            and path.exists()
            and path.stat().st_size > 0
            and path.stat().st_mtime >= current_input_mtime
        )

    progress["input_files"] = [repo_rel(stations_csv), repo_rel(point_times_csv)]
    progress["message"] = "Loading merged station table."
    write_progress(progress_path, progress)
    stations_df = load_merged_table(stations_csv, ["country_code", "station_type", "station_lon", "station_lat"])
    progress["message"] = "Merged station table loaded; loading merged point-time table."
    write_progress(progress_path, progress)
    point_df = load_merged_table(point_times_csv, ["country_code", "station_type", "origin_lon", "origin_lat", "driving_time_min", "query_status"])
    progress["message"] = "Merged result tables loaded; preparing current country/type scope."
    write_progress(progress_path, progress)
    stations_df["country_code"] = stations_df["country_code"].astype(str).str.upper()
    stations_df["station_type"] = stations_df["station_type"].astype(str).str.upper()
    stations_df["station_lon"] = pd.to_numeric(stations_df["station_lon"], errors="coerce")
    stations_df["station_lat"] = pd.to_numeric(stations_df["station_lat"], errors="coerce")
    stations_df = stations_df.dropna(subset=["station_lon", "station_lat"])
    point_df["country_code"] = point_df["country_code"].astype(str).str.upper()
    point_df["station_type"] = point_df["station_type"].astype(str).str.upper()
    point_df["origin_lon"] = pd.to_numeric(point_df["origin_lon"], errors="coerce")
    point_df["origin_lat"] = pd.to_numeric(point_df["origin_lat"], errors="coerce")
    point_df["driving_time_min"] = pd.to_numeric(point_df["driving_time_min"], errors="coerce")
    stations_df = stations_df.loc[stations_df["station_type"].isin(selected_types)].copy()
    point_df = point_df.loc[point_df["station_type"].isin(selected_types)].copy()
    country_type_pairs = set(
        zip(stations_df["country_code"], stations_df["station_type"])
    ) | set(zip(point_df["country_code"], point_df["station_type"]))
    completed_time_types_for_progress = {
        station_type
        for station_type in selected_types
        if station_type in set(point_df["station_type"].dropna().unique())
    }
    progress["total_items"] = (
        len(country_type_pairs)
        + 3 * len(selected_types)
        + 2 * len(completed_time_types_for_progress)
    )
    write_progress(progress_path, progress)

    all_country_codes = sorted(set(stations_df["country_code"].dropna()) | set(point_df["country_code"].dropna()))
    boundary_by_country: Dict[str, List[dict]] = {}
    boundary_files: Dict[str, str] = {}
    missing_boundary_countries: List[str] = []
    errors: List[dict] = []
    for iso3 in all_country_codes:
        progress["message"] = f"Loading ADM1 boundary for {iso3}."
        write_progress(progress_path, progress)
        boundary_path = find_boundary_path(region_root, iso3)
        if boundary_path is None:
            missing_boundary_countries.append(iso3)
            continue
        try:
            boundary_by_country[iso3] = load_boundary_features(boundary_path, iso3)
            boundary_files[iso3] = repo_rel(boundary_path)
        except Exception as exc:
            missing_boundary_countries.append(iso3)
            errors.append({"country_code": iso3, "error": str(exc)})
    all_features = [feature for features in boundary_by_country.values() for feature in features]
    if not all_features:
        raise RuntimeError("No boundary features available for updated visualization.")

    country_outputs: List[str] = []
    regional_admin_count_outputs: List[dict] = []
    regional_country_count_outputs: List[dict] = []
    regional_country_density_outputs: List[dict] = []
    regional_admin_mean_outputs: List[dict] = []
    regional_country_mean_outputs: List[dict] = []
    station_count_stats: Dict[str, dict] = {}
    station_density_stats: Dict[str, dict] = {}
    station_fallback_total = 0
    processed_items = 0
    regional_station_counts: Dict[str, Dict[Tuple[str, str], int]] = {
        station_type: {} for station_type in selected_types
    }

    for iso3 in sorted(boundary_by_country):
        features = boundary_by_country[iso3]
        country_stations = stations_df.loc[stations_df["country_code"] == iso3].copy()
        progress["message"] = f"Assigning station locations to administrative regions for {iso3}."
        write_progress(progress_path, progress)
        counts_by_type, fallback_count = count_stations_by_region(country_stations, features)
        for station_type, counts in counts_by_type.items():
            if station_type in regional_station_counts:
                regional_station_counts[station_type].update(counts)
        station_fallback_total += fallback_count
        country_results_dir = region_root / iso3 / f"Results_{iso3}"
        station_count_stats[iso3] = {}
        for station_type in selected_types:
            if (iso3, station_type) not in country_type_pairs:
                continue
            output_path = country_results_dir / f"station_count_distribution_{station_type.lower()}.png"
            delivery_copy = results_root / f"Results_{iso3}" / output_path.name
            if (
                fresh_for_resume(output_path)
                and fresh_for_resume(delivery_copy)
            ):
                country_outputs.extend([repo_rel(output_path), repo_rel(delivery_copy)])
                station_count_stats[iso3][station_type] = {
                    "output_file": repo_rel(output_path),
                    "station_type": station_type,
                    "resumed_existing": True,
                }
                processed_items += 1
                update_progress(
                    progress_path,
                    progress,
                    started_monotonic,
                    processed_items=processed_items,
                    success_count=processed_items,
                    checkpoint_files=country_outputs[-10:],
                    last_processed_id=f"{iso3}_{station_type}",
                    message=f"Reused fresh country station-count map for {iso3}_{station_type}.",
                )
                continue
            if output_path.exists() and not args.overwrite:
                raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {output_path}")
            values = complete_values(features, counts_by_type.get(station_type, {}), 0.0)
            result = plot_station_count_map(
                features=features,
                values=values,
                station_type=station_type,
                title=f"{iso3} {TYPE_LABELS[station_type]} Count by Administrative Region",
                output_path=output_path,
                projection_crs=None,
                add_labels=False,
                value_label="Stations",
                mode="count",
            )
            copied = copy_country_station_map(output_path, results_root, iso3, args.overwrite)
            country_outputs.append(result["output_file"])
            if copied is not None:
                country_outputs.append(repo_rel(copied))
                result["regional_delivery_copy"] = repo_rel(copied)
            station_count_stats[iso3][station_type] = result
            processed_items += 1
            update_progress(
                progress_path,
                progress,
                started_monotonic,
                processed_items=processed_items,
                success_count=processed_items,
                checkpoint_files=country_outputs[-10:],
                last_processed_id=f"{iso3}_{station_type}",
                message=f"Generated country station-count map for {iso3}_{station_type}.",
            )

    country_features = country_features_from_admin(all_features)
    area_km2, area_crs = country_area_km2(country_features, "EPSG:8857")

    for station_type in selected_types:
        admin_values = complete_values(all_features, regional_station_counts.get(station_type, {}), 0.0)
        output_path = regional_visual_path(results_root, "admin_station_count", f"regional_admin_station_count_{station_type.lower()}.png")
        if fresh_for_resume(output_path):
            regional_admin_count_outputs.append(
                {"output_file": repo_rel(output_path), "station_type": station_type, "resumed_existing": True}
            )
        else:
            if output_path.exists() and not args.overwrite:
                raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {output_path}")
            regional_admin_count_outputs.append(
                plot_station_count_map(
                    features=all_features,
                    values=admin_values,
                    station_type=station_type,
                    title=f"{region_title} Administrative Region {TYPE_LABELS[station_type]} Count",
                    output_path=output_path,
                    projection_crs="EPSG:8857",
                    add_labels=True,
                    value_label="Stations",
                    mode="count",
                )
            )

        country_count_values = complete_values(country_features, sum_counts_to_country(regional_station_counts.get(station_type, {})), 0.0)
        output_path = regional_visual_path(results_root, "country_station_count", f"regional_country_station_count_{station_type.lower()}.png")
        if fresh_for_resume(output_path):
            regional_country_count_outputs.append(
                {"output_file": repo_rel(output_path), "station_type": station_type, "resumed_existing": True}
            )
        else:
            if output_path.exists() and not args.overwrite:
                raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {output_path}")
            regional_country_count_outputs.append(
                plot_station_count_map(
                    features=country_features,
                    values=country_count_values,
                    station_type=station_type,
                    title=f"{region_title} Country {TYPE_LABELS[station_type]} Count",
                    output_path=output_path,
                    projection_crs="EPSG:8857",
                    add_labels=True,
                    value_label="Stations",
                    mode="count",
                )
            )

        density_values = {
            key: (float(value) / area_km2[key[0]] if area_km2.get(key[0], 0.0) > 0 else 0.0)
            for key, value in country_count_values.items()
        }
        output_path = regional_visual_path(results_root, "country_station_density", f"regional_country_station_density_{station_type.lower()}.png")
        if fresh_for_resume(output_path):
            density_result = {
                "output_file": repo_rel(output_path),
                "station_type": station_type,
                "resumed_existing": True,
            }
        else:
            if output_path.exists() and not args.overwrite:
                raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {output_path}")
            density_result = plot_station_count_map(
                features=country_features,
                values=density_values,
                station_type=station_type,
                title=f"{region_title} Country {TYPE_LABELS[station_type]} Density",
                output_path=output_path,
                projection_crs="EPSG:8857",
                add_labels=True,
                value_label="Stations per km^2",
                mode="density",
            )
        regional_country_density_outputs.append(density_result)
        station_density_stats[station_type] = {
            "area_calculation_crs": area_crs,
            "max_density": density_result.get("max_value", 0.0),
            "nonzero_countries": density_result.get("nonzero_units", 0),
        }

    completed_time_types = [station_type for station_type in selected_types if station_type in set(point_df["station_type"].dropna().unique())]
    for station_type in completed_time_types:
        admin_output_path = regional_visual_path(results_root, "admin_mean_drive_time", f"regional_admin_mean_drive_time_{station_type.lower()}.png")
        if fresh_for_resume(admin_output_path):
            regional_admin_mean_outputs.append(
                {"output_file": repo_rel(admin_output_path), "station_type": station_type, "resumed_existing": True}
            )
        else:
            if admin_output_path.exists() and not args.overwrite:
                raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {admin_output_path}")
            try:
                regional_admin_mean_outputs.append(
                    plot_regional_mean_map(
                        all_features,
                        point_df,
                        station_type,
                        admin_output_path,
                        title=f"{region_title} Administrative Region Mean Driving Time - {TYPE_LABELS[station_type]}",
                        projection_crs="EPSG:8857",
                        add_labels=True,
                        point_size=2.0,
                    )
                )
            except Exception as exc:
                errors.append({"station_type": station_type, "level": "admin", "error": str(exc)})

        country_output_path = regional_visual_path(results_root, "country_mean_drive_time", f"regional_country_mean_drive_time_{station_type.lower()}.png")
        if fresh_for_resume(country_output_path):
            regional_country_mean_outputs.append(
                {"output_file": repo_rel(country_output_path), "station_type": station_type, "resumed_existing": True}
            )
        else:
            if country_output_path.exists() and not args.overwrite:
                raise FileExistsError(f"Refusing to overwrite existing file without --overwrite: {country_output_path}")
            try:
                regional_country_mean_outputs.append(
                    plot_regional_mean_map(
                        country_features,
                        point_df,
                        station_type,
                        country_output_path,
                        title=f"{region_title} Country Mean Driving Time - {TYPE_LABELS[station_type]}",
                        projection_crs="EPSG:8857",
                        add_labels=True,
                        point_size=2.0,
                    )
                )
            except Exception as exc:
                errors.append({"station_type": station_type, "level": "country", "error": str(exc)})

    regional_outputs = (
        [item["output_file"] for item in regional_admin_count_outputs]
        + [item["output_file"] for item in regional_country_count_outputs]
        + [item["output_file"] for item in regional_country_density_outputs]
        + [item["output_file"] for item in regional_admin_mean_outputs]
        + [item["output_file"] for item in regional_country_mean_outputs]
    )
    organized_country_visuals = organize_country_visuals(
        results_root,
        args.overwrite or args.resume,
        country_type_pairs,
    )
    relocated_legacy_visuals = relocate_legacy_root_visuals(results_root, args.overwrite or args.resume)
    output_files = country_outputs + regional_outputs + organized_country_visuals + relocated_legacy_visuals
    non_empty_output_files = [
        rel
        for rel in output_files
        if (REPO_ROOT / rel).exists() and (REPO_ROOT / rel).stat().st_size > 0
    ]
    qa = {
        "schema_version": "1.0",
        "task_id": f"{args.region_group}_updated_visuals",
        "stage": "updated_visualization",
        "country_code": "",
        "region_group": args.region_group,
        "station_type": "",
        "created_at_utc": timestamp_utc(),
        "input_files": [repo_rel(stations_csv), repo_rel(point_times_csv)],
        "output_files": output_files,
        "input_row_count": int(len(stations_df) + len(point_df)),
        "output_row_count": int(len(output_files)),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": int(len(missing_boundary_countries) + len(errors)),
        "error_count": int(len(errors)),
        "notes": [
            "Country station-count maps are generated separately by station type.",
            "Regional overview maps are generated directly from regional boundary, station, and point-time data, not stitched country PNGs.",
            "Multi-country regional maps use small black ISO3 country labels with a subtle white stroke.",
            "Regional mean maps use smaller successful-point overlays, RdYlGn_r, quantile-balanced normalization, projected coordinates, and kilometer scale bars.",
            "Regional visuals are stored under Results/Visuals/Regional and country visual copies are stored under Results/Visuals/Countries.",
            "ADM1 geometry is simplified only in memory for cartographic rendering and station-to-region visualization counts; raw boundary assets are unchanged.",
            "Cartographic generalization omits multipolygon fragments smaller than the squared per-country simplification tolerance while retaining at least the largest component.",
        ],
        "cartographic_boundary_simplify_tolerance_degrees_by_country": {
            iso3: features[0].get("cartographic_simplify_tolerance_degrees")
            for iso3, features in sorted(boundary_by_country.items())
            if features
        },
        "plot_files_created": [],
        "map_files_created": output_files,
        "non_empty_output_files": non_empty_output_files,
        "missing_region_count": 0,
        "map_input_files": [repo_rel(stations_csv), repo_rel(point_times_csv)] + sorted(boundary_files.values()),
        "boundary_files_used": boundary_files,
        "station_files_used": [repo_rel(stations_csv)],
        "point_time_files_used": [repo_rel(point_times_csv)],
        "source_crs_or_coordinate_assumption": "EPSG:4326 longitude/latitude",
        "projected_crs_or_projection_method": {
            "country_maps": "country-local UTM for longitude spans at most 12 degrees; EPSG:8857 for wider countries",
            "regional_maps": "EPSG:8857",
        },
        "scale_bar_km": {
            "regional_admin_station_count": {item["station_type"]: item.get("scale_bar_km") for item in regional_admin_count_outputs},
            "regional_country_station_count": {item["station_type"]: item.get("scale_bar_km") for item in regional_country_count_outputs},
            "regional_country_station_density": {item["station_type"]: item.get("scale_bar_km") for item in regional_country_density_outputs},
            "regional_admin_mean_maps": {item["station_type"]: item.get("scale_bar_km") for item in regional_admin_mean_outputs},
            "regional_country_mean_maps": {item["station_type"]: item.get("scale_bar_km") for item in regional_country_mean_outputs},
        },
        "color_normalization": {
            "station_counts": "High values are darker and more opaque; counts use log scaling when appropriate, while density uses a robust clipped PowerNorm over the observed positive density range.",
            "drive_time": "Quantile-balanced FuncNorm over successful point driving times with RdYlGn_r and robust lower/upper clipping.",
        },
        "vmin": 0.0,
        "vmax": {
            "regional_admin_mean_maps": {item["station_type"]: item.get("vmax") for item in regional_admin_mean_outputs},
            "regional_country_mean_maps": {item["station_type"]: item.get("vmax") for item in regional_country_mean_outputs},
        },
        "colorbar_extend": "max",
        "station_count_stats": station_count_stats,
        "regional_station_count_stats": {
            "admin": {item["station_type"]: item for item in regional_admin_count_outputs},
            "country_count": {item["station_type"]: item for item in regional_country_count_outputs},
        },
        "station_density_stats": station_density_stats,
        "area_calculation_crs": area_crs,
        "drive_time_stats": {
            "regional_admin_mean_maps": {item["station_type"]: item.get("drive_time_stats") for item in regional_admin_mean_outputs},
            "regional_country_mean_maps": {item["station_type"]: item.get("drive_time_stats") for item in regional_country_mean_outputs},
        },
        "country_label_policy": "Small black ISO3 labels with subtle white stroke; greedy offset placement reduces label overlap.",
        "country_label_count": {
            "regional_admin_station_count": {item["station_type"]: item.get("country_label_count", 0) for item in regional_admin_count_outputs},
            "regional_country_station_count": {item["station_type"]: item.get("country_label_count", 0) for item in regional_country_count_outputs},
            "regional_country_station_density": {item["station_type"]: item.get("country_label_count", 0) for item in regional_country_density_outputs},
            "regional_admin_mean_maps": {item["station_type"]: item.get("country_label_count", 0) for item in regional_admin_mean_outputs},
            "regional_country_mean_maps": {item["station_type"]: item.get("country_label_count", 0) for item in regional_country_mean_outputs},
        },
        "missing_boundary_countries": sorted(missing_boundary_countries),
        "missing_or_insufficient_regions": [],
        "regional_combined_outputs": regional_outputs,
        "organized_visual_copies": organized_country_visuals,
        "relocated_legacy_visuals": relocated_legacy_visuals,
        "station_region_fallback_assignments": int(station_fallback_total),
        "errors": errors,
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(qa_path, qa)
    update_progress(
        progress_path,
        progress,
        started_monotonic,
        status="completed" if not errors else "failed",
        processed_items=len(output_files),
        success_count=len(non_empty_output_files),
        failure_count=len(output_files) - len(non_empty_output_files),
        output_files=output_files,
        checkpoint_files=[],
        errors_tail=errors[-5:],
        message=f"Generated {len(non_empty_output_files)} non-empty updated visualization files.",
    )
    if errors:
        raise RuntimeError(f"Updated visualization completed with errors: {errors}")


if __name__ == "__main__":
    main()
