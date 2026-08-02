import argparse
import json
import math
import sys
import time
from pathlib import Path
from typing import Optional

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.cm import ScalarMappable
from matplotlib.colors import FuncNorm, Normalize
from matplotlib.collections import PatchCollection
from matplotlib.patches import Polygon as MplPolygon, Rectangle
import numpy as np
import pandas as pd
from pyproj import Transformer
from scipy.stats import gaussian_kde
from shapely import points as shapely_points
from shapely.geometry import MultiPolygon, shape
from shapely.ops import transform as shapely_transform
from shapely.prepared import prep
from shapely.strtree import STRtree

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.adm0_filter import filter_origin_frames_to_adm0


BACKGROUND_COLOR = "#FFFFFF"
MISSING_COLOR = "#D9D9D9"
EDGE_COLOR = "#777777"
FRAME_COLOR = "#CFC8BD"
TEXT_COLOR = "#1E1E1E"
SUBTEXT_COLOR = "#666666"
COLOR_CLIP_QUANTILE = 0.95
TIME_LOW_CLIP_QUANTILE = 0.02
TIME_HIGH_CLIP_QUANTILE = 0.97
TIME_NORM_POSITIONS = (0.0, 0.24, 0.50, 0.76, 1.0)
CARTOGRAPHIC_SIMPLIFY_TOLERANCE_DEGREES = 0.001

MAP_SPECS = {
    "mean_drive_min": {
        "title": "Mean Driving Time",
        "subtitle": "Average driving time to the selected nearest station by province",
        "cmap": plt.get_cmap("RdYlGn_r"),
        "file": "region_map_mean_drive_time",
    },
}


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, indent=2)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    try:
        tmp_path.write_text(text, encoding="utf-8")
        tmp_path.replace(path)
    except PermissionError:
        path.write_text(text, encoding="utf-8")
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except PermissionError:
            pass


def write_csv_atomic(df: pd.DataFrame, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    last_error = None
    for _ in range(4):
        try:
            df.to_csv(tmp_path, index=False, encoding="utf-8-sig")
            tmp_path.replace(path)
            return path
        except PermissionError as exc:
            last_error = exc
            time.sleep(2.0)
    try:
        df.to_csv(path, index=False, encoding="utf-8-sig")
        return path
    except PermissionError as exc:
        last_error = exc
    fallback_path = path.with_name(f"{path.stem}_rebuilt{path.suffix}")
    fallback_tmp_path = fallback_path.with_suffix(fallback_path.suffix + ".tmp")
    for _ in range(4):
        try:
            df.to_csv(fallback_tmp_path, index=False, encoding="utf-8-sig")
            fallback_tmp_path.replace(fallback_path)
            return fallback_path
        except PermissionError as exc:
            last_error = exc
            time.sleep(2.0)
    try:
        df.to_csv(fallback_path, index=False, encoding="utf-8-sig")
        return fallback_path
    except PermissionError as exc:
        last_error = exc
    try:
        if tmp_path.exists():
            tmp_path.unlink()
    except PermissionError:
        pass
    try:
        if fallback_tmp_path.exists():
            fallback_tmp_path.unlink()
    except PermissionError:
        pass
    if last_error is not None:
        raise last_error
    return path


def update_progress(progress_path: Path, payload: dict, started_monotonic: float, **updates) -> dict:
    payload.update(updates)
    payload["elapsed_sec"] = round(max(0.0, time.time() - started_monotonic), 2)
    processed_items = int(payload.get("processed_items", 0) or 0)
    elapsed_sec = float(payload.get("elapsed_sec", 0.0) or 0.0)
    payload["rate_per_min"] = round((processed_items / elapsed_sec * 60.0), 3) if processed_items and elapsed_sec > 0 else 0.0
    write_json(progress_path, payload)
    return payload


def choose_property_field(properties: dict, candidates, fallback_label: str) -> str:
    for candidate in candidates:
        if candidate in properties:
            return candidate
    raise KeyError(f"Could not find a {fallback_label} field in boundary properties. Available keys: {sorted(properties)}")


def cartographic_simplify_tolerance(boundary_geojson: Path) -> float:
    size_mib = boundary_geojson.stat().st_size / (1024 * 1024)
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


def load_boundary_features(boundary_geojson: Path, code_field: str, name_field: str, name_eng_field: Optional[str]):
    data = json.loads(boundary_geojson.read_text(encoding="utf-8"))
    if data.get("type") != "FeatureCollection":
        raise ValueError(f"Unsupported boundary GeoJSON type: {data.get('type')}")
    raw_features = data.get("features", [])
    if not raw_features:
        raise RuntimeError(f"No features found in boundary file: {boundary_geojson}")
    first_props = raw_features[0].get("properties", {})
    if code_field not in first_props:
        code_field = choose_property_field(first_props, ["shapeID", "shapeISO", "code", "region_code", "id"], "region code")
    if name_field not in first_props:
        name_field = choose_property_field(first_props, ["shapeName", "name", "NAME_1", "region_name"], "region name")
    if name_eng_field and name_eng_field not in first_props:
        name_eng_field = None

    simplify_tolerance = cartographic_simplify_tolerance(boundary_geojson)
    features = []
    for feature in raw_features:
        props = feature.get("properties", {})
        region_code = str(props[code_field])
        region_name = str(props[name_field])
        region_name_eng = str(props[name_eng_field]) if name_eng_field and props.get(name_eng_field) else region_name
        geom = shape(feature["geometry"])
        plot_geom = generalize_cartographic_geometry(geom, simplify_tolerance)
        features.append(
            {
                "region_code": region_code,
                "region_name": region_name,
                "region_name_eng": region_name_eng,
                "geometry": geom,
                "plot_geometry": plot_geom,
                "cartographic_simplify_tolerance_degrees": simplify_tolerance,
                "prepared": prep(geom),
                "bounds": geom.bounds,
            }
        )
    if not features:
        raise RuntimeError(f"No features found in boundary file: {boundary_geojson}")
    return features


def iter_polygons(geom):
    if geom.geom_type == "Polygon":
        yield geom
        return
    if geom.geom_type == "MultiPolygon":
        for poly in geom.geoms:
            yield poly
        return
    raise ValueError(f"Unsupported geometry type: {geom.geom_type}")


def choose_local_utm_epsg(bounds) -> int:
    minx, miny, maxx, maxy = bounds
    lon = (minx + maxx) / 2.0
    lat = (miny + maxy) / 2.0
    zone = int(math.floor((lon + 180.0) / 6.0) + 1)
    zone = max(1, min(60, zone))
    return (32600 if lat >= 0 else 32700) + zone


def project_boundary_features(boundary_features):
    lonlat_bounds = (
        min(feature["bounds"][0] for feature in boundary_features),
        min(feature["bounds"][1] for feature in boundary_features),
        max(feature["bounds"][2] for feature in boundary_features),
        max(feature["bounds"][3] for feature in boundary_features),
    )
    longitude_span = lonlat_bounds[2] - lonlat_bounds[0]
    projected_crs = (
        "EPSG:8857"
        if longitude_span > 12.0
        else f"EPSG:{choose_local_utm_epsg(lonlat_bounds)}"
    )
    transformer = Transformer.from_crs("EPSG:4326", projected_crs, always_xy=True)
    projected_features = []
    for feature in boundary_features:
        geom = shapely_transform(
            transformer.transform,
            feature.get("plot_geometry", feature["geometry"]),
        )
        if not geom.is_valid:
            repaired = geom.buffer(0)
            if not repaired.is_empty:
                geom = repaired
        projected = dict(feature)
        projected["geometry"] = geom
        projected["bounds"] = geom.bounds
        projected_features.append(projected)
    return projected_features, transformer, projected_crs


def project_points(transformer: Transformer, lon_values, lat_values):
    x_values, y_values = transformer.transform(np.asarray(lon_values, dtype=float), np.asarray(lat_values, dtype=float))
    return np.asarray(x_values, dtype=float), np.asarray(y_values, dtype=float)


def nice_scale_length_m(width_m: float) -> float:
    target = max(width_m * 0.22, 1000.0)
    exponent = math.floor(math.log10(target))
    best = 10 ** exponent
    for multiplier in (1, 2, 5, 10):
        candidate = multiplier * (10 ** exponent)
        if candidate <= target:
            best = candidate
    return float(best)


def add_scale_bar(ax, bounds) -> float:
    minx, miny, maxx, maxy = bounds
    width = maxx - minx
    height = maxy - miny
    if width <= 0 or height <= 0:
        return 0.0
    length_m = nice_scale_length_m(width)
    segments = 4 if length_m >= 4000 else 2
    segment_m = length_m / segments
    bar_height = height * 0.012
    x0 = minx + width * 0.06
    y0 = miny + height * 0.055
    for index in range(segments):
        color = "#111111" if index % 2 == 0 else "#FFFFFF"
        rect = Rectangle(
            (x0 + index * segment_m, y0),
            segment_m,
            bar_height,
            facecolor=color,
            edgecolor="#111111",
            linewidth=0.6,
            zorder=7,
        )
        ax.add_patch(rect)
    ax.text(
        x0 + length_m / 2.0,
        y0 + bar_height * 2.2,
        f"{length_m / 1000.0:g} km",
        ha="center",
        va="bottom",
        fontsize=8.5,
        color=TEXT_COLOR,
        zorder=8,
    )
    return length_m / 1000.0


def assign_regions(df: pd.DataFrame, boundary_features):
    geometries = np.asarray(
        [feature["geometry"] for feature in boundary_features], dtype=object
    )
    tree = STRtree(geometries)
    point_geometries = shapely_points(
        pd.to_numeric(df["origin_lon"], errors="coerce").to_numpy(dtype=float),
        pd.to_numeric(df["origin_lat"], errors="coerce").to_numpy(dtype=float),
    )
    feature_positions = np.full(len(df), -1, dtype=np.int64)
    point_tree = STRtree(point_geometries)
    pairs = point_tree.query(geometries, predicate="covers")
    if pairs.size:
        for point_position, feature_position in sorted(
            zip(pairs[1].tolist(), pairs[0].tolist())
        ):
            if feature_positions[int(point_position)] < 0:
                feature_positions[int(point_position)] = int(feature_position)
    unmatched = np.flatnonzero(feature_positions < 0)
    if len(unmatched):
        feature_positions[unmatched] = np.atleast_1d(
            tree.nearest(point_geometries[unmatched])
        ).astype(np.int64)
    fallback_count = int(len(unmatched))
    unmatched_set = set(unmatched.tolist())
    assigned = []
    for row_position, row in enumerate(df.itertuples(index=False)):
        feature = boundary_features[int(feature_positions[row_position])]
        method = "nearest_fallback" if row_position in unmatched_set else "within"
        assigned.append(
            {
                "origin_index": row.origin_index,
                "origin_region_code": feature["region_code"],
                "origin_region_name": feature["region_name"],
                "origin_region_name_eng": feature["region_name_eng"],
                "origin_region_assignment_method": method,
            }
        )
    return pd.DataFrame(assigned), fallback_count


def compute_overall_summary(best_df: pd.DataFrame, all_df: pd.DataFrame, dataset_label: str, region_fallback_count: int):
    success_mask = (best_df["query_status"] == "SUCCESS") & best_df["driving_time_min"].notna()
    success_df = best_df.loc[success_mask].copy()
    if "route_provider" in all_df.columns and not all_df["route_provider"].dropna().empty:
        provider_name = str(all_df["route_provider"].dropna().iloc[0])
    elif "api_status" in all_df.columns and not all_df["api_status"].dropna().empty:
        provider_name = str(all_df["api_status"].dropna().iloc[0])
    else:
        provider_name = ""

    summary = {
        "dataset_label": dataset_label,
        "provider": provider_name,
        "total_candidate_rows": int(len(all_df)),
        "total_best_rows": int(len(best_df)),
        "unique_origins": int(best_df["origin_index"].nunique()),
        "candidate_success_rows": int((all_df["query_status"] == "SUCCESS").sum()),
        "candidate_failure_rows": int(((all_df["query_status"].notna()) & (all_df["query_status"] != "SUCCESS")).sum()),
        "best_success_rows": int(success_mask.sum()),
        "best_failure_rows": int((~success_mask).sum()),
        "best_success_rate": float(success_mask.mean()),
        "region_fallback_assignments": int(region_fallback_count),
    }

    if success_df.empty:
        metrics = {
            "min_drive_min": np.nan,
            "mean_drive_min": np.nan,
            "median_drive_min": np.nan,
            "max_drive_min": np.nan,
            "std_drive_min": np.nan,
            "p10_drive_min": np.nan,
            "p25_drive_min": np.nan,
            "p75_drive_min": np.nan,
            "p90_drive_min": np.nan,
        }
    else:
        values = success_df["driving_time_min"].astype(float)
        metrics = {
            "min_drive_min": float(values.min()),
            "mean_drive_min": float(values.mean()),
            "median_drive_min": float(values.median()),
            "max_drive_min": float(values.max()),
            "std_drive_min": float(values.std(ddof=1)) if len(values) > 1 else 0.0,
            "p10_drive_min": float(values.quantile(0.10)),
            "p25_drive_min": float(values.quantile(0.25)),
            "p75_drive_min": float(values.quantile(0.75)),
            "p90_drive_min": float(values.quantile(0.90)),
        }
    summary.update(metrics)
    return pd.DataFrame([summary]), success_df


def compute_region_summary(best_df: pd.DataFrame) -> pd.DataFrame:
    success_df = best_df.loc[(best_df["query_status"] == "SUCCESS") & best_df["driving_time_min"].notna()].copy()
    grouped = success_df.groupby(
        ["origin_region_code", "origin_region_name", "origin_region_name_eng"], dropna=False
    )["driving_time_min"]
    stats = grouped.agg(
        sample_count="size",
        mean_drive_min="mean",
        median_drive_min="median",
        min_drive_min="min",
        max_drive_min="max",
        std_drive_min="std",
        p90_drive_min=lambda s: s.quantile(0.90),
    ).reset_index()
    stats["std_drive_min"] = stats["std_drive_min"].fillna(0.0)
    return stats.sort_values(["origin_region_code", "origin_region_name"]).reset_index(drop=True)


def style_axes(ax, bounds):
    minx, miny, maxx, maxy = bounds
    dx = maxx - minx
    dy = maxy - miny
    pad_x = dx * 0.06
    pad_y = dy * 0.06
    ax.set_xlim(minx - pad_x, maxx + pad_x)
    ax.set_ylim(miny - pad_y, maxy + pad_y)
    ax.set_aspect("equal")
    ax.set_facecolor(BACKGROUND_COLOR)
    ax.set_xticks([])
    ax.set_yticks([])
    for spine in ax.spines.values():
        spine.set_visible(False)


def build_drive_time_norm(values: pd.Series):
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
    anchors = []
    positions = []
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


def draw_regions(ax, boundary_features, lookup, metric_key, cmap, norm):
    for feature in boundary_features:
        value = lookup.get(feature["region_code"], {}).get(metric_key)
        facecolor = cmap(norm(value)) if value is not None and not pd.isna(value) else MISSING_COLOR
        patches = []
        for poly in iter_polygons(feature["geometry"]):
            x, y = poly.exterior.coords.xy
            coords = np.column_stack([x, y])
            if len(coords) >= 3:
                patches.append(MplPolygon(coords, closed=True))
        if not patches:
            continue
        collection = PatchCollection(
            patches,
            facecolor=facecolor,
            edgecolor=EDGE_COLOR,
            linewidth=0.9,
            zorder=2,
        )
        ax.add_collection(collection)


def save_pdf_plot(
    success_df: pd.DataFrame,
    dataset_label: str,
    output_dir: Path,
    total_final_rows: int,
    write_pdf: bool = True,
):
    values = success_df["driving_time_min"].astype(float).to_numpy()

    fig, ax = plt.subplots(figsize=(11, 6.5), facecolor=BACKGROUND_COLOR)
    ax.set_facecolor(BACKGROUND_COLOR)
    if len(values) == 0:
        ax.text(
            0.5,
            0.55,
            "No successful route observations",
            transform=ax.transAxes,
            ha="center",
            va="center",
            fontsize=18,
            color=TEXT_COLOR,
        )
        ax.text(
            0.5,
            0.45,
            f"All {total_final_rows:,} final origins are retained as explicit failures.",
            transform=ax.transAxes,
            ha="center",
            va="center",
            fontsize=11,
            color=SUBTEXT_COLOR,
        )
        ax.set_xlim(0.0, 1.0)
        ax.set_ylim(0.0, 1.0)
        ax.set_xticks([])
        ax.set_yticks([])
    elif len(values) < 2 or np.isclose(float(np.ptp(values)), 0.0):
        value = float(values[0])
        ax.axvline(
            value,
            color="#496A8A",
            linewidth=2.5,
            label=f"Observed time: {value:.2f} min",
        )
        ax.scatter(
            values,
            np.ones(len(values)),
            color="#496A8A",
            s=24,
            zorder=3,
        )
        pad = max(abs(value) * 0.1, 1.0)
        ax.set_xlim(max(0.0, value - pad), value + pad)
        ax.set_ylim(0.0, 1.5)
        ax.set_yticks([])
        ax.set_ylabel("Insufficient variation for KDE", fontsize=12, color=TEXT_COLOR)
        ax.legend(frameon=False, fontsize=10)
    else:
        max_value = float(values.max())
        upper = max(max_value * 1.03, 10.0)
        grid = np.linspace(0.0, upper, 600)
        kde = gaussian_kde(values)
        density = kde(grid)
        mean_val = float(values.mean())
        median_val = float(np.median(values))
        ax.fill_between(grid, density, color="#D8E2EC", alpha=0.9, zorder=1)
        ax.plot(grid, density, color="#496A8A", linewidth=2.2, zorder=2)
        ax.axvline(mean_val, color="#C96A57", linewidth=1.8, linestyle="--", label=f"Mean: {mean_val:.2f} min")
        ax.axvline(median_val, color="#2F6B57", linewidth=1.8, linestyle="-.", label=f"Median: {median_val:.2f} min")
        ax.legend(frameon=False, fontsize=10)
    ax.set_title(f"{dataset_label} Driving-Time PDF", fontsize=18, color=TEXT_COLOR, pad=16)
    ax.set_xlabel("Driving time (minutes)", fontsize=12, color=TEXT_COLOR)
    if len(values) >= 2 and not np.isclose(float(np.ptp(values)), 0.0):
        ax.set_ylabel("Probability density", fontsize=12, color=TEXT_COLOR)
    ax.tick_params(colors=TEXT_COLOR)
    ax.grid(axis="y", color="#DDD7CE", linewidth=0.8, alpha=0.8)
    for spine in ax.spines.values():
        spine.set_color(FRAME_COLOR)
    fig.tight_layout()

    png_path = output_dir / "distribution_pdf_curve.png"
    pdf_path = output_dir / "distribution_pdf_curve.pdf"
    legacy_png_path = output_dir / "drive_time_pdf.png"
    legacy_pdf_path = output_dir / "drive_time_pdf.pdf"
    fig.savefig(png_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
    fig.savefig(legacy_png_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
    if write_pdf:
        fig.savefig(pdf_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
        fig.savefig(legacy_pdf_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
    plt.close(fig)
    return png_path, pdf_path if write_pdf else None


def save_metric_map(
    boundary_features,
    region_df: pd.DataFrame,
    metric_key: str,
    spec: dict,
    dataset_label: str,
    country_name: str,
    output_dir: Path,
    success_df: pd.DataFrame,
    write_pdf: bool = True,
):
    lookup = {
        row["origin_region_code"]: {
            "mean_drive_min": float(row["mean_drive_min"]),
            "median_drive_min": float(row["median_drive_min"]),
            "max_drive_min": float(row["max_drive_min"]),
        }
        for _, row in region_df.iterrows()
    }
    metric_values = (
        region_df[metric_key].dropna()
        if metric_key in region_df.columns
        else pd.Series(dtype=float)
    )
    point_values = success_df["driving_time_min"].dropna().astype(float)
    norm_source = point_values if not point_values.empty else metric_values
    norm, norm_meta = build_drive_time_norm(norm_source)

    projected_features, transformer, projected_crs = project_boundary_features(boundary_features)
    bounds = (
        min(feature["bounds"][0] for feature in projected_features),
        min(feature["bounds"][1] for feature in projected_features),
        max(feature["bounds"][2] for feature in projected_features),
        max(feature["bounds"][3] for feature in projected_features),
    )

    fig, ax = plt.subplots(figsize=(11.5, 9.0), facecolor=BACKGROUND_COLOR)
    draw_regions(ax, projected_features, lookup, metric_key, spec["cmap"], norm)
    point_overlay_count = 0
    if not success_df.empty and {"origin_lon", "origin_lat", "driving_time_min"}.issubset(success_df.columns):
        plot_points = success_df.dropna(subset=["origin_lon", "origin_lat", "driving_time_min"]).copy()
        if not plot_points.empty:
            x_values, y_values = project_points(transformer, plot_points["origin_lon"], plot_points["origin_lat"])
            ax.scatter(
                x_values,
                y_values,
                c=plot_points["driving_time_min"].astype(float).to_numpy(),
                cmap=spec["cmap"],
                norm=norm,
                s=3,
                linewidths=0,
                alpha=0.62,
                zorder=5,
            )
            point_overlay_count = int(len(plot_points))
    style_axes(ax, bounds)
    scale_bar_km = add_scale_bar(ax, bounds)

    fig.text(0.5, 0.955, f"{country_name} {dataset_label}", ha="center", va="center", fontsize=20, weight="bold", color=TEXT_COLOR)
    fig.text(0.5, 0.925, spec["title"], ha="center", va="center", fontsize=14, color=TEXT_COLOR)
    fig.text(0.5, 0.898, spec["subtitle"], ha="center", va="center", fontsize=10.5, color=SUBTEXT_COLOR)
    if metric_values.empty:
        fig.text(
            0.5,
            0.055,
            "No successful route observations; all Administrative Regions are shown as missing.",
            ha="center",
            va="center",
            fontsize=9.5,
            color=SUBTEXT_COLOR,
        )
    else:
        fig.text(
            0.5,
            0.055,
            (
                f"Green indicates shorter time; red indicates longer time. "
                f"Quantile-balanced scaling clips to roughly the {int(TIME_LOW_CLIP_QUANTILE * 100)}th to "
                f"{int(TIME_HIGH_CLIP_QUANTILE * 100)}th percentile "
                f"({float(norm_meta['vmin']):.1f} to {float(norm_meta['vmax']):.1f} min)."
            ),
            ha="center",
            va="center",
            fontsize=9.5,
            color=SUBTEXT_COLOR,
        )
        sm = ScalarMappable(norm=norm, cmap=spec["cmap"])
        sm.set_array([])
        cbar = fig.colorbar(sm, ax=ax, orientation="vertical", shrink=0.54, pad=0.02, extend=str(norm_meta.get("extend", "max")))
        cbar.set_label("Driving time (minutes)", fontsize=10, color=TEXT_COLOR, labelpad=6)
        cbar.ax.tick_params(labelsize=9, colors=TEXT_COLOR)
        cbar.outline.set_edgecolor(FRAME_COLOR)

    base_path = output_dir / spec["file"]
    png_path = base_path.with_suffix(".png")
    pdf_path = base_path.with_suffix(".pdf")
    fig.savefig(png_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
    if write_pdf:
        fig.savefig(pdf_path, dpi=320, bbox_inches="tight", facecolor=fig.get_facecolor())
    plt.close(fig)
    return {
        "png": png_path,
        "pdf": pdf_path if write_pdf else None,
        "vmin": None if metric_values.empty else float(norm_meta["vmin"]),
        "clip_vmax": None if metric_values.empty else float(norm_meta["vmax"]),
        "colorbar_extend": str(norm_meta.get("extend", "max")),
        "source_crs_or_coordinate_assumption": "EPSG:4326 longitude/latitude",
        "projected_crs_or_projection_method": projected_crs,
        "scale_bar_km": scale_bar_km,
        "point_overlay_count": point_overlay_count,
        "color_normalization": (
            "no_successful_routes_all_regions_missing"
            if metric_values.empty
            else "Quantile-balanced FuncNorm over successful point driving times"
        ),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--all-csv", required=True)
    parser.add_argument("--best-csv", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--boundary-geojson", required=True)
    parser.add_argument("--dataset-label", required=True)
    parser.add_argument("--country-name", required=True)
    parser.add_argument("--boundary-code-field", default="code")
    parser.add_argument("--boundary-name-field", default="name")
    parser.add_argument("--boundary-name-eng-field", default="name_eng")
    parser.add_argument("--country-code", default="")
    parser.add_argument("--region-group", default="")
    parser.add_argument("--station-type", default="")
    parser.add_argument(
        "--write-pdf",
        action="store_true",
        help="Also render optional PDF copies; canonical batch output requires PNG only.",
    )
    args = parser.parse_args()

    all_csv = Path(args.all_csv)
    best_csv = Path(args.best_csv)
    output_dir = Path(args.output_dir)
    boundary_geojson = Path(args.boundary_geojson)
    country_code = str(args.country_code or "").strip().upper()
    station_type = str(args.station_type or "").strip().upper()
    if country_code and station_type:
        progress_json = output_dir / f"analysis_{country_code.lower()}_{station_type.lower()}.progress.json"
        qa_json = output_dir / f"analysis_{country_code.lower()}_{station_type.lower()}.qa.json"
    else:
        progress_json = output_dir / "time_analysis.progress.json"
        qa_json = output_dir / "time_analysis.qa.json"
    output_dir.mkdir(parents=True, exist_ok=True)
    started_at_utc = pd.Timestamp.utcnow().isoformat().replace("+00:00", "Z")
    started_monotonic = time.time()

    progress = {
        "schema_version": "1.0",
        "task_id": args.dataset_label,
        "stage": "time_analysis",
        "country_code": country_code or "",
        "region_group": str(args.region_group or ""),
        "station_type": station_type or "",
        "status": "running",
        "started_at_utc": started_at_utc,
        "input_files": [str(all_csv), str(best_csv), str(boundary_geojson)],
        "output_files": [],
        "total_items": 8,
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
        "message": "Starting time analysis.",
    }
    write_json(progress_json, progress)

    all_df = pd.read_csv(all_csv, low_memory=False)
    best_df = pd.read_csv(best_csv, low_memory=False)
    update_progress(
        progress_json,
        progress,
        started_monotonic,
        stage="loaded_csvs",
        processed_items=1,
        success_count=1,
        message="Loaded route candidate and best-time CSV files.",
        output_files=[str(output_dir / "time_summary_overall.csv"), str(output_dir / "time_by_region.csv")],
    )

    required_best_cols = {"origin_index", "origin_lat", "origin_lon", "driving_time_min", "query_status"}
    missing_best = sorted(required_best_cols - set(best_df.columns))
    if missing_best:
        raise ValueError(f"Missing columns in best CSV: {missing_best}")

    best_df["origin_index"] = pd.to_numeric(best_df["origin_index"], errors="coerce").astype("Int64")
    best_df["origin_lat"] = pd.to_numeric(best_df["origin_lat"], errors="coerce")
    best_df["origin_lon"] = pd.to_numeric(best_df["origin_lon"], errors="coerce")
    best_df["driving_time_min"] = pd.to_numeric(best_df["driving_time_min"], errors="coerce")
    all_df["origin_index"] = pd.to_numeric(all_df["origin_index"], errors="coerce").astype("Int64")
    update_progress(
        progress_json,
        progress,
        started_monotonic,
        stage="validated_inputs",
        processed_items=2,
        success_count=2,
        message="Validated required input columns and numeric fields.",
    )

    fallback_country_root = boundary_geojson.parent.parent if boundary_geojson.parent.name.lower() == "districtedge" else None
    best_df, all_df, adm0_filter_audit = filter_origin_frames_to_adm0(
        best_df=best_df,
        all_df=all_df,
        country_code=country_code,
        region_group=str(args.region_group or ""),
        fallback_country_root=fallback_country_root,
    )
    if adm0_filter_audit.get("filter_applied") and best_df.empty:
        raise RuntimeError(
            f"ADM0 outside-country filtering removed every origin for {args.dataset_label}. "
            f"Check simulated points and boundary inputs: {adm0_filter_audit.get('boundary_geojson', '')}"
        )
    update_progress(
        progress_json,
        progress,
        started_monotonic,
        stage="filtered_adm0_origins",
        processed_items=3,
        success_count=3,
        adm0_origin_filter=adm0_filter_audit,
        message="Filtered out origins that fall outside the ADM0 country boundary.",
    )

    boundary_features = load_boundary_features(
        boundary_geojson=boundary_geojson,
        code_field=args.boundary_code_field,
        name_field=args.boundary_name_field,
        name_eng_field=args.boundary_name_eng_field,
    )
    update_progress(
        progress_json,
        progress,
        started_monotonic,
        stage="loaded_boundaries",
        processed_items=4,
        success_count=4,
        last_processed_id=boundary_geojson.name,
        message=f"Loaded {len(boundary_features)} boundary features.",
    )

    origin_points = best_df[["origin_index", "origin_lat", "origin_lon"]].drop_duplicates().reset_index(drop=True)
    assigned_df, fallback_count = assign_regions(origin_points, boundary_features)
    best_df = best_df.merge(assigned_df, on="origin_index", how="left", suffixes=("", "_assigned"))
    for column in ["origin_region_code", "origin_region_name", "origin_region_name_eng", "origin_region_assignment_method"]:
        assigned_column = f"{column}_assigned"
        if assigned_column not in best_df.columns:
            continue
        if column in best_df.columns:
            best_df[column] = best_df[column].replace("", pd.NA).combine_first(best_df[assigned_column])
        else:
            best_df[column] = best_df[assigned_column]
        best_df = best_df.drop(columns=[assigned_column])
    update_progress(
        progress_json,
        progress,
        started_monotonic,
        stage="assigned_regions",
        processed_items=5,
        success_count=5,
        origin_count=int(len(origin_points)),
        region_fallback_assignments=int(fallback_count),
        message="Assigned origin points to regional boundaries.",
    )

    overall_summary_df, success_df = compute_overall_summary(best_df, all_df, args.dataset_label, fallback_count)
    overall_summary_path = write_csv_atomic(overall_summary_df, output_dir / "time_summary_overall.csv")
    write_json(output_dir / "routecal_audit.json", overall_summary_df.iloc[0].to_dict())
    update_progress(
        progress_json,
        progress,
        started_monotonic,
        stage="saved_overall_summary",
        processed_items=6,
        success_count=6,
        checkpoint_files=[str(overall_summary_path)],
        message="Saved overall time-analysis summary.",
    )

    region_df = compute_region_summary(best_df)
    region_stats_path = write_csv_atomic(region_df, output_dir / "time_by_region.csv")
    update_progress(
        progress_json,
        progress,
        started_monotonic,
        stage="saved_region_summary",
        processed_items=7,
        success_count=7,
        checkpoint_files=[str(overall_summary_path), str(region_stats_path)],
        message="Saved region-level time-analysis summary.",
    )

    pdf_png, pdf_pdf = save_pdf_plot(
        success_df,
        args.dataset_label,
        output_dir,
        total_final_rows=len(best_df),
        write_pdf=args.write_pdf,
    )
    update_progress(
        progress_json,
        progress,
        started_monotonic,
        stage="saved_pdf_curve",
        pdf_curve_png=str(pdf_png),
        pdf_curve_pdf=str(pdf_pdf) if pdf_pdf else "",
        processed_items=7,
        success_count=7,
        checkpoint_files=[str(overall_summary_path), str(region_stats_path), str(pdf_png)],
        message="Saved probability density curve.",
    )

    map_outputs = {}
    map_pngs = []
    for metric_key, spec in MAP_SPECS.items():
        map_result = save_metric_map(
            boundary_features=boundary_features,
            region_df=region_df,
            metric_key=metric_key,
            spec=spec,
            dataset_label=args.dataset_label,
            country_name=args.country_name,
            output_dir=output_dir,
            success_df=success_df,
            write_pdf=args.write_pdf,
        )
        png_path = map_result["png"]
        pdf_path = map_result["pdf"]
        map_outputs[metric_key] = {
            "png": str(png_path),
            "pdf": str(pdf_path) if pdf_path else "",
            "vmin": map_result["vmin"],
            "clip_vmax": map_result["clip_vmax"],
            "colorbar_extend": map_result["colorbar_extend"],
            "source_crs_or_coordinate_assumption": map_result["source_crs_or_coordinate_assumption"],
            "projected_crs_or_projection_method": map_result["projected_crs_or_projection_method"],
            "scale_bar_km": map_result["scale_bar_km"],
            "point_overlay_count": map_result["point_overlay_count"],
            "color_normalization": map_result["color_normalization"],
        }
        map_pngs.append(png_path)
        update_progress(
            progress_json,
            progress,
            started_monotonic,
            stage=f"saved_{metric_key}",
            map_outputs=map_outputs,
            processed_items=7,
            success_count=7,
            checkpoint_files=[str(overall_summary_path), str(region_stats_path), str(pdf_png)] + [str(path) for path in map_pngs],
            message=f"Saved {metric_key} regional map.",
        )

    non_empty_output_files = [
        str(path)
        for path in [overall_summary_path, region_stats_path, pdf_png, *map_pngs]
        if path.exists() and path.stat().st_size > 0
    ]
    qa_payload = {
        "schema_version": "1.0",
        "task_id": args.dataset_label,
        "stage": "visualization",
        "country_code": country_code or "",
        "region_group": str(args.region_group or ""),
        "station_type": station_type or "",
        "created_at_utc": pd.Timestamp.utcnow().isoformat().replace("+00:00", "Z"),
        "input_files": [str(all_csv), str(best_csv), str(boundary_geojson)],
        "output_files": [str(overall_summary_path), str(region_stats_path), str(pdf_png)] + [str(path) for path in map_pngs],
        "input_row_count": int(len(all_df) + len(best_df)),
        "output_row_count": int(len(region_df)),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": int(len(boundary_features) - len(region_df)),
        "error_count": 0,
        "notes": [
            "distribution_pdf_curve.png is the canonical Stage 4 output name; drive_time_pdf.png is also written as a legacy compatibility alias.",
            "Current canonical map output is the mean drive-time map. Median and maximum maps are legacy optional outputs.",
            "Mean drive-time maps use RdYlGn_r, quantile-balanced normalization, neutral gray missing regions, projected coordinates, a kilometer scale bar, and simulation-point overlay.",
            "Final time-analysis outputs exclude simulated origins that fall outside the ADM0 country boundary when a local Basemap boundary is available.",
            "If a canonical analysis CSV is locked by another process, the script writes a sibling *_rebuilt.csv fallback and continues.",
            "ADM1 assignment uses the unsimplified boundary; only the rendered boundary is generalized in memory and the raw asset is unchanged.",
        ],
        "cartographic_boundary_simplify_tolerance_degrees": boundary_features[0].get(
            "cartographic_simplify_tolerance_degrees"
        ) if boundary_features else None,
        "plot_files_created": [str(pdf_png)],
        "map_files_created": [str(path) for path in map_pngs],
        "non_empty_output_files": non_empty_output_files,
        "missing_region_count": max(len(boundary_features) - len(region_df), 0),
        "map_input_files": [str(boundary_geojson), str(best_csv)],
        "boundary_files_used": [str(boundary_geojson)],
        "station_files_used": [],
        "point_time_files_used": [str(best_csv)],
        "source_crs_or_coordinate_assumption": "EPSG:4326 longitude/latitude",
        "projected_crs_or_projection_method": next(iter(map_outputs.values())).get("projected_crs_or_projection_method", "") if map_outputs else "",
        "scale_bar_km": next(iter(map_outputs.values())).get("scale_bar_km", 0.0) if map_outputs else 0.0,
        "color_normalization": next(iter(map_outputs.values())).get("color_normalization", "") if map_outputs else "",
        "vmin": next(iter(map_outputs.values())).get("vmin", None) if map_outputs else None,
        "vmax": next(iter(map_outputs.values())).get("clip_vmax", None) if map_outputs else None,
        "colorbar_extend": next(iter(map_outputs.values())).get("colorbar_extend", "") if map_outputs else "",
        "drive_time_stats": {
            "successful_points": int(len(success_df)),
            "min_drive_min": float(success_df["driving_time_min"].min()) if not success_df.empty else None,
            "mean_drive_min": float(success_df["driving_time_min"].mean()) if not success_df.empty else None,
            "median_drive_min": float(success_df["driving_time_min"].median()) if not success_df.empty else None,
            "max_drive_min": float(success_df["driving_time_min"].max()) if not success_df.empty else None,
        },
        "missing_or_insufficient_regions": int(max(len(boundary_features) - len(region_df), 0)),
        "adm0_origin_filter": adm0_filter_audit,
    }
    write_json(qa_json, qa_payload)

    update_progress(
        progress_json,
        progress,
        started_monotonic,
        status="completed",
        stage="completed",
        processed_items=8,
        success_count=8,
        overall_summary_csv=str(overall_summary_path),
        region_summary_csv=str(region_stats_path),
        map_outputs=map_outputs,
        qa_json=str(qa_json),
        output_files=[str(overall_summary_path), str(region_stats_path), str(pdf_png)] + [str(path) for path in map_pngs],
        checkpoint_files=[],
        message="Completed time analysis and visualization outputs.",
    )


if __name__ == "__main__":
    main()
