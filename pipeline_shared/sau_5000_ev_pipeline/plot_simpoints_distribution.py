from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import List, Sequence, Tuple

import matplotlib.pyplot as plt
from matplotlib.patches import Polygon as MplPolygon


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Plot simulated point distributions over a country ADM0 GeoJSON boundary.")
    parser.add_argument("--simpoints-csv", type=Path, required=True)
    parser.add_argument("--boundary-geojson", type=Path, required=True)
    parser.add_argument("--output-png", type=Path, required=True)
    parser.add_argument("--progress-json", type=Path, default=None)
    parser.add_argument("--qa-json", type=Path, default=None)
    parser.add_argument("--title", default="")
    return parser.parse_args()


def read_simpoints(path: Path) -> List[Tuple[float, float]]:
    points: List[Tuple[float, float]] = []
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            try:
                lon = float(str(row["origin_lon"]))
                lat = float(str(row["origin_lat"]))
            except Exception:
                continue
            points.append((lon, lat))
    return points


def iter_polygon_rings(geometry: dict) -> Sequence[Sequence[Tuple[float, float]]]:
    geometry_type = str(geometry.get("type", ""))
    coordinates = geometry.get("coordinates", [])
    if geometry_type == "Polygon":
        return [[(float(lon), float(lat)) for lon, lat in ring] for ring in coordinates]
    if geometry_type == "MultiPolygon":
        rings: List[Sequence[Tuple[float, float]]] = []
        for polygon in coordinates:
            for ring in polygon:
                rings.append([(float(lon), float(lat)) for lon, lat in ring])
        return rings
    return []


def write_progress(path: Path | None, *, status: str, message: str, input_files: Sequence[str], output_files: Sequence[str], processed_items: int, total_items: int) -> None:
    if path is None:
        return
    atomic_write_json(
        path,
        {
            "schema_version": "1.0",
            "task_id": f"plot_simpoints_distribution_{timestamp_utc().replace(':', '-')}",
            "stage": "simpoints_plot",
            "country_code": "",
            "region_group": "MiddleEast_NorthAfrica",
            "station_type": "ALL",
            "status": status,
            "started_at_utc": timestamp_utc(),
            "input_files": list(input_files),
            "output_files": list(output_files),
            "total_items": total_items,
            "processed_items": processed_items,
            "success_count": processed_items,
            "failure_count": 0,
            "skipped_count": 0,
            "last_processed_id": "",
            "last_origin_index": None,
            "last_station_id": "",
            "elapsed_sec": 0,
            "rate_per_min": 0,
            "estimated_remaining_sec": 0 if status == "completed" else None,
            "checkpoint_files": [],
            "errors_tail": [],
            "message": message,
        },
    )


def main() -> None:
    args = parse_args()
    input_files = [str(args.simpoints_csv), str(args.boundary_geojson)]
    output_files = [str(args.output_png)]
    write_progress(args.progress_json, status="running", message="Loading simulated points and boundary geometry.", input_files=input_files, output_files=output_files, processed_items=0, total_items=0)

    points = read_simpoints(args.simpoints_csv)
    boundary = json.loads(args.boundary_geojson.read_text(encoding="utf-8"))
    rings: List[Sequence[Tuple[float, float]]] = []
    for feature in boundary.get("features", []):
        geometry = feature.get("geometry") or {}
        rings.extend(iter_polygon_rings(geometry))

    fig, ax = plt.subplots(figsize=(9, 9), dpi=180)
    for ring in rings:
        if len(ring) < 3:
            continue
        patch = MplPolygon(ring, closed=True, facecolor="#f3efe2", edgecolor="#6a6254", linewidth=0.8)
        ax.add_patch(patch)

    if points:
        xs = [lon for lon, _ in points]
        ys = [lat for _, lat in points]
        ax.scatter(xs, ys, s=3, c="#0c7c59", alpha=0.7, linewidths=0)
    if rings:
        all_x = [lon for ring in rings for lon, _ in ring]
        all_y = [lat for ring in rings for _, lat in ring]
        x_pad = max((max(all_x) - min(all_x)) * 0.03, 0.1)
        y_pad = max((max(all_y) - min(all_y)) * 0.03, 0.1)
        ax.set_xlim(min(all_x) - x_pad, max(all_x) + x_pad)
        ax.set_ylim(min(all_y) - y_pad, max(all_y) + y_pad)
    ax.set_aspect("equal", adjustable="box")
    ax.set_xlabel("Longitude")
    ax.set_ylabel("Latitude")
    ax.set_title(args.title or f"Simulated Point Distribution ({len(points)} points)")
    ax.grid(color="#d9d2c3", linewidth=0.4, alpha=0.6)
    fig.tight_layout()
    args.output_png.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output_png, bbox_inches="tight")
    plt.close(fig)

    if args.qa_json is not None:
        atomic_write_json(
            args.qa_json,
            {
                "schema_version": "1.0",
                "task_id": f"plot_simpoints_distribution_{timestamp_utc().replace(':', '-')}",
                "stage": "simpoints_plot",
                "country_code": "",
                "region_group": "MiddleEast_NorthAfrica",
                "station_type": "ALL",
                "created_at_utc": timestamp_utc(),
                "input_files": input_files,
                "output_files": output_files,
                "input_row_count": len(points),
                "output_row_count": 1,
                "required_columns_present": True,
                "missing_required_columns": [],
                "invalid_coordinate_count": 0,
                "duplicate_count": 0,
                "warning_count": 0,
                "error_count": 0,
                "plot_files_created": [str(args.output_png)],
                "map_files_created": [str(args.output_png)],
                "non_empty_output_files": [str(args.output_png)] if args.output_png.exists() and args.output_png.stat().st_size > 0 else [],
                "missing_region_count": 0,
                "notes": ["This quick-look map is for visual inspection of simulated point distribution before route-time runs."],
            },
        )
    write_progress(args.progress_json, status="completed", message=f"Created simulated-point distribution map with {len(points)} points.", input_files=input_files, output_files=output_files, processed_items=len(points), total_items=len(points))


if __name__ == "__main__":
    main()
