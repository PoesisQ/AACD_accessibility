from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from shapely.geometry import box

from pipeline_shared.analyze_routecal_time import (
    assign_regions,
    project_boundary_features,
    save_metric_map,
    save_pdf_plot,
)
from pipeline_shared.plot_mena_updated_visuals import plot_regional_mean_map


def test_distribution_plot_preserves_zero_success_task(tmp_path: Path) -> None:
    success = pd.DataFrame(columns=["driving_time_min"])
    png, pdf = save_pdf_plot(
        success,
        "TST PTR",
        tmp_path,
        total_final_rows=1000,
    )
    assert png.is_file() and png.stat().st_size > 0
    assert pdf.is_file() and pdf.stat().st_size > 0


def test_distribution_plot_handles_constant_times(tmp_path: Path) -> None:
    success = pd.DataFrame({"driving_time_min": [5.0, 5.0, 5.0]})
    png, pdf = save_pdf_plot(
        success,
        "TST EV",
        tmp_path,
        total_final_rows=3,
    )
    assert png.is_file() and png.stat().st_size > 0
    assert pdf.is_file() and pdf.stat().st_size > 0


def test_mean_map_renders_all_missing_when_no_route_succeeds(tmp_path: Path) -> None:
    geometry = box(100.0, 10.0, 101.0, 11.0)
    features = [
        {
            "region_code": "TST-1",
            "region_name": "Test Region",
            "region_name_eng": "Test Region",
            "geometry": geometry,
            "bounds": geometry.bounds,
        }
    ]
    result = save_metric_map(
        boundary_features=features,
        region_df=pd.DataFrame(),
        metric_key="mean_drive_min",
        spec={
            "title": "Mean Driving Time",
            "subtitle": "Average driving time by Administrative Region",
            "cmap": plt.get_cmap("RdYlGn_r"),
            "file": "region_map_mean_drive_time",
        },
        dataset_label="TST PTR",
        country_name="Testland",
        output_dir=tmp_path,
        success_df=pd.DataFrame(columns=["origin_lon", "origin_lat", "driving_time_min"]),
    )
    assert result["png"].is_file() and result["png"].stat().st_size > 0
    assert result["pdf"].is_file() and result["pdf"].stat().st_size > 0
    assert result["vmin"] is None
    assert result["clip_vmax"] is None
    assert result["color_normalization"] == "no_successful_routes_all_regions_missing"


def test_regional_mean_map_renders_without_successes(tmp_path: Path) -> None:
    geometry = box(100.0, 10.0, 101.0, 11.0)
    features = [
        {
            "country_code": "TST",
            "region_code": "TST-1",
            "region_name": "Test Region",
            "geometry": geometry,
            "bounds": geometry.bounds,
        }
    ]
    point_df = pd.DataFrame(
        {
            "station_type": ["PTR"],
            "query_status": ["ROUTE_ERROR: ZERO_RESULTS"],
            "driving_time_min": [None],
            "origin_lon": [100.5],
            "origin_lat": [10.5],
        }
    )
    result = plot_regional_mean_map(
        features=features,
        point_df=point_df,
        station_type="PTR",
        output_path=tmp_path / "regional_admin_mean_drive_time_ptr.png",
        title="Test Administrative Region Mean Driving Time",
        projection_crs="EPSG:8857",
    )
    assert Path(result["output_file"]).name == "regional_admin_mean_drive_time_ptr.png"
    assert (tmp_path / "regional_admin_mean_drive_time_ptr.png").stat().st_size > 0
    assert result["successful_points"] == 0
    assert result["vmin"] is None
    assert result["vmax"] is None
    assert result["color_normalization"] == "no_successful_routes_all_units_missing"


def test_time_analysis_region_assignment_is_vectorized_and_auditable() -> None:
    features = []
    for code, geometry in (
        ("A", box(0, 0, 1, 1)),
        ("B", box(2, 0, 3, 1)),
    ):
        features.append(
            {
                "region_code": code,
                "region_name": code,
                "region_name_eng": code,
                "geometry": geometry,
                "bounds": geometry.bounds,
            }
        )
    origins = pd.DataFrame(
        {
            "origin_index": [0, 1, 2],
            "origin_lon": [0.5, 2.5, 1.8],
            "origin_lat": [0.5, 0.5, 0.5],
        }
    )

    assigned, fallback_count = assign_regions(origins, features)

    assert assigned["origin_region_code"].tolist() == ["A", "B", "B"]
    assert assigned["origin_region_assignment_method"].tolist() == [
        "within",
        "within",
        "nearest_fallback",
    ]
    assert fallback_count == 1


def test_time_analysis_wide_country_does_not_use_one_utm_zone() -> None:
    geometry = box(-20, 40, 20, 60)
    features = [
        {
            "region_code": "WIDE",
            "region_name": "Wide",
            "region_name_eng": "Wide",
            "geometry": geometry,
            "plot_geometry": geometry,
            "bounds": geometry.bounds,
        }
    ]

    projected, _transformer, crs = project_boundary_features(features)

    assert crs == "EPSG:8857"
    assert projected[0]["geometry"].is_valid
