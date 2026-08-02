from __future__ import annotations

import pandas as pd
from shapely.geometry import MultiPolygon, Polygon
from shapely.prepared import prep

from pipeline_shared.plot_mena_updated_visuals import (
    assign_points_to_regions,
    generalize_cartographic_geometry,
    project_features,
)


def feature(code: str, polygon: Polygon):
    return {
        "country_code": "TST",
        "region_code": code,
        "geometry": polygon,
        "prepared": prep(polygon),
        "bounds": polygon.bounds,
    }


def test_strtree_assignment_and_nearest_fallback_are_deterministic():
    features = [
        feature("A", Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])),
        feature("B", Polygon([(2, 0), (3, 0), (3, 1), (2, 1)])),
    ]
    points = pd.DataFrame({"lon": [0.5, 2.5, 1.8], "lat": [0.5, 0.5, 0.5]})
    assigned, fallback_count = assign_points_to_regions(points, features, "lon", "lat")
    assert assigned.tolist() == [("TST", "A"), ("TST", "B"), ("TST", "B")]
    assert fallback_count == 1


def test_strtree_assignment_retains_invalid_coordinate_as_unassigned():
    features = [feature("A", Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]))]
    points = pd.DataFrame({"lon": [float("nan")], "lat": [0.5]})
    assigned, fallback_count = assign_points_to_regions(points, features, "lon", "lat")
    assert assigned.tolist() == [None]
    assert fallback_count == 0


def test_existing_region_alias_avoids_spatial_fallback():
    polygon = Polygon([(-80, 44), (-57, 44), (-57, 63), (-80, 63)])
    existing_feature = feature("long-native-id", polygon)
    existing_feature["region_name"] = "Quebec"
    existing_feature["region_aliases"] = ["long-native-id", "Quebec", "CA-QC", "QC"]
    points = pd.DataFrame(
        {"lon": [-73.5], "lat": [45.5], "region_level_1": ["QC"]}
    )

    assigned, fallback_count = assign_points_to_regions(
        points,
        [existing_feature],
        "lon",
        "lat",
        region_value_cols=("region_level_1",),
    )

    assert assigned.tolist() == [("TST", "long-native-id")]
    assert fallback_count == 0


def test_cartographic_generalization_omits_only_sub_tolerance_fragments():
    large = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])
    tiny = Polygon([(2, 0), (2.001, 0), (2.001, 0.001), (2, 0.001)])

    generalized = generalize_cartographic_geometry(
        MultiPolygon([large, tiny]), tolerance=0.01
    )

    assert generalized.geom_type == "MultiPolygon"
    assert len(generalized.geoms) == 1
    assert generalized.geoms[0].area > 0.9


def test_wide_country_uses_global_metric_projection_instead_of_one_utm_zone():
    wide = feature(
        "WIDE",
        Polygon([(-20, 40), (20, 40), (20, 60), (-20, 60)]),
    )

    projected, _transformer, crs = project_features([wide])

    assert crs == "EPSG:8857"
    assert projected[0]["geometry"].is_valid
