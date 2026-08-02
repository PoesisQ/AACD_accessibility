from pipeline_shared.audit_mena_adm0_station_rows import distance_band, parse_point


def test_distance_bands_cover_near_and_gross_outside_rows() -> None:
    assert distance_band(0.0) == "le_0_005_deg"
    assert distance_band(0.005) == "le_0_005_deg"
    assert distance_band(0.02) == "gt_0_005_le_0_02_deg"
    assert distance_band(0.5) == "gt_0_15_le_0_5_deg"
    assert distance_band(0.50001) == "gt_0_5_deg"


def test_parse_point_rejects_bad_coordinates() -> None:
    assert parse_point({"station_lon": "120", "station_lat": "30"}) is not None
    assert parse_point({"station_lon": "x", "station_lat": "30"}) is None
    assert parse_point({"station_lon": "181", "station_lat": "30"}) is None
