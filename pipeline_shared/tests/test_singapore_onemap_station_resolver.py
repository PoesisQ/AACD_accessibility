from shapely.geometry import box

from pipeline_shared.singapore_onemap_station_resolver import (
    choose_result,
    residual_pending_rows,
    source_token,
    source_postcode,
)


def test_exact_postcode_result_is_accepted_inside_boundary() -> None:
    row = {
        "station_address": "219 Upper Bukit Timah Road S588186, Singapore",
        "source_attributes_json": '{"postcode":"588186"}',
    }
    payload = {
        "results": [
            {
                "SEARCHVAL": "SHELL BUKIT TIMAH HILL",
                "POSTAL": "588186",
                "LATITUDE": "1.3459",
                "LONGITUDE": "103.7721",
            }
        ]
    }
    assert source_postcode(row) == "588186"
    selected = choose_result(row, payload, box(103.5, 1.1, 104.1, 1.6))
    assert selected["_longitude"] == 103.7721


def test_wrong_postcode_is_rejected() -> None:
    row = {
        "station_address": "219 Upper Bukit Timah Road S588186, Singapore",
        "source_attributes_json": "{}",
    }
    payload = {
        "results": [
            {
                "POSTAL": "000000",
                "LATITUDE": "1.3459",
                "LONGITUDE": "103.7721",
            }
        ]
    }
    assert choose_result(row, payload, box(103.5, 1.1, 104.1, 1.6)) == {}


def test_source_token_requires_one_source() -> None:
    assert source_token([{"source_name": "sgp_spc"}]) == "sgp_spc"


def test_residual_pending_rows_keep_only_unresolved_and_clear_coordinates() -> None:
    rows = [
        {"station_id": "accepted", "station_lon": "103.8", "station_lat": "1.3"},
        {"station_id": "rejected", "station_lon": "103.9", "station_lat": "1.4"},
    ]
    residual = residual_pending_rows(
        rows,
        [{"status": "accepted"}, {"status": "rejected"}],
    )
    assert [row["station_id"] for row in residual] == ["rejected"]
    assert residual[0]["station_lon"] == ""
    assert residual[0]["station_lat"] == ""


def test_residual_pending_rows_is_empty_when_all_are_accepted() -> None:
    assert residual_pending_rows(
        [{"station_id": "accepted"}],
        [{"status": "accepted"}],
    ) == []
