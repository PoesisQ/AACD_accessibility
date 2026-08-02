from pipeline_shared.vietnam_petrolimex_acquisition import (
    normalize_records,
    parse_position,
    station_address,
)


def test_petrolimex_lat_lon_order_is_standardized() -> None:
    assert parse_position("10.718454, 107.000421") == (107.000421, 10.718454)


def test_petrolimex_record_normalization() -> None:
    record = {
        "ID": "abc",
        "Title": "PETROLIMEX - CỬA HÀNG 1",
        "GPSLocation": "10.7, 107.0",
        "Address": "Số 1",
        "Province": "Đồng Nai",
        "LastModified": "2025-07-27T18:15:52.721Z",
    }
    assert station_address(record).endswith("Việt Nam")
    row = normalize_records([record], "test", "run/parsed.csv")[0]
    assert row["station_lon"] == 107.0
    assert row["station_lat"] == 10.7
    assert row["source_name"] == "vnm_petrolimex"
