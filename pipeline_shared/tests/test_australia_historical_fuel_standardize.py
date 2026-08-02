from pathlib import Path

import pandas as pd

from pipeline_shared.australia_historical_fuel_standardize import (
    nsw_rows,
    nt_rows,
)


def test_nsw_rows_deduplicate_price_history_to_station_identity() -> None:
    frame = pd.DataFrame(
        [
            {
                "ServiceStationName": "Example Fuel",
                "Address": "1 Main St",
                "Suburb": "Sydney",
                "Postcode": 2000,
                "Brand": "Example",
            },
            {
                "ServiceStationName": "Example Fuel",
                "Address": "1 Main St",
                "Suburb": "Sydney",
                "Postcode": 2000,
                "Brand": "Example",
            },
        ]
    )
    rows = nsw_rows(frame, "run", Path("raw.xlsx"))
    assert len(rows) == 1
    assert rows[0]["station_address"] == "1 Main St, Sydney, NSW 2000, Australia"
    assert rows[0]["station_lon"] == ""


def test_nt_rows_deduplicate_daily_prices_to_coordinate_identity() -> None:
    frame = pd.DataFrame(
        [
            {
                "Brand Name": "Puma",
                "Region Name": "Darwin",
                "Suburb": "Darwin",
                "Postcode": 800,
                "Lat": -12.46,
                "Long": 130.84,
            },
            {
                "Brand Name": "Puma",
                "Region Name": "Darwin",
                "Suburb": "Darwin",
                "Postcode": 800,
                "Lat": -12.46,
                "Long": 130.84,
            },
        ]
    )
    rows = nt_rows(frame, "run", Path("raw.xlsx"))
    assert len(rows) == 1
    assert rows[0]["station_lon"] == 130.84
    assert rows[0]["station_lat"] == -12.46
    assert rows[0]["station_address"] == "Darwin, NT 0800, Australia"
