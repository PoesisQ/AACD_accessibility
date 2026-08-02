from pathlib import Path

from pipeline_shared.cambodia_totalenergies_pdf_acquisition import (
    parse_rows,
)


def test_official_totalenergies_pdf_has_50_station_rows() -> None:
    path = Path(
        "Southeast_Asia/Sources/"
        "Cambodia_TotalEnergies_station_location_list.pdf"
    )
    rows = parse_rows(path, "test")
    assert len(rows) == 50
    assert rows[0]["station_name"] == "TOTAL Avenue de France"
    assert rows[-1]["source_record_id"] == "50"
