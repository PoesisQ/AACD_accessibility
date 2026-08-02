import json

from pipeline_shared.station_acquisition.adapters import DirectFileAdapter
from pipeline_shared.station_acquisition.normalizers import normalize_generic_rows


def test_serbian_arcgis_field_aliases_are_preserved() -> None:
    rows = [
        {
            "OBJECTID": 42,
            "Naziv": "Test station",
            "Adresa": "Glavna 1",
            "Grad": "Novi Sad",
            "Opstina": "Novi Sad",
            "_longitude": 19.8335,
            "_latitude": 45.2671,
        }
    ]

    output = normalize_generic_rows(
        rows,
        run_id="test",
        country_name="Serbia",
        iso3="SRB",
        facility_type="PTR",
        source_id="srb_mre_fuel_arcgis",
        source_table="",
        source_url="https://example.test/MapServer/0",
    )

    assert len(output) == 1
    assert output[0]["station_name"] == "Test station"
    assert output[0]["station_address"] == "Glavna 1, Novi Sad"
    assert output[0]["station_lon"] == 19.8335
    assert output[0]["station_lat"] == 45.2671
    assert output[0]["source_record_id"] == "42"


def test_romanian_station_list_and_field_aliases(tmp_path) -> None:
    source_path = tmp_path / "stations.json"
    source_path.write_text(
        json.dumps(
            {
                "status": "ok",
                "statii": [
                    {
                        "id": "ro-1",
                        "nume": "Stația Test",
                        "adresa": "Strada 1",
                        "localitate": "Cluj-Napoca",
                        "judet": "CLUJ",
                        "lat": 46.77,
                        "lon": 23.59,
                    }
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    rows, table_qa = DirectFileAdapter.read_table(source_path)
    output = normalize_generic_rows(
        rows,
        run_id="test",
        country_name="Romania",
        iso3="ROU",
        facility_type="PTR",
        source_id="rou_pretcarburant_public_sample",
        source_table="",
        source_url="https://example.test/api/v1/statii",
    )

    assert table_qa["row_path"] == "$.statii"
    assert len(output) == 1
    assert output[0]["station_name"] == "Stația Test"
    assert output[0]["station_address"] == "Strada 1, Cluj-Napoca, CLUJ"
    assert output[0]["station_lon"] == 23.59
    assert output[0]["station_lat"] == 46.77
