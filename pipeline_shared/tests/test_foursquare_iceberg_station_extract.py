from pipeline_shared.foursquare_iceberg_station_extract import (
    obvious_country_text_conflict,
)


def test_prk_rejects_explicit_india_locality_conflict() -> None:
    raw = {
        "country": "KP",
        "address": "KP",
        "locality": "Pune, Mahārāshtra, India",
    }
    assert obvious_country_text_conflict("PRK", raw)
    assert not obvious_country_text_conflict("IND", raw)
