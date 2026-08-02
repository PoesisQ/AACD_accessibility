from __future__ import annotations

import json
from pathlib import Path

from pipeline_shared.finalize_station_source_evidence import (
    documented_adm0_exception,
    provider_metadata,
    station_type_indices,
    station_identity_source_tokens,
)


def test_provider_metadata_excludes_coordinate_enrichers(
    tmp_path: Path,
) -> None:
    path = tmp_path / "provider_map.json"
    path.write_text(
        json.dumps(
            {
                "station_source_mappings": {
                    "Official directory": {
                        "url": "https://example.test/stations",
                        "source_name_tokens": ["official_directory"],
                    }
                },
                "non_station_coordinate_enrichers": [
                    "google_geocode",
                    "google_places_text_search",
                ],
            }
        ),
        encoding="utf-8",
    )

    labels, providers, enrichers = provider_metadata(path)

    assert labels == {"official_directory": "Official directory"}
    assert set(providers) == {"Official directory"}
    assert enrichers == {
        "google_geocode",
        "google_places_text_search",
    }
    assert station_identity_source_tokens(
        "official_directory;google_geocode", enrichers
    ) == ("official_directory",)


def test_station_type_indices_supports_legacy_and_canonical_headers() -> None:
    assert station_type_indices(
        ["English", "中文", "ISO3", "PTR", "EV", "CNG", "HYD"]
    ) == {"PTR": 3, "EV": 4, "CNG": 5, "HYD": 6}
    assert station_type_indices(
        ["English", "中文", "建议 ISO3", "电", "油", "气", "氢"]
    ) == {"PTR": 4, "EV": 3, "CNG": 5, "HYD": 6}


def test_documented_adm0_exception_is_bounded_and_explicit() -> None:
    assert documented_adm0_exception(
        {
            "source_attributes_json": json.dumps(
                {
                    "_boundary_exception": {
                        "method": "preferred_adm0_near_coast_or_island_buffer",
                        "maximum_distance_degrees": 0.15,
                        "observed_distance_degrees": 0.01,
                    }
                }
            )
        }
    )
    assert not documented_adm0_exception(
        {
            "source_attributes_json": json.dumps(
                {
                    "_boundary_exception": {
                        "method": "preferred_adm0_near_coast_or_island_buffer",
                        "maximum_distance_degrees": 0.15,
                        "observed_distance_degrees": 0.2,
                    }
                }
            )
        }
    )


def test_documented_mena_uae_exception_accepts_only_bounded_distance() -> None:
    row = {
        "source_attributes_json": json.dumps(
            {
                "adm0_boundary_exception_distance_degrees": 0.079,
                "adm0_boundary_exception_reason": "documented old coastline",
                "adm0_boundary_exception_policy": "mena_non_osm_are_le_0.08",
            }
        )
    }
    assert documented_adm0_exception(row)
    row["source_attributes_json"] = json.dumps(
        {
            "adm0_boundary_exception_distance_degrees": 0.081,
            "adm0_boundary_exception_reason": "documented old coastline",
            "adm0_boundary_exception_policy": "mena_non_osm_are_le_0.08",
        }
    )
    assert not documented_adm0_exception(row)


def test_documented_gridserve_exception_is_source_path_and_metre_bounded() -> None:
    payload = {
        "reason": "GBR_GRIDSERVE_NEAR_COAST_SIMPLIFIED_ADM0",
        "maximum_distance_m": 1000,
        "observed_distance_m": 787.355,
        "boundary_path": (
            "Non_EU_European_countries/GBR/MapData/Basemap/"
            "geoboundaries_gbopen_gbr_adm0.geojson"
        ),
    }
    row = {"source_attributes_json": json.dumps({"boundary_exception": payload})}
    assert documented_adm0_exception(row)
    payload["observed_distance_m"] = 1000.1
    row["source_attributes_json"] = json.dumps({"boundary_exception": payload})
    assert not documented_adm0_exception(row)
