import hashlib
import inspect
from pathlib import Path

import pytest

import pipeline_shared.osm_geofabrik_station_extract as osm_extract
from pipeline_shared.audit_geofabrik_config_urls import configured_rows
from pipeline_shared.osm_geofabrik_station_extract import (
    classify,
    load_countries,
    refresh_heartbeat_payload,
    sanitized_attributes,
    stream_download,
)


def test_classify_requires_explicit_cng_and_hydrogen_tags() -> None:
    assert classify({"amenity": "fuel"}) == ["PTR"]
    assert classify({"amenity": "fuel", "fuel:cng": "yes"}) == ["PTR", "CNG"]
    assert classify({"amenity": "fuel", "fuel:lpg": "yes"}) == ["PTR"]
    assert classify({"amenity": "fuel", "fuel:hydrogen": "yes"}) == [
        "PTR",
        "HYD",
    ]
    assert classify({"amenity": "charging_station"}) == ["EV"]


def test_osm_attributes_redact_secret_query_values() -> None:
    attributes = sanitized_attributes(
        {
            "contact:website": "https://example.test/?key=not-for-delivery&lang=en",
            "note": "api_key_header",
            "map": "https://example.test/?mapkey=public-map-id",
        }
    )
    assert attributes["contact:website"] == (
        "https://example.test/?key=REDACTED&lang=en"
    )
    assert attributes["note"] == "api_key_header"
    assert attributes["map"].endswith("mapkey=public-map-id")


def test_non_eu_uk_uses_complete_geofabrik_extract() -> None:
    config = Path(
        "Non_EU_European_countries/StationAcquisition/config/countries.yaml"
    )
    countries, _, region_group, _ = load_countries(
        config.resolve(), "test_run", ["GBR"]
    )
    assert region_group == "Non_EU_European_countries"
    assert len(countries) == 1
    assert countries[0]["source_urls"] == [
        "https://download.geofabrik.de/europe/united-kingdom-latest.osm.pbf"
    ]
    assert countries[0]["source_index_urls"] == [
        "https://download.geofabrik.de/europe/united-kingdom.html"
    ]


def test_non_eu_georgia_uses_current_geofabrik_region() -> None:
    config = Path(
        "Non_EU_European_countries/StationAcquisition/config/countries.yaml"
    )
    countries, _, _, _ = load_countries(
        config.resolve(), "test_run", ["GEO"]
    )
    assert countries[0]["source_urls"] == [
        "https://download.geofabrik.de/europe/georgia-latest.osm.pbf"
    ]
    assert countries[0]["source_index_urls"] == [
        "https://download.geofabrik.de/europe/georgia.html"
    ]


def test_non_eu_san_marino_uses_containing_italy_extract() -> None:
    config = Path(
        "Non_EU_European_countries/StationAcquisition/config/countries.yaml"
    )
    countries, _, _, _ = load_countries(
        config.resolve(), "test_run", ["SMR"]
    )
    assert countries[0]["source_urls"] == [
        "https://download.geofabrik.de/europe/italy/nord-est-latest.osm.pbf"
    ]
    assert countries[0]["source_index_urls"] == [
        "https://download.geofabrik.de/europe/italy/nord-est.html"
    ]


def test_geofabrik_preflight_expands_multiple_urls() -> None:
    rows = configured_rows(
        {
            "countries": [
                {
                    "iso3": "TST",
                    "source_urls": [
                        "https://example.test/one.osm.pbf",
                        "https://example.test/two.osm.pbf",
                    ],
                    "source_index_url": "https://example.test/index.html",
                }
            ]
        },
        ["TST"],
    )
    assert len(rows) == 2
    assert {row["source_index_url"] for row in rows} == {
        "https://example.test/index.html"
    }


def test_complete_part_is_promoted_after_publisher_md5_match(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(osm_extract, "REPO_ROOT", tmp_path)
    target = tmp_path / "EU" / "MapData" / "OSM" / "france.osm.pbf"
    target.parent.mkdir(parents=True)
    part = target.with_suffix(target.suffix + ".part")
    content = b"\x00\x00\x00\x0e\n\tOSMHeader" + b"x" * 128
    part.write_bytes(content)
    expected_md5 = hashlib.md5(content).hexdigest()

    class Response:
        def __init__(self, *, text: str = "") -> None:
            self.status_code = 200
            self.url = "https://download.example/france.osm.pbf"
            self.headers = {"content-length": str(len(content))}
            self.text = text

        def raise_for_status(self) -> None:
            return None

    class Client:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def head(self, url: str) -> Response:
            return Response()

        def get(self, url: str) -> Response:
            return Response(text=expected_md5 + "  france.osm.pbf\n")

    class Progress:
        def __init__(self) -> None:
            self.data = {"checkpoint_files": []}
            self.write_count = 0

        def write(self) -> None:
            self.write_count += 1

    monkeypatch.setattr(osm_extract.httpx, "Client", Client)
    progress = Progress()
    result, metadata = stream_download(
        "https://download.example/france.osm.pbf",
        target,
        progress,
        "FRA",
    )
    assert result == target
    assert target.read_bytes() == content
    assert not part.exists()
    assert metadata["checkpoint_recovery"] == "publisher_size_and_md5_match"
    assert metadata["publisher_md5"] == expected_md5
    assert progress.write_count >= 1


def test_large_pbf_header_probe_never_uses_whole_file_read() -> None:
    source = inspect.getsource(stream_download)
    assert ".read_bytes()" not in source
    assert "handle.read(256)" in source


def test_blocking_scan_heartbeat_refreshes_elapsed_rate_and_eta() -> None:
    payload = {
        "started_at_utc": "2026-07-29T09:00:00Z",
        "updated_at_utc": "2026-07-29T09:00:10Z",
        "total_items": 4,
        "processed_items": 1,
        "elapsed_sec": 10,
        "rate_per_min": 6,
        "estimated_remaining_sec": 30,
    }
    refreshed = refresh_heartbeat_payload(
        payload,
        iso3="FRA",
        scan_mode="two-pass",
        now_text="2026-07-29T09:02:00Z",
    )
    assert refreshed["updated_at_utc"] == "2026-07-29T09:02:00Z"
    assert refreshed["elapsed_sec"] == 120.0
    assert refreshed["rate_per_min"] == 0.5
    assert refreshed["estimated_remaining_sec"] == 360.0
    assert refreshed["message"] == (
        "FRA OSM PBF scan running in two-pass mode."
    )
