import gzip
import io
import json
from pathlib import Path

import pytest

from pipeline_shared.eu_public_official_sources import (
    iter_gzip_json_array,
    make_result,
)


def test_iter_gzip_json_array_streams_top_level_objects():
    expected = [
        {"id": "one", "name": "A" * (1024 * 1024 + 17)},
        {"id": "two", "coordinates": {"latitude": "52", "longitude": "5"}},
    ]
    payload = gzip.compress(json.dumps(expected).encode("utf-8"))

    actual = list(iter_gzip_json_array(io.BytesIO(payload)))

    assert actual == expected


def test_iter_gzip_json_array_rejects_non_array_payload():
    payload = gzip.compress(json.dumps({"data": []}).encode("utf-8"))

    try:
        list(iter_gzip_json_array(io.BytesIO(payload)))
    except ValueError as exc:
        assert "top-level JSON array" in str(exc)
    else:
        raise AssertionError("non-array payload should be rejected")


def test_make_result_rejects_duplicate_source_record_ids():
    with pytest.raises(ValueError, match="duplicates=1"):
        make_result(
            source_id="test_source",
            iso3="NLD",
            facility_type="EV",
            entry_url="https://example.invalid",
            boundary_path=Path("boundary.geojson"),
            raw_files=[],
            raw_rows=2,
            rows=[
                {"source_record_id": "NL:AAA:one"},
                {"source_record_id": "NL:AAA:one"},
            ],
            rejected={},
            source_updated_at="",
            notes=[],
            dry_run=True,
            overwrite=False,
        )
