from pipeline_shared.canada_legacy_station_normalize import source_spec


def test_source_spec_preserves_upstream_source_after_google_resolution() -> None:
    spec = source_spec(
        "Manitoba Petroleum Storage Permits (2026-07-02) "
        "+ Google Places Text Search (trusted_source_address_resolution)"
    )
    assert spec is not None
    assert spec[0] == "can_manitoba_petroleum_permits"


def test_source_spec_does_not_guess_unknown_source() -> None:
    assert source_spec("unmapped source") is None
