from __future__ import annotations

from pipeline_shared.prepare_station_acquisition_delivery import (
    SECRET_PATTERNS,
    secret_pattern_indexes,
)


def test_delivery_secret_patterns_detect_key_query_and_private_key() -> None:
    assert any(pattern.search(b"https://example.test/?api_key=secret") for pattern in SECRET_PATTERNS)
    assert any(
        pattern.search(b"-----BEGIN PRIVATE KEY-----")
        for pattern in SECRET_PATTERNS
    )
    assert not any(
        pattern.search(b"auth_mode,api_key_header") for pattern in SECRET_PATTERNS
    )
    assert not any(
        pattern.search(b"https://example.test/?mapkey=public-map-id")
        for pattern in SECRET_PATTERNS
    )
    assert not any(
        pattern.search(b"https://example.test/?key=REDACTED")
        for pattern in SECRET_PATTERNS
    )


def test_streaming_secret_scan_detects_query_key(tmp_path) -> None:
    path = tmp_path / "evidence.csv"
    path.write_bytes(
        b"x" * (4 * 1024 * 1024 - 10)
        + b"https://example.test/?api_key=secret"
    )
    assert secret_pattern_indexes(path)
