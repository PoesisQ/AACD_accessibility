from __future__ import annotations

from pipeline_shared.redact_secret_query_params import redact_file


def test_redact_file_replaces_query_secret_without_touching_mapkey(
    tmp_path,
) -> None:
    path = tmp_path / "stations.csv"
    path.write_bytes(
        b"https://example.test/?key=secret&lang=en\n"
        b"https://example.test/?mapkey=public\n"
    )
    assert redact_file(path) == 1
    assert path.read_bytes() == (
        b"https://example.test/?key=REDACTED&lang=en\n"
        b"https://example.test/?mapkey=public\n"
    )
    assert redact_file(path) == 0
