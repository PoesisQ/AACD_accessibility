from __future__ import annotations

from pipeline_shared.refresh_source_readiness_from_evidence import (
    first_value,
    normalized_source_id,
)


def test_normalized_source_id_maps_legacy_fsq_alias() -> None:
    assert normalized_source_id("fsq_os_places") == "fsq_os_iceberg"
    assert normalized_source_id("openchargemap") == "openchargemap"


def test_first_value_supports_readiness_schema_variants() -> None:
    row = {
        "probe_status": "",
        "attempt_state": "blocked",
        "probe_or_run_status": "",
    }
    assert (
        first_value(
            row, "probe_or_run_status", "probe_status", "attempt_state"
        )
        == "blocked"
    )
