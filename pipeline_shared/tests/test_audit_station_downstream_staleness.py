from __future__ import annotations

from pipeline_shared.audit_station_downstream_staleness import (
    classify_staleness,
)


def test_classify_staleness_distinguishes_absent_and_older_downstream() -> None:
    assert classify_staleness(10.0, [])[0] == "not_built"
    assert classify_staleness(10.0, [5.0, 9.0])[0] == "stale_station_newer"
    assert (
        classify_staleness(10.0, [11.0])[0]
        == "present_requires_hash_validation"
    )
    assert classify_staleness(None, [11.0])[0] == "station_table_missing"
