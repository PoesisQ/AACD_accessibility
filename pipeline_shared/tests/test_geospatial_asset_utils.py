from __future__ import annotations

from pathlib import Path

from pipeline_shared.geospatial_asset_utils import scope_rows


def test_scope_rows_accepts_station_acquisition_aliases(tmp_path: Path) -> None:
    manifest = tmp_path / "task_manifest.csv"
    manifest.write_text(
        "country_iso3,facility_type\nAUS,ptr\nNZL,EV\n",
        encoding="utf-8",
    )

    rows = scope_rows(manifest)

    assert [(row["country_code"], row["station_type"]) for row in rows] == [
        ("AUS", "PTR"),
        ("NZL", "EV"),
    ]
