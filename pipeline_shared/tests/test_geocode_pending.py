from __future__ import annotations

import csv
from pathlib import Path

from pipeline_shared.latin_america_geocode_pending import historical_fanout_rows


def test_historical_fanout_respects_source_exclusions(tmp_path: Path) -> None:
    backup = tmp_path / "geocode_fanout.backup_2026.csv"
    fields = [
        "candidate_id",
        "country_code",
        "station_type",
        "source_name",
        "source_record_id",
        "station_id",
    ]
    with backup.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerow(
            {
                "candidate_id": "old-excluded",
                "country_code": "NZL",
                "station_type": "PTR",
                "source_name": "nz_gas_station_sites",
                "source_record_id": "1",
                "station_id": "1",
            }
        )
        writer.writerow(
            {
                "candidate_id": "old-valid",
                "country_code": "NZL",
                "station_type": "EV",
                "source_name": "nz_eeca_public_ev_chargers",
                "source_record_id": "2",
                "station_id": "2",
            }
        )

    rows = historical_fanout_rows(
        tmp_path, [], excluded_sources=["nz_gas_station_sites"]
    )

    assert [row["candidate_id"] for row in rows] == ["old-valid"]
