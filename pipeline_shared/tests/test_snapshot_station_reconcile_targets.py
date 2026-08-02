from __future__ import annotations

import csv
from pathlib import Path

import pipeline_shared.snapshot_station_reconcile_targets as snapshot


def _write_csv(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def test_task_scope_is_driven_by_exact_manifest_and_deduplicated(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(snapshot, "REPO_ROOT", tmp_path)
    _write_csv(
        tmp_path / "Fixture" / "StationAcquisition" / "config" / "task_manifest.csv",
        [
            {"country_iso3": "AAA", "facility_type": "PTR"},
            {"country_iso3": "AAA", "facility_type": "PTR"},
            {"country_iso3": "BBB", "facility_type": "EV"},
        ],
    )

    assert snapshot.task_scope(["Fixture"]) == [
        ("Fixture", "AAA", "PTR"),
        ("Fixture", "BBB", "EV"),
    ]


def test_snapshot_row_records_hash_and_csv_data_rows(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(snapshot, "REPO_ROOT", tmp_path)
    target = tmp_path / "Fixture" / "AAA" / "PTR" / "Stations" / "table.csv"
    _write_csv(target, [{"station_id": "1"}, {"station_id": "2"}])

    row = snapshot.snapshot_row("Fixture", "AAA", "PTR", "merged", target)

    assert row["exists"] == "true"
    assert row["row_count"] == 2
    assert len(row["sha256"]) == 64
    assert row["path"] == "Fixture/AAA/PTR/Stations/table.csv"


def test_csv_row_count_accepts_large_audit_fields(tmp_path: Path) -> None:
    target = tmp_path / "large_components.csv"
    _write_csv(target, [{"component_station_ids": "x" * 200_000}])

    assert snapshot.csv_row_count(target) == 1


def test_target_paths_match_reconcile_outputs(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(snapshot, "REPO_ROOT", tmp_path)

    roles = dict(snapshot.target_paths("Fixture", "AAA", "EV"))

    assert set(roles) == {
        "merged_station_table",
        "dedup_summary",
        "dedup_components",
        "location_manifest",
        "station_qa",
    }
    assert roles["merged_station_table"].name == "stations_aaa_ev_standardized.csv"
    assert roles["station_qa"].name == "stations_aaa_ev.qa.json"
