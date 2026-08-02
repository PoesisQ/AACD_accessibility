import json
from pathlib import Path

import pytest

from pipeline_shared import repair_osm_zero_manifests as repair


def write_manifest(
    path: Path,
    *,
    iso3: str,
    station_type: str,
    accepted: int,
    raw_count: int = 10,
    rejected: int = 1,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw_path = "Region/MapData/OSM/example-latest.osm.pbf"
    path.write_text(
        json.dumps(
            {
                "source_id": "osm_geofabrik",
                "country_iso3": iso3,
                "facility_type": station_type,
                "raw_files": [raw_path],
                "raw_sha256": {raw_path: "a" * 64},
                "record_count_raw": raw_count,
                "rejected_coordinate_rows": rejected,
                "accepted_coordinate_rows": accepted,
            }
        ),
        encoding="utf-8",
    )


def test_interrupted_run_manifests_recover_country_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(repair, "REPO_ROOT", tmp_path)
    run = (
        tmp_path
        / "Region"
        / "StationAcquisition"
        / "runs"
        / "osm_interrupted"
    )
    ptr = run / "AAA" / "PTR" / "osm_geofabrik" / "source_manifest.json"
    ev = run / "AAA" / "EV" / "osm_geofabrik" / "source_manifest.json"
    write_manifest(ptr, iso3="AAA", station_type="PTR", accepted=7)
    write_manifest(ev, iso3="AAA", station_type="EV", accepted=2)

    rows = repair.successful_country_rows("Region")

    selected_run, evidence_path, row = rows["AAA"]
    assert selected_run == run
    assert evidence_path in {ptr, ev}
    assert row["ptr_rows"] == "7"
    assert row["ev_rows"] == "2"
    assert row["cng_rows"] == "0"
    assert row["hyd_rows"] == "0"


def test_interrupted_run_rejects_inconsistent_manifest_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(repair, "REPO_ROOT", tmp_path)
    run = (
        tmp_path
        / "Region"
        / "StationAcquisition"
        / "runs"
        / "osm_interrupted"
    )
    write_manifest(
        run / "AAA" / "PTR" / "osm_geofabrik" / "source_manifest.json",
        iso3="AAA",
        station_type="PTR",
        accepted=7,
        raw_count=10,
    )
    write_manifest(
        run / "AAA" / "EV" / "osm_geofabrik" / "source_manifest.json",
        iso3="AAA",
        station_type="EV",
        accepted=2,
        raw_count=11,
    )

    with pytest.raises(ValueError, match="disagree"):
        repair.successful_country_rows("Region")
