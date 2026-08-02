import argparse
import csv
import hashlib
import io
import json
import tarfile
from pathlib import Path

import pytest

import pipeline_shared.overture_transport as transport


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def test_safe_rel_path_rejects_escape_and_absolute() -> None:
    with pytest.raises(ValueError):
        transport.safe_rel_path("../secret")
    with pytest.raises(ValueError):
        transport.safe_rel_path("/absolute")
    assert transport.safe_rel_path("EU/AUT/PTR/table.csv").as_posix() == (
        "EU/AUT/PTR/table.csv"
    )


def test_sha256_file_emits_bounded_hash_heartbeats(tmp_path: Path) -> None:
    path = tmp_path / "large.bin"
    content = b"a" * (2 * 1024 * 1024 + 1)
    path.write_bytes(content)
    pulses: list[str] = []
    digest = transport.sha256_file(
        path,
        heartbeat=lambda: pulses.append("pulse"),
        heartbeat_interval_sec=0,
    )
    assert digest == hashlib.sha256(content).hexdigest()
    assert len(pulses) >= 2


def test_build_inventory_validates_run_and_canonical_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transport, "REPO_ROOT", tmp_path)
    run = tmp_path / "EU" / "StationAcquisition" / "runs" / "run01"
    write_json(run / "acquisition.progress.json", {"status": "completed"})
    write_json(run / "acquisition.qa.json", {"error_count": 0})
    write_json(
        run / "manifest_audit.json", {"error_count": 0, "manifest_count": 1}
    )
    write_json(
        run / "AUT" / "PTR" / "overture_places" / "source_manifest.json",
        {"status": "completed"},
    )
    write_csv(
        run / "counts_by_country_source.csv",
        [
            {
                "country_iso3": "AUT",
                "facility_type": "PTR",
                "source_id": "overture_places",
                "status": "completed",
                "accepted_coordinate_rows": "1",
            }
        ],
    )
    canonical = (
        tmp_path
        / "EU"
        / "AUT"
        / "PTR"
        / "Stations"
        / "stations_aut_ptr_overture_places_standardized.csv"
    )
    write_csv(canonical, [{"station_id": "one"}])
    args = argparse.Namespace(
        transfer_id="transport01",
        region_run=["EU=run01"],
        output=Path("logs/inventory.json"),
        member_list=Path("logs/members.txt"),
        progress_json=Path("logs/progress.json"),
        qa_json=Path("logs/qa.json"),
        exec_plan_path=".agent/plans/active/example.md",
        source_mode="overture",
        overwrite=False,
    )
    assert transport.build_inventory(args) == 0
    inventory = json.loads((tmp_path / args.output).read_text())
    assert inventory["region_runs"][0]["accepted_coordinate_rows"] == 1
    assert inventory["region_runs"][0]["positive_task_count"] == 1
    assert any(
        item["path"].endswith(
            "stations_aut_ptr_overture_places_standardized.csv"
        )
        for item in inventory["files"]
    )


def test_build_osm_inventory_includes_deduplicated_raw_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transport, "REPO_ROOT", tmp_path)
    run = tmp_path / "EU" / "StationAcquisition" / "runs" / "osm01"
    write_json(run / "acquisition.progress.json", {"status": "completed"})
    write_json(run / "acquisition.qa.json", {"error_count": 0})
    write_json(
        run / "manifest_audit.json", {"error_count": 0, "manifest_count": 4}
    )
    write_csv(
        run / "counts_by_country_source.csv",
        [
            {
                "country_iso3": "AUT",
                "candidate_objects": "1",
                "rejected_objects": "0",
                "ptr_rows": "1",
                "ev_rows": "0",
                "cng_rows": "0",
                "hyd_rows": "0",
                "pbf_path": "EU/MapData/OSM/austria.osm.pbf",
                "error": "",
            }
        ],
    )
    raw = tmp_path / "EU" / "MapData" / "OSM" / "austria.osm.pbf"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(b"OSMHeader payload")
    raw_rel = "EU/MapData/OSM/austria.osm.pbf"
    raw_hash = transport.sha256_file(raw)
    for facility_type, accepted in (
        ("PTR", 1),
        ("EV", 0),
        ("CNG", 0),
        ("HYD", 0),
    ):
        write_json(
            run
            / "AUT"
            / facility_type
            / "osm_geofabrik"
            / "source_manifest.json",
            {
                "source_id": "osm_geofabrik",
                "country_iso3": "AUT",
                "facility_type": facility_type,
                "accepted_coordinate_rows": accepted,
                "raw_files": [raw_rel],
                "raw_sha256": {raw_rel: raw_hash},
                "resolved_download_urls": [
                    "https://download.example/austria.osm.pbf"
                ],
            },
        )
    canonical = (
        tmp_path
        / "EU"
        / "AUT"
        / "PTR"
        / "Stations"
        / "stations_aut_ptr_osm_geofabrik_standardized.csv"
    )
    write_csv(canonical, [{"station_id": "one"}])
    args = argparse.Namespace(
        transfer_id="osmtransport01",
        region_run=["EU=osm01"],
        output=Path("logs/osm.inventory.json"),
        member_list=Path("logs/osm.members.txt"),
        progress_json=Path("logs/osm.progress.json"),
        qa_json=Path("logs/osm.qa.json"),
        exec_plan_path=".agent/plans/active/example.md",
        source_mode="osm",
        allow_partial_run=False,
        overwrite=False,
    )
    assert transport.build_inventory(args) == 0
    inventory = json.loads((tmp_path / args.output).read_text())
    raw_members = [
        item for item in inventory["files"] if item["role"] == "source_raw"
    ]
    assert len(raw_members) == 1
    assert raw_members[0]["path"] == raw_rel
    assert raw_members[0]["source_url"].startswith("https://")
    assert inventory["region_runs"][0]["zero_task_count"] == 3


def test_import_archive_stages_validates_and_promotes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transport, "REPO_ROOT", tmp_path)
    rel = "EU/AUT/PTR/Stations/stations_aut_ptr_overture_places_standardized.csv"
    content = b"station_id\r\none\r\n"
    inventory = {
        "schema_version": "1.0",
        "files": [
            {
                "path": rel,
                "role": "canonical_table",
                "size": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }
        ],
    }
    inventory_path = tmp_path / "logs" / "inventory.json"
    write_json(inventory_path, inventory)
    archive = tmp_path / "logs" / "transport.tar.gz"
    with tarfile.open(archive, "w:gz") as handle:
        info = tarfile.TarInfo(rel)
        info.size = len(content)
        handle.addfile(info, io.BytesIO(content))
    args = argparse.Namespace(
        transfer_id="transport01",
        inventory=Path("logs/inventory.json"),
        archive=Path("logs/transport.tar.gz"),
        archive_sha256=transport.sha256_file(archive),
        run_dir=Path("logs/import01"),
        exec_plan_path=".agent/plans/active/example.md",
        resume_existing_hash=False,
        include_role=[],
    )
    assert transport.import_archive(args) == 0
    target = tmp_path / Path(*Path(rel).parts)
    assert target.read_bytes() == content
    qa = json.loads((tmp_path / args.run_dir / "import.qa.json").read_text())
    assert qa["promoted_file_count"] == 1
    assert qa["error_count"] == 0


def test_create_archive_matches_inventory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transport, "REPO_ROOT", tmp_path)
    rel = "EU/AUT/PTR/source.csv"
    source = tmp_path / Path(*Path(rel).parts)
    source.parent.mkdir(parents=True)
    source.write_bytes(b"payload")
    inventory_path = tmp_path / "logs" / "inventory.json"
    write_json(
        inventory_path,
        {
            "files": [
                {
                    "path": rel,
                    "role": "run_evidence",
                    "size": source.stat().st_size,
                    "sha256": transport.sha256_file(source),
                }
            ]
        },
    )
    args = argparse.Namespace(
        transfer_id="transport01",
        inventory=Path("logs/inventory.json"),
        archive=Path("logs/transport.tar.gz"),
        progress_json=Path("logs/archive.progress.json"),
        qa_json=Path("logs/archive.qa.json"),
        exec_plan_path=".agent/plans/active/example.md",
        compresslevel=1,
        include_role=[],
    )
    assert transport.create_archive(args) == 0
    archive = tmp_path / args.archive
    assert [item.name for item in transport.archive_members(archive)] == [rel]
    qa = json.loads((tmp_path / args.qa_json).read_text())
    assert qa["archive_sha256"] == transport.sha256_file(archive)


def test_import_archive_rejects_existing_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transport, "REPO_ROOT", tmp_path)
    rel = "EU/AUT/PTR/Stations/stations_aut_ptr_overture_places_standardized.csv"
    content = b"x"
    target = tmp_path / Path(*Path(rel).parts)
    target.parent.mkdir(parents=True)
    target.write_bytes(b"existing")
    inventory_path = tmp_path / "inventory.json"
    write_json(
        inventory_path,
        {
            "files": [
                {
                    "path": rel,
                    "role": "canonical_table",
                    "size": len(content),
                    "sha256": hashlib.sha256(content).hexdigest(),
                }
            ]
        },
    )
    archive = tmp_path / "transport.tar.gz"
    with tarfile.open(archive, "w:gz") as handle:
        info = tarfile.TarInfo(rel)
        info.size = len(content)
        handle.addfile(info, io.BytesIO(content))
    args = argparse.Namespace(
        transfer_id="transport01",
        inventory=Path("inventory.json"),
        archive=Path("transport.tar.gz"),
        archive_sha256=None,
        run_dir=Path("import01"),
        exec_plan_path=".agent/plans/active/example.md",
        resume_existing_hash=False,
        include_role=[],
    )
    with pytest.raises(FileExistsError):
        transport.import_archive(args)


def test_download_source_raws_validates_expected_hash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transport, "REPO_ROOT", tmp_path)
    content = b"\x00\x00\x00\x0e\n\tOSMHeader" + b"raw"
    rel = "EU/MapData/OSM/test.osm.pbf"
    inventory_path = tmp_path / "inventory.json"
    write_json(
        inventory_path,
        {
            "files": [
                {
                    "path": rel,
                    "role": "source_raw",
                    "source_url": "https://download.example/test.osm.pbf",
                    "size": len(content),
                    "sha256": hashlib.sha256(content).hexdigest(),
                }
            ]
        },
    )

    class Response:
        status_code = 200

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def raise_for_status(self) -> None:
            return None

        def iter_bytes(self, size: int):
            yield content

    class Client:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def stream(self, method: str, url: str, headers: dict) -> Response:
            return Response()

    monkeypatch.setattr(transport.httpx, "Client", Client)
    args = argparse.Namespace(
        transfer_id="raw01",
        inventory=Path("inventory.json"),
        run_dir=Path("raw_download01"),
        exec_plan_path=".agent/plans/active/example.md",
        max_attempts=2,
        source_path=[],
    )
    assert transport.download_source_raws(args) == 0
    target = tmp_path / Path(*Path(rel).parts)
    assert target.read_bytes() == content
    qa = json.loads(
        (tmp_path / args.run_dir / "raw_download.qa.json").read_text()
    )
    assert qa["downloaded_file_count"] == 1
    assert qa["error_count"] == 0


def test_download_source_raws_exact_subset_and_snapshot_size_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transport, "REPO_ROOT", tmp_path)
    content = b"\x00\x00\x00\x0e\n\tOSMHeader" + b"raw"
    selected_rel = "EU/MapData/OSM/selected.osm.pbf"
    omitted_rel = "EU/MapData/OSM/omitted.osm.pbf"
    inventory_path = tmp_path / "inventory.json"
    write_json(
        inventory_path,
        {
            "files": [
                {
                    "path": selected_rel,
                    "role": "source_raw",
                    "source_url": "https://download.example/selected.osm.pbf",
                    "size": len(content),
                    "sha256": hashlib.sha256(content).hexdigest(),
                },
                {
                    "path": omitted_rel,
                    "role": "source_raw",
                    "source_url": "https://download.example/omitted.osm.pbf",
                    "size": len(content),
                    "sha256": hashlib.sha256(content).hexdigest(),
                },
            ]
        },
    )

    class Response:
        status_code = 200
        headers = {"content-length": str(len(content) + 1)}

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def raise_for_status(self) -> None:
            return None

        def iter_bytes(self, size: int):
            yield content

    class Client:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def stream(self, method: str, url: str, headers: dict) -> Response:
            assert url.endswith("/selected.osm.pbf")
            return Response()

    monkeypatch.setattr(transport.httpx, "Client", Client)
    args = argparse.Namespace(
        transfer_id="raw_subset01",
        inventory=Path("inventory.json"),
        run_dir=Path("raw_subset_download01"),
        exec_plan_path=".agent/plans/active/example.md",
        max_attempts=2,
        source_path=[selected_rel],
    )
    with pytest.raises(ValueError, match="snapshot changed since inventory"):
        transport.download_source_raws(args)
    assert not (tmp_path / selected_rel).exists()
    assert not (tmp_path / (selected_rel + ".part")).exists()
    assert not (tmp_path / omitted_rel).exists()
