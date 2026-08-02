from pathlib import Path

from pipeline_shared import transfer_remote_raw_snapshots as transfer


def raw_item(path: str, payload: bytes):
    import hashlib

    return {
        "path": path,
        "size": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }


def test_choose_destination_preserves_existing_checkpoint(tmp_path, monkeypatch):
    monkeypatch.setattr(transfer, "REPO_ROOT", tmp_path)
    source = "Region/MapData/OSM/country-latest.osm.pbf"
    canonical = tmp_path / source
    canonical.parent.mkdir(parents=True)
    canonical.with_suffix(canonical.suffix + ".part").write_bytes(b"partial")

    rows, replacements = transfer.choose_destinations(
        [raw_item(source, b"complete")], "transfer_t01"
    )

    assert rows[0]["action"] == "transfer_versioned_preserve_checkpoint"
    assert rows[0]["destination_path"].endswith(
        "MapData/OSM/snapshots/transfer_t01/country-latest.osm.pbf"
    )
    assert replacements[source] == rows[0]["destination_path"]
    assert canonical.with_suffix(canonical.suffix + ".part").read_bytes() == b"partial"


def test_choose_destination_preserves_different_complete_snapshot(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(transfer, "REPO_ROOT", tmp_path)
    source = "Region/MapData/OSM/country-latest.osm.pbf"
    canonical = tmp_path / source
    canonical.parent.mkdir(parents=True)
    canonical.write_bytes(b"older")

    rows, replacements = transfer.choose_destinations(
        [raw_item(source, b"newer")], "transfer_t01"
    )

    assert rows[0]["action"] == "transfer_versioned_preserve_existing"
    assert replacements[source] == rows[0]["destination_path"]
    assert canonical.read_bytes() == b"older"


def test_choose_destination_reuses_exact_snapshot(tmp_path, monkeypatch):
    monkeypatch.setattr(transfer, "REPO_ROOT", tmp_path)
    source = "Region/MapData/OSM/country-latest.osm.pbf"
    canonical = tmp_path / source
    canonical.parent.mkdir(parents=True)
    canonical.write_bytes(b"same")

    rows, replacements = transfer.choose_destinations(
        [raw_item(source, b"same")], "transfer_t01"
    )

    assert rows[0]["action"] == "reuse_hash_match"
    assert rows[0]["destination_path"] == source
    assert replacements == {}


def test_recursive_remap_replaces_json_keys_and_embedded_paths():
    old = "Region/MapData/OSM/country-latest.osm.pbf"
    new = "Region/MapData/OSM/snapshots/t01/country-latest.osm.pbf"
    payload = {
        "raw_sha256": {old: "hash"},
        "input_files": [old, "prefix;" + old],
    }

    remapped = transfer.replace_strings(payload, {old: new})

    assert remapped["raw_sha256"] == {new: "hash"}
    assert remapped["input_files"] == [new, "prefix;" + new]
