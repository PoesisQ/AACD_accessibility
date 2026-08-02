from __future__ import annotations

import hashlib
import json
import sys

import pytest

from pipeline_shared.finalize_canada_pbf_transfer_verification import main


def write_transfer_case(tmp_path):
    pbf = tmp_path / "canada-latest.osm.pbf"
    pbf.write_bytes(b"pbf")
    digest = hashlib.sha256(b"pbf").hexdigest()
    transfer_qa = tmp_path / "transfer.qa.json"
    transfer_qa.write_text(
        json.dumps(
            {
                "status": "completed",
                "error_count": 0,
                "actual_size_bytes": 3,
                "local_sha256": digest,
            }
        ),
        encoding="utf-8",
    )
    return pbf, transfer_qa, digest


def test_finalize_transfer_requires_matching_remote_hash(tmp_path, monkeypatch):
    pbf, transfer_qa, digest = write_transfer_case(tmp_path)
    output = tmp_path / "verified.qa.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "finalize",
            "--local-file",
            str(pbf),
            "--transfer-qa",
            str(transfer_qa),
            "--output-qa",
            str(output),
            "--expected-bytes",
            "3",
            "--remote-sha256",
            digest,
        ],
    )
    main()
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["status"] == "completed"
    assert payload["remote_sha256_comparison_status"] == "matched"
    assert payload["verification_checks"]["remote_local_hash_equal"] is True


def test_finalize_transfer_rejects_hash_mismatch(tmp_path, monkeypatch):
    pbf, transfer_qa, _ = write_transfer_case(tmp_path)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "finalize",
            "--local-file",
            str(pbf),
            "--transfer-qa",
            str(transfer_qa),
            "--output-qa",
            str(tmp_path / "verified.qa.json"),
            "--expected-bytes",
            "3",
            "--remote-sha256",
            "0" * 64,
        ],
    )
    with pytest.raises(RuntimeError, match="remote_local_hash_equal"):
        main()
