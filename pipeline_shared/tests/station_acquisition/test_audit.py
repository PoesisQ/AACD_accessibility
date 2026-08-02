from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from pipeline_shared.station_acquisition.audit import audit_run


class RunAuditTests(unittest.TestCase):
    def test_repairs_declared_shared_raw_hash_without_changing_raw_file(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo = Path(temp_dir)
            run_dir = repo / "runs" / "fixture"
            source_dir = run_dir / "BRA" / "PTR" / "fixture_source"
            raw = run_dir / "_shared" / "fixture_source" / "raw" / "page.json"
            raw.parent.mkdir(parents=True)
            raw.write_text('{"fixture": true}', encoding="utf-8")
            (source_dir / "parsed").mkdir(parents=True)
            (source_dir / "qa").mkdir(parents=True)
            header = "station_id,station_lon,station_lat\n"
            (source_dir / "parsed" / "records_standardized.csv").write_text(header, encoding="utf-8")
            (source_dir / "parsed" / "address_only.csv").write_text(header, encoding="utf-8")
            (source_dir / "qa" / "rejected_coordinates.csv").write_text(
                "station_id,station_lon,station_lat,coordinate_rejection_reason\n",
                encoding="utf-8",
            )
            relative_raw = str(raw.relative_to(repo)).replace("\\", "/")
            manifest = {
                "raw_files": [],
                "shared_raw_paths": [relative_raw],
                "raw_sha256": {},
                "accepted_coordinate_rows": 0,
                "address_only_rows": 0,
                "rejected_coordinate_rows": 0,
            }
            (source_dir / "source_manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            before = raw.read_bytes()
            result = audit_run(repo, run_dir, repair_shared_hashes=True)
            repaired = json.loads(
                (source_dir / "source_manifest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(result["error_count"], 0)
            self.assertEqual(result["repaired_manifest_count"], 1)
            self.assertIn(relative_raw, repaired["raw_sha256"])
            self.assertEqual(raw.read_bytes(), before)

    def test_uses_declared_external_standardized_output_when_run_copy_is_absent(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo = Path(temp_dir)
            run_dir = repo / "runs" / "fixture"
            source_dir = run_dir / "BRN" / "PTR" / "osm_geofabrik"
            source_dir.mkdir(parents=True)
            output = (
                repo
                / "Southeast_Asia"
                / "BRN"
                / "PTR"
                / "Stations"
                / "stations_brn_ptr_osm_geofabrik_standardized.csv"
            )
            output.parent.mkdir(parents=True)
            output.write_text(
                "station_id,station_lon,station_lat\n"
                "one,114.9,4.9\n"
                "two,115.0,5.0\n",
                encoding="utf-8",
            )
            manifest = {
                "raw_files": [],
                "raw_sha256": {},
                "accepted_coordinate_rows": 2,
                "address_only_rows": 0,
                "rejected_coordinate_rows": 0,
                "output_files": [str(output.relative_to(repo)).replace("\\", "/")],
            }
            (source_dir / "source_manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            result = audit_run(repo, run_dir)
            self.assertEqual(result["error_count"], 0)


if __name__ == "__main__":
    unittest.main()
