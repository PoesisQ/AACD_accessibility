from __future__ import annotations

import unittest
import json
import tempfile
from pathlib import Path

from pipeline_shared.gridserve_open_data_acquisition import (
    SchemaChanged,
    extract_locations,
    extract_tariffs,
    parse_location_layers,
    parse_tariff_layers,
    schema_inventory,
    validate_gridserve_coordinates,
)


class GridserveParserTests(unittest.TestCase):
    def test_documented_wrappers_fail_closed(self) -> None:
        self.assertEqual(extract_locations({"locations": [{"id": "1"}]}), [{"id": "1"}])
        self.assertEqual(extract_tariffs({"tariffs": [{"id": "T1"}]}), [{"id": "T1"}])
        with self.assertRaises(SchemaChanged):
            extract_locations({"data": []})
        with self.assertRaises(SchemaChanged):
            extract_tariffs({"data": []})

    def test_observed_bare_list_contract_is_explicitly_supported(self) -> None:
        self.assertEqual(extract_locations([{"id": "1"}]), [{"id": "1"}])
        self.assertEqual(extract_tariffs([{"id": "T1"}]), [{"id": "T1"}])
        with self.assertRaises(SchemaChanged):
            extract_locations(["not-an-object"])

    def test_location_is_site_not_connector_and_publish_false_is_history(self) -> None:
        locations = [
            {
                "country_code": "GB",
                "party_id": "GRD",
                "id": "A",
                "publish": True,
                "name": "Alpha",
                "address": "1 Road",
                "city": "London",
                "postal_code": "A1",
                "country": "GBR",
                "coordinates": {"latitude": "51.5", "longitude": "-0.1"},
                "evses": [
                    {
                        "uid": "E1",
                        "status": "AVAILABLE",
                        "connectors": [
                            {"id": "C1", "standard": "IEC_62196_T2", "max_electric_power": 22000}
                        ],
                    }
                ],
            },
            {
                "country_code": "GB",
                "party_id": "GRD",
                "id": "B",
                "publish": False,
                "country": "GBR",
                "coordinates": {"latitude": "52", "longitude": "0"},
            },
        ]
        parsed = parse_location_layers(
            locations,
            run_id="fixture",
            source_table="fixture.json",
            retrieved_at="2026-07-31T00:00:00Z",
        )
        self.assertEqual(len(parsed["sites"]), 2)
        self.assertEqual(len(parsed["station_candidates"]), 1)
        self.assertEqual(len(parsed["history"]), 1)
        self.assertEqual(len(parsed["evses"]), 1)
        self.assertEqual(len(parsed["connectors"]), 1)
        self.assertEqual(parsed["station_candidates"][0]["source_record_id"], "GB:GRD:A")

    def test_missing_publish_is_qa_candidate_not_false(self) -> None:
        parsed = parse_location_layers(
            [
                {
                    "country_code": "GB",
                    "party_id": "GRD",
                    "id": "A",
                    "country": "GBR",
                    "coordinates": {"latitude": 51, "longitude": -1},
                }
            ],
            run_id="fixture",
            source_table="fixture.json",
            retrieved_at="2026-07-31T00:00:00Z",
        )
        self.assertEqual(parsed["publish_counts"]["missing"], 1)
        self.assertEqual(len(parsed["station_candidates"]), 1)

    def test_tariff_components_are_not_flattened_to_one_price(self) -> None:
        parsed = parse_tariff_layers(
            [
                {
                    "country_code": "GB",
                    "party_id": "GRD",
                    "id": "T1",
                    "currency": "GBP",
                    "elements": [
                        {
                            "price_components": [
                                {"type": "ENERGY", "price": 1, "step_size": 1},
                                {"type": "TIME", "price": 2, "step_size": 60},
                            ]
                        }
                    ],
                }
            ],
            retrieved_at="2026-07-31T00:00:00Z",
        )
        self.assertEqual(len(parsed["tariffs"]), 1)
        self.assertEqual(len(parsed["tariff_elements"]), 1)
        self.assertEqual(len(parsed["price_components"]), 2)

    def test_schema_inventory_contains_paths_without_values(self) -> None:
        rows, fingerprint = schema_inventory({"locations": {"locations": [{"id": "secret-looking-value"}]}})
        paths = {row["json_path"] for row in rows}
        self.assertIn("$.locations.locations[].id", paths)
        self.assertEqual(len(fingerprint), 64)
        self.assertNotIn("secret-looking-value", str(rows))

    def test_bounded_gbr_coast_exception_is_machine_readable(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            boundary = Path(temp_dir) / "boundary.geojson"
            boundary.write_text(
                json.dumps(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "properties": {},
                                "geometry": {
                                    "type": "Polygon",
                                    "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]],
                                },
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            row = {
                "station_lon": 1.001,
                "station_lat": 0.5,
                "source_record_id": "GB:GRD:test",
                "source_attributes_json": "{}",
            }
            accepted, pending, rejected, exceptions = validate_gridserve_coordinates(
                [row], boundary
            )
            self.assertEqual(len(accepted), 1)
            self.assertEqual(pending, [])
            self.assertEqual(rejected, [])
            self.assertEqual(len(exceptions), 1)
            attrs = json.loads(accepted[0]["source_attributes_json"])
            self.assertLess(attrs["boundary_exception"]["observed_distance_m"], 1000)


if __name__ == "__main__":
    unittest.main()
