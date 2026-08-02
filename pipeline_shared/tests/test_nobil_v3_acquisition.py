from __future__ import annotations

import unittest

from pipeline_shared.nobil_v3_acquisition import parse_datadump, parse_position


class NobilV3ParserTests(unittest.TestCase):
    def test_position_string_and_object_return_lon_lat(self) -> None:
        self.assertEqual(parse_position("(59.87447,10.49982)"), (10.49982, 59.87447))
        self.assertEqual(
            parse_position({"lat": 59.87447, "lon": 10.49982}),
            (10.49982, 59.87447),
        )

    def test_top_level_list_and_privacy_filter(self) -> None:
        payload = [
            {
                "Provider": "NOBIL.no",
                "Rights": "Creative Commons 3.0",
                "apiver": "3",
                "chargerstations": [
                    {
                        "csmd": {
                            "id": "123",
                            "International_id": "SWE_123",
                            "Land_code": "SWE",
                            "name": "Test station",
                            "Position": "(59.0,18.0)",
                            "Active": True,
                            "Street": "Main",
                            "House_number": "1",
                            "City": "Stockholm",
                            "Updated": "2026-07-29",
                            "Created_by_Forename": "private",
                            "Contact_info": "private@example.test",
                        },
                        "attr": [
                            {
                                "attrtypeid": 24,
                                "attrname": "Open 24h",
                                "attrvalid": 1,
                                "trans": "Yes",
                                "Contact_info": "private",
                            }
                        ],
                    }
                ],
            }
        ]
        rows, history, attributes, probe = parse_datadump(
            payload,
            iso3="SWE",
            task_id="test",
            source_station_table="test.csv",
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(history, [])
        self.assertEqual(rows[0]["station_lon"], 18.0)
        self.assertEqual(rows[0]["station_lat"], 59.0)
        self.assertNotIn("private", rows[0]["source_attributes_json"])
        self.assertEqual(len(attributes), 1)
        self.assertNotIn("private", attributes[0]["raw_value"])
        self.assertEqual(probe["raw_station_count"], 1)

    def test_inactive_and_country_mismatch_go_to_history(self) -> None:
        payload = {
            "chargerstations": [
                {
                    "csmd": {
                        "International_id": "SWE_1",
                        "Land_code": "SWE",
                        "Position": {"lat": 59, "lon": 18},
                        "Active": False,
                    }
                },
                {
                    "csmd": {
                        "International_id": "NOR_2",
                        "Land_code": "NOR",
                        "Position": {"lat": 60, "lon": 10},
                        "Active": True,
                    }
                },
            ]
        }
        rows, history, _, _ = parse_datadump(
            payload,
            iso3="SWE",
            task_id="test",
            source_station_table="test.csv",
        )
        self.assertEqual(rows, [])
        self.assertEqual(
            {row["history_reason"] for row in history},
            {"INACTIVE_RAW", "COUNTRY_SCOPE_MISMATCH"},
        )


if __name__ == "__main__":
    unittest.main()
