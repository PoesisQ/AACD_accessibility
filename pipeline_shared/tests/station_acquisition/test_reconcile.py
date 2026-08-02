from __future__ import annotations

import unittest

from pipeline_shared.station_acquisition.reconcile import deduplicate_station_rows


def station(
    station_id: str,
    source: str,
    name: str,
    longitude: float,
    latitude: float,
    address: str = "",
) -> dict:
    return {
        "station_id": station_id,
        "source_record_id": station_id.split("_", 1)[-1],
        "source_name": source,
        "source_station_table": "{}.csv".format(source),
        "station_name": name,
        "station_address": address,
        "station_lon": longitude,
        "station_lat": latitude,
    }


class ReconcileTests(unittest.TestCase):
    def test_cross_source_nearby_matching_name_merges(self) -> None:
        rows = [
            station("official_1", "official", "Central Fuel", -84.100000, 9.900000),
            station("overture_9", "overture_places", "Central Fuel", -84.100200, 9.900000),
        ]
        merged, audit, stats = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 1)
        self.assertEqual(audit[0]["component_count"], 2)
        self.assertEqual(stats["name_address_based_merge_count"], 1)
        self.assertEqual(merged[0]["source_name"], "official;overture_places")

    def test_nearby_unrelated_businesses_remain_separate(self) -> None:
        rows = [
            station("a_1", "source_a", "North Fuel", -84.100000, 9.900000),
            station("b_1", "source_b", "South Charge", -84.100050, 9.900000),
        ]
        merged, _, _ = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 2)

    def test_same_source_nearby_same_name_remains_separate(self) -> None:
        rows = [
            station("official_1", "official", "Shell", -84.100000, 9.900000),
            station("official_2", "official", "Shell", -84.100200, 9.900000),
        ]
        merged, _, stats = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 2)
        self.assertEqual(stats["name_address_based_merge_count"], 0)

    def test_repeated_brand_name_does_not_create_cross_source_edge(self) -> None:
        rows = [
            station("official_1", "official", "Petrobras", -84.100000, 9.900000),
            station("official_2", "official", "Petrobras", -84.100200, 9.900000),
            station("osm_1", "osm_geofabrik", "Petrobras", -84.100010, 9.900000),
        ]
        merged, _, _ = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 3)

    def test_repeated_brand_can_merge_with_exact_address(self) -> None:
        rows = [
            station(
                "official_1",
                "official",
                "Petrobras",
                -84.100000,
                9.900000,
                "1 Main Street",
            ),
            station("official_2", "official", "Petrobras", -84.200000, 9.950000),
            station(
                "osm_1",
                "osm_geofabrik",
                "Petrobras",
                -84.100010,
                9.900000,
                "1 Main Street",
            ),
        ]
        merged, _, _ = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 2)
        self.assertEqual(
            sorted(int(row["source_name"] == "official;osm_geofabrik") for row in merged),
            [0, 1],
        )

    def test_same_source_record_id_merges_even_if_coordinates_differ(self) -> None:
        rows = [
            station("record_1", "official", "Central Fuel", -84.100000, 9.900000),
            station("copy_1", "official", "Central Fuel Updated", -84.200000, 10.000000),
        ]
        rows[0]["source_record_id"] = "stable-1"
        rows[1]["source_record_id"] = "stable-1"
        merged, audit, stats = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 1)
        self.assertEqual(audit[0]["dedup_method"], "source_id_exact")
        self.assertEqual(stats["id_based_merge_count"], 1)

    def test_foursquare_products_share_stable_id_namespace(self) -> None:
        rows = [
            station(
                "fsq_iceberg_native",
                "fsq_os_iceberg",
                "7-Eleven",
                144.8800417,
                -37.6986226,
            ),
            station(
                "fsq_api_native",
                "fsq_places_api",
                "7-Eleven",
                144.8800417,
                -37.6986226,
            ),
        ]
        rows[0]["source_record_id"] = "4b64e31cf964a52090d72ae3"
        rows[1]["source_record_id"] = "4b64e31cf964a52090d72ae3"
        merged, audit, stats = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 1)
        self.assertEqual(audit[0]["dedup_method"], "source_id_exact")
        self.assertEqual(stats["id_based_merge_count"], 1)
        self.assertEqual(merged[0]["source_name"], "fsq_os_iceberg;fsq_places_api")

    def test_unrelated_providers_keep_equal_local_ids_separate(self) -> None:
        rows = [
            station("42", "official_alpha", "North Fuel", 10.0, 10.0),
            station("42", "official_beta", "South Fuel", 11.0, 11.0),
        ]
        merged, _, stats = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 2)
        self.assertEqual(len({row["station_id"] for row in merged}), 2)
        self.assertTrue(all(row["station_id"].startswith("ns_") for row in merged))
        self.assertEqual(stats["id_based_merge_count"], 0)

    def test_timor_leste_anp_vintages_share_authority_id_namespace(self) -> None:
        rows = [
            station(
                "current",
                "tls_anp_current_grants",
                "Andika Lima Fuel",
                125.301723,
                -8.6030592,
            ),
            station(
                "historic",
                "tls_anp_licensed_2017",
                "Andika Lima",
                125.301957,
                -8.642306,
            ),
        ]
        rows[0]["source_record_id"] = "ANPM/PRAC/2017/005"
        rows[1]["source_record_id"] = "ANPM/PRAC/2017/005"
        merged, audit, stats = deduplicate_station_rows(rows)
        self.assertEqual(len(merged), 1)
        self.assertEqual(audit[0]["dedup_method"], "source_id_exact")
        self.assertEqual(stats["id_based_merge_count"], 1)


if __name__ == "__main__":
    unittest.main()
