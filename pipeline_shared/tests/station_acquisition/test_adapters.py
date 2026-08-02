from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path

import httpx
from shapely.geometry import MultiPolygon, box

from pipeline_shared.station_acquisition.adapters import (
    ArcGISAdapter,
    CKANAdapter,
    DirectFileAdapter,
    FSQOpenSourceAdapter,
    H2StationsAdapter,
    OvertureAdapter,
    SocrataAdapter,
    StaticHtmlAdapter,
    YelloParser,
)
from pipeline_shared.station_acquisition.config import load_config, validate_config
from pipeline_shared.station_acquisition.http_client import AcquisitionHttpClient
from pipeline_shared.station_acquisition.normalizers import normalize_overture_rows
from pipeline_shared.station_acquisition.normalizers import normalize_anp_rows
from pipeline_shared.station_acquisition.normalizers import (
    normalize_chile_ecocarga_rows,
    normalize_ocm_rows,
)
from pipeline_shared.station_acquisition.runner import _overture_query_bboxes


FIXTURES = Path(__file__).parent / "fixtures"


class YelloFixtureTests(unittest.TestCase):
    def test_new_template_pagination_and_profiles(self) -> None:
        html = (FIXTURES / "yello_new.html").read_text(encoding="utf-8")
        self.assertEqual(YelloParser.advertised_total(html), 12)
        self.assertEqual(YelloParser.showing_range(html), (1, 10, 12))
        self.assertEqual(len(YelloParser.profile_links(html, "https://www.findyello.com/antigua/gas-station/")), 1)
        self.assertGreaterEqual(
            len(YelloParser.pagination_links(html, "https://www.findyello.com/antigua/gas-station/")), 1
        )

    def test_white_pages_profiles_are_discovered(self) -> None:
        html = (FIXTURES / "yello_white_pages.html").read_text(encoding="utf-8")
        self.assertEqual(len(YelloParser.profile_links(html, "https://www.findyello.com/Jamaica/")), 2)

    def test_detail_jsonld_coordinates(self) -> None:
        html = (FIXTURES / "yello_detail.html").read_text(encoding="utf-8")
        rows = YelloParser.parse_businesses(html, "https://www.findyello.com/antigua/profile/alpha-fuel/")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["longitude"], -61.844)
        self.assertTrue(rows[0]["allowed_category"])

    def test_all_locations_recursive_jsonld(self) -> None:
        html = (FIXTURES / "yello_all_locations.html").read_text(encoding="utf-8")
        rows = YelloParser.parse_businesses(html, "https://www.findyello.com/profile/chain/")
        self.assertEqual({row["name"] for row in rows}, {"Chain North", "Chain South"})

    def test_no_coordinate_detail_is_preserved(self) -> None:
        html = (FIXTURES / "yello_no_coordinates.html").read_text(encoding="utf-8")
        rows = YelloParser.parse_businesses(html, "https://www.findyello.com/profile/address-only/")
        self.assertEqual(rows[0]["longitude"], "")
        self.assertIn("Bay Road", rows[0]["address"])


class AdapterFixtureTests(unittest.TestCase):
    def test_evika_region_counts_must_reconcile(self) -> None:
        html = (
            '<div class="mapregion"><div class="maptitle">Minsk (2)</div>'
            '<div class="mapcontent"><ul><li>Address 1</li>'
            '<li>Address 2</li></ul></div></div>'
        )
        rows, qa = StaticHtmlAdapter.parse_evika_ev_map(html)
        self.assertEqual(len(rows), 2)
        self.assertEqual(qa["publisher_station_total"], 2)

    def test_saneg_section_order_classifies_cng_and_ptr(self) -> None:
        body = "".join(
            "<tr><td></td><td>Station {}</td><td>Address {}</td></tr>".format(
                index, index
            )
            for index in range(1, 38)
        )
        parsed, qa = StaticHtmlAdapter.parse_saneg_station_table(
            "<table>{}</table>".format(body)
        )
        self.assertEqual(len(parsed["CNG"]), 15)
        self.assertEqual(len(parsed["PTR"]), 22)
        self.assertEqual(qa["publisher_rows"], 37)

    def test_shunkhlai_parser_requires_109_numbered_rows(self) -> None:
        body = "".join(
            "<tr><td>{}</td><td>Station {}</td><td>Address {}</td></tr>".format(
                index, index, index
            )
            for index in range(1, 110)
        )
        rows, qa = StaticHtmlAdapter.parse_shunkhlai_price_table(
            "<table>{}</table>".format(body)
        )
        self.assertEqual(len(rows), 109)
        self.assertTrue(qa["station_number_unique"])

    def test_moldova_transautogaz_parser_excludes_lpg_only_row(self) -> None:
        text = "\n".join(
            [
                "  {}. SAAGC nr. {}      GNC        Address {}".format(i, i, i)
                for i in range(1, 13)
            ]
            + ["  13. SAG LPG only      GPL        Excluded"]
        )
        rows = StaticHtmlAdapter.parse_moldova_transautogaz_cng_text(text)
        self.assertEqual(len(rows), 12)
        self.assertEqual(rows[-1]["id"], "12")

    def test_uzbekistan_ugaz_parser_requires_full_serial_sequence(self) -> None:
        table = [
            [
                str(serial),
                "Station {}".format(serial),
                "UGAZ-ID-{}".format(serial),
                "Region",
                "01.06.2025",
            ]
            for serial in range(1, 422)
        ]
        rows = StaticHtmlAdapter.parse_uzbekistan_ugaz_tables([(1, [table])])
        self.assertEqual(len(rows), 421)
        self.assertEqual(rows[0]["source_serial"], 1)
        self.assertEqual(rows[-1]["source_serial"], 421)

    def test_uzbekistan_ugaz_parser_preserves_known_publisher_gap(self) -> None:
        table = [
            [
                str(serial),
                "Station {}".format(serial),
                "UGAZ-ID-{}".format(serial),
                "Region",
                "01.06.2025",
            ]
            for serial in range(1, 422)
            if serial != 63
        ]
        rows = StaticHtmlAdapter.parse_uzbekistan_ugaz_tables([(1, [table])])
        self.assertEqual(len(rows), 420)
        self.assertEqual(rows[0]["publisher_missing_serials"], [63])

    def test_cardoil_real_header_and_country_petroleum_filter(self) -> None:
        import pandas as pd

        columns = [
            "\u2116",
            "\u0421\u0442\u0440\u0430\u043d\u0430",
            "\u0420\u0435\u0433\u0438\u043e\u043d",
            "\u0413\u043e\u0440\u043e\u0434",
            "\u0422\u0440\u0430\u0441\u0441\u0430",
            "\u041c\u0435\u0441\u0442\u043e\u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d\u0438\u0435",
            "\u0411\u0440\u0435\u043d\u0434",
            "\u0422\u0438\u043f \u043a\u0430\u0440\u0442\u044b",
            "\u0411\u0435\u043d\u0437\u0438\u043d",
            "\u0414\u0422",
            "\u0413\u0410\u0417",
            "\u041c\u043e\u0439\u043a\u0430",
            "\u0414\u043e\u043f. \u0443\u0441\u043b\u0443\u0433\u0438",
            "\u041a\u0430\u0442\u0435\u0433\u043e\u0440\u0438\u044f",
        ]
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "cardoil.xlsx"
            rows = [
                ["title"] + [""] * 13,
                [""] * 14,
                [""] * 14,
                columns,
                [
                    1,
                    "\u0420\u041e\u0421\u0421\u0418\u042f",
                    "Region",
                    "City",
                    "",
                    "Address",
                    "Brand",
                    "Card",
                    "+",
                    "",
                    "",
                    "",
                    "",
                    "",
                ],
                [
                    2,
                    "\u0420\u041e\u0421\u0421\u0418\u042f",
                    "Region",
                    "City",
                    "",
                    "Gas only",
                    "Brand",
                    "Card",
                    "",
                    "",
                    "+",
                    "",
                    "",
                    "",
                ],
            ]
            pd.DataFrame(rows).to_excel(path, index=False, header=False)
            parsed, qa = DirectFileAdapter.read_cardoil_workbook(path, "RUS")
            self.assertEqual(len(parsed), 1)
            self.assertEqual(parsed[0]["id"], "1")
            self.assertEqual(qa["gas_only_rows_excluded"], 1)

    def test_parse_ceypetco_district(self):
        rows = StaticHtmlAdapter.parse_ceypetco_district(
            """
            <h2>MATARA</h2><table>
            <tr><th>Dealer No</th><th>Address</th><th>Dealer Name</th></tr>
            <tr><td>100050</td><td>MATARA - PAMBURANA</td><td>DE SILVA</td></tr>
            </table>
            """,
            "https://example.test/fs-matara/",
        )
        self.assertEqual(rows[0]["id"], "100050")
        self.assertIn("Sri Lanka", rows[0]["address"])

    def test_parse_stcb_fuel_locations(self):
        rows = StaticHtmlAdapter.parse_stcb_fuel_locations(
            "Petroleum Division: 1.Ramtokto(Petrol Nu.63, Diesel Nu.64) "
            "2.Mebesa(Petrol Nu.62, Diesel Nu.63)  Financial Statement"
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["municipality"], "Ramtokto")

    def test_read_kml_points(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "points.kml"
            path.write_text(
                """<?xml version="1.0" encoding="UTF-8"?>
                <kml xmlns="http://www.opengis.net/kml/2.2"><Document>
                <Placemark id="p1"><name>Charger</name>
                <Point><coordinates>80.1,7.2,0</coordinates></Point></Placemark>
                </Document></kml>""",
                encoding="utf-8",
            )
            rows, qa = DirectFileAdapter.read_kml_points(path)
        self.assertEqual(rows[0]["longitude"], "80.1")
        self.assertEqual(rows[0]["latitude"], "7.2")
        self.assertEqual(qa["point_count"], 1)

    def test_parse_brightspace_detail(self):
        row = StaticHtmlAdapter.parse_brightspace_detail(
            """
            <div data-map-type="spbu" data-lat="-6.2" data-lng="106.8"
                 data-title="SPBU 3112345"></div>
            <div class="container-map"><div class="address"><p>Jl. Test</p></div></div>
            """,
            "public-id",
            {"agentNo": "3112345", "regencyName": "Kota Test", "rentStatName": "Tersedia"},
        )
        self.assertEqual(row["id"], "public-id")
        self.assertEqual(row["latitude"], "-6.2")
        self.assertTrue(row["commercial_space_status_not_station_status"])

    def test_parse_shell_geoapp_payload(self):
        rows, bounds = DirectFileAdapter.parse_shell_geoapp_payload(
            {
                "locations": [{"id": 7, "name": "Shell Test"}],
                "clusters": [
                    {"bounds": {"sw": [1.0, 100.0], "ne": [2.0, 101.0]}}
                ],
            }
        )
        self.assertEqual(rows[0]["id"], 7)
        self.assertEqual(bounds, [(100.0, 1.0, 101.0, 2.0)])

    def test_parse_phoenix_store_locator_deduplicates_ids(self):
        rows = DirectFileAdapter.parse_phoenix_store_locator(
            [{"id": "1", "store": "A"}, {"id": "1", "store": "A"}]
        )
        self.assertEqual(len(rows), 1)

    def test_direct_json_list(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "stations.json"
            path.write_text('[{"id": 1, "name": "A"}]', encoding="utf-8")
            rows, qa = DirectFileAdapter.read_table(path)
        self.assertEqual(rows, [{"id": 1, "name": "A"}])
        self.assertEqual(qa["row_path"], "$")

    def test_southeast_asia_static_parsers(self) -> None:
        bsm = """
        <h5>Batu Satu</h5><h3>Operator Petrol Station</h3>
        <table><tr><td>District Brunei-Muara</td></tr>
        <tr><td>Location KM 3, Jalan Tutong</td></tr></table>
        <iframe src="https://maps.google.com/maps?q=4.8551%C2%B0%20N%2C%20114.8903%C2%B0%20E"></iframe>
        """
        row = StaticHtmlAdapter.parse_bsm_detail(bsm, "https://example.test/batu-satu/")
        self.assertEqual(row["name"], "Batu Satu")
        self.assertEqual(row["latitude"], 4.8551)
        self.assertEqual(row["longitude"], 114.8903)

        dms = """
        <h5>Gadong</h5><table><tr><td>Location Jalan Gadong</td></tr></table>
        <iframe src="https://maps.google.com/maps?q=4%C2%B054%2732.0%22N%20114%C2%B055%2722.3%22E"></iframe>
        """
        dms_row = StaticHtmlAdapter.parse_bsm_detail(
            dms, "https://example.test/gadong/"
        )
        self.assertAlmostEqual(dms_row["latitude"], 4.9088888889)
        self.assertAlmostEqual(dms_row["longitude"], 114.9228611111)

        gas = """
        <table><tr><th>The name of CNG stations</th><th>Location</th></tr>
        <tr><td>CNG refueling Test station</td><td>Test address</td></tr>
        <tr><td>Industrial mother station</td><td>Excluded</td></tr></table>
        """
        rows = StaticHtmlAdapter.parse_gas_south_vehicle_cng(gas)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["address"], "Test address")

        anp = """
        <table><tr><th>No</th><th>Name of Company</th><th>Owner of Company</th>
        <th>Address</th><th>Licensing year</th><th>Type of Activity</th>
        <th>Licensing number</th></tr>
        <tr><td>1</td><td>Road Fuel</td><td>Owner</td><td>Dili</td><td>2017</td>
        <td>Fuel Filling Station (FFS)</td><td>ANP/1</td></tr>
        <tr><td>2</td><td>Private Fuel</td><td>Owner</td><td>Dili</td><td>2017</td>
        <td>Home Base Fuel Filling Station</td><td>ANP/2</td></tr></table>
        """
        anp_rows = StaticHtmlAdapter.parse_tls_anp_licensed_snapshot(anp)
        self.assertEqual(len(anp_rows), 1)
        self.assertEqual(anp_rows[0]["id"], "ANP/1")

        grant = """
        <main><p>01.Name of Licensee: Test Fuel Lda</p>
        <p>Downstream Activity: Marketing–Installation &amp; Operation of Fuel Filling Station</p>
        <p>Location of Activity: Baucau, Timor-Leste</p>
        <p>Duration of License: 1 January 2026 – 31 December 2035</p>
        <p>Licensing Number: ANP/PRAC/2026/01</p></main>
        """
        grant_rows = StaticHtmlAdapter.parse_anp_grant_detail(
            grant, "https://example.test/grant/"
        )
        self.assertEqual(len(grant_rows), 1)
        self.assertEqual(grant_rows[0]["id"], "ANP/PRAC/2026/01")

        shell_model = json.dumps(
            {
                "children": [
                    {
                        "model": {
                            "text": """
                            <table><tr><th>Station Name</th><th>Address</th>
                            <th>Tel. No.</th><th>Available Services</th></tr>
                            <tr><td>Shell Test</td><td>1 Test Rd S123456</td>
                            <td>6123 4567</td><td>24, Recharge</td></tr></table>
                            """
                        }
                    }
                ]
            }
        )
        shell_rows = StaticHtmlAdapter.parse_shell_singapore_model(shell_model)
        self.assertEqual(len(shell_rows), 1)
        self.assertEqual(shell_rows[0]["postcode"], "123456")

        bhpetrol = """
        <ul><li class="wp-block-post post-4897 station
        station_location-johor station_location-johor-bahru
        station_facility-bhpetromart station_facility-euro5-diesel-b7">
        <h2 class="wp-block-post-title">BHPetrol Adda Heights</h2>
        <p>No.1 Jalan Adda Utama, 81100 Johor Bahru, Johor.</p></li></ul>
        <a href="?query-20-page=2">2</a><a href="?query-20-page=28">28</a>
        """
        bhp_rows = StaticHtmlAdapter.bhpetrol_page_rows(bhpetrol)
        self.assertEqual(len(bhp_rows), 1)
        self.assertEqual(bhp_rows[0]["id"], "4897")
        self.assertEqual(bhp_rows[0]["address"], "No.1 Jalan Adda Utama, 81100 Johor Bahru, Johor.")
        self.assertEqual(
            StaticHtmlAdapter.bhpetrol_page_numbers(bhpetrol), [1, 2, 28]
        )

        evone = """
        <article><h2>KHU VỰC MIỀN NAM</h2><h3>1. Hồ Chí Minh:</h3><ul>
        <li>EV ONE – Audi Hồ Chí Minh: 6B Tôn Đức Thắng, TP.HCM
        (DC 180KW &amp; 2 trụ AC 11KW)</li></ul></article>
        """
        evone_rows = StaticHtmlAdapter.parse_evone_public_list(evone)
        self.assertEqual(len(evone_rows), 1)
        self.assertEqual(evone_rows[0]["name"], "EV ONE – Audi Hồ Chí Minh")
        self.assertEqual(evone_rows[0]["municipality"], "Hồ Chí Minh")

    def test_ckan_resource_discovery(self) -> None:
        payload = json.loads((FIXTURES / "ckan_package.json").read_text(encoding="utf-8"))
        package = CKANAdapter.validate_package_payload(payload)
        resources = CKANAdapter.discover_resources(package)
        self.assertEqual(resources[0]["id"], "csv")

    def test_arcgis_oid_chunks_and_feature(self) -> None:
        ids = json.loads((FIXTURES / "arcgis_ids.json").read_text(encoding="utf-8"))["objectIds"]
        self.assertEqual(ArcGISAdapter.oid_chunks(ids, 2), [[1, 2], [3, 4], [5]])
        payload = json.loads((FIXTURES / "arcgis_feature_page.json").read_text(encoding="utf-8"))
        row = ArcGISAdapter.feature_to_row(payload["features"][0])
        self.assertEqual((row["_longitude"], row["_latitude"]), (-84.1, 9.9))

    def test_socrata_count_mismatch(self) -> None:
        with self.assertRaisesRegex(ValueError, "COUNT_MISMATCH"):
            SocrataAdapter.validate_count(10, 9)

    def test_socrata_429_retry(self) -> None:
        attempts = {"count": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            attempts["count"] += 1
            if attempts["count"] == 1:
                return httpx.Response(429, headers={"Retry-After": "0"}, request=request)
            return httpx.Response(200, json={"ok": True}, request=request)

        client = AcquisitionHttpClient(max_retries=2, min_pause_sec=0)
        client.client.close()
        client.client = httpx.Client(transport=httpx.MockTransport(handler))
        try:
            response = client.request("GET", "https://fixture.test/data")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(attempts["count"], 2)
        finally:
            client.close()

    def test_http_client_applies_pause_to_normal_requests(self) -> None:
        request_started = []

        def handler(request: httpx.Request) -> httpx.Response:
            request_started.append(time.monotonic())
            return httpx.Response(200, json={"ok": True}, request=request)

        client = AcquisitionHttpClient(max_retries=1, min_pause_sec=0.02)
        client.client.close()
        client.client = httpx.Client(transport=httpx.MockTransport(handler))
        try:
            client.request("GET", "https://fixture.test/one")
            client.request("GET", "https://fixture.test/two")
            self.assertGreaterEqual(
                request_started[1] - request_started[0],
                0.015,
            )
        finally:
            client.close()

    def test_direct_csv_encoding_and_delimiter(self) -> None:
        rows, qa = DirectFileAdapter.read_table(FIXTURES / "direct_semicolon.csv")
        self.assertEqual(len(rows), 1)
        self.assertEqual(qa["delimiter"], ";")
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "latin1.csv"
            path.write_bytes("name;address\nEstación;Calle".encode("cp1252"))
            rows, qa = DirectFileAdapter.read_table(path)
            self.assertEqual(rows[0]["name"], "Estación")
            self.assertIn(qa["encoding_used"].lower(), {"cp1250", "cp1252", "windows-1250", "windows-1252"})

    def test_direct_html_error_page(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "fake.csv"
            path.write_text("<!doctype html><title>Error</title>", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "DOWNLOAD_HTML_NOT_DATA"):
                DirectFileAdapter.read_table(path)

    def test_single_station_article_requires_source_tokens(self) -> None:
        row = StaticHtmlAdapter.parse_single_station_article(
            "<article>Mayangone Sandisolar Kyaik Waing Pagoda Road</article>",
            ["Mayangone", "Sandisolar", "Kyaik Waing"],
            {
                "id": "mayangone-2026",
                "name": "Mayangone solar EV charging station",
                "address": "Kyaik Waing Pagoda Road, Yangon",
            },
        )
        self.assertEqual(row["id"], "mayangone-2026")
        with self.assertRaisesRegex(ValueError, "expected tokens"):
            StaticHtmlAdapter.parse_single_station_article(
                "<title>Redirect</title>",
                ["Mayangone"],
                row,
            )

    def test_static_npmc_sections(self) -> None:
        parsed = StaticHtmlAdapter.parse_npmc((FIXTURES / "static_npmc.html").read_text(encoding="utf-8"))
        self.assertEqual(len(parsed["PTR"]), 1)
        self.assertGreaterEqual(len(parsed["CNG"]), 3)

    def test_jamuna_pdf_coordinate_text_discards_personal_fields(self) -> None:
        text = (
            "Dealer Person 01700000000 "
            "https://www.google.com/maps?q=22.298671,91.88724"
        )
        rows = StaticHtmlAdapter.parse_jamuna_coordinate_text(text, 1)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["latitude"], "22.298671")
        self.assertEqual(rows[0]["longitude"], "91.88724")
        self.assertNotIn("01700000000", json.dumps(rows[0]))

        swapped = StaticHtmlAdapter.parse_jamuna_coordinate_text(
            "https://www.google.com/maps?q=88.8419465,25.9762848", 43
        )[0]
        self.assertEqual(swapped["latitude"], "25.9762848")
        self.assertEqual(swapped["longitude"], "88.8419465")
        self.assertEqual(
            swapped["coordinate_correction"], "swapped_publisher_coordinates"
        )

        decimal = StaticHtmlAdapter.parse_jamuna_coordinate_text(
            "https://www.google.com/maps?q=22.802121,90295121", 25
        )[0]
        self.assertEqual(decimal["longitude"], "90.295121")

    def test_padma_positioned_pdf_rows_and_closed_status(self) -> None:
        words = [
            {"text": "3020047", "x0": 36.8, "top": 82.8},
            {"text": "AMIN", "x0": 76.5, "top": 82.8},
            {"text": "PETROL", "x0": 101.0, "top": 82.8},
            {"text": "PUMP", "x0": 135.4, "top": 82.8},
            {"text": "SECRETARIAT", "x0": 310.5, "top": 82.8},
            {"text": "ROAD", "x0": 369.8, "top": 82.8},
            {"text": "DHAKA", "x0": 396.1, "top": 82.8},
            {"text": "3020682", "x0": 36.8, "top": 96.3},
            {"text": "EASTERN", "x0": 76.5, "top": 96.3},
            {"text": "FILLING", "x0": 115.0, "top": 96.3},
            {"text": "STATION", "x0": 152.0, "top": 96.3},
            {"text": "TERMINATED-APS:", "x0": 310.5, "top": 96.3},
            {"text": "OLD", "x0": 390.0, "top": 96.3},
            {"text": "AIRPORT", "x0": 410.0, "top": 96.3},
        ]
        rows = StaticHtmlAdapter.parse_padma_page_words(words, 1)
        self.assertEqual(rows[0]["name"], "AMIN PETROL PUMP")
        self.assertIn("SECRETARIAT ROAD DHAKA", rows[0]["address"])
        self.assertFalse(rows[0]["closed_or_revoked"])
        self.assertTrue(rows[1]["closed_or_revoked"])

    def test_rpgcl_pdf_uses_district_serials_and_discards_contacts(self) -> None:
        def row18(serial="", publisher_id="", name="", site="", district="", contact=""):
            row = [""] * 18
            row[1] = serial
            row[4] = publisher_id
            row[7] = name
            row[10] = site
            row[13] = district
            row[16] = contact
            return row

        pages = [
            {
                "page_number": 1,
                "text": "01. ALPHA-02\n02. BETA-01",
                "sections": [
                    {"district": "ALPHA", "expected_count": 2, "top": 10},
                    {"district": "BETA", "expected_count": 1, "top": 30},
                    {"district": "GAMMA", "expected_count": 2, "top": 50},
                ],
                "tables": [
                    {
                        "top": 20,
                        "rows": [
                        row18("01", "", "ONE CNG FILLING STATION, Office Road", "Alpha Road"),
                        row18("", "1001", "", "", "Alpha", "Person 01700000000"),
                        row18("02", "", "TWO CNG STATION, Head Office", "Second Road"),
                        row18("", "1002", "", "", "Alpha", "Person 01800000000"),
                        ],
                    },
                    {
                        "top": 40,
                        "rows": [
                        row18("01", "", "THREE CNG SERVICES, Office", "Beta Road"),
                        row18("", "2001", "", "", "Beta", "Person 01900000000"),
                        ],
                    },
                    {
                        "top": 60,
                        "rows": [
                        row18("02", "", "FOUR CNG SERVICES, Office", "Gamma Road"),
                        row18("", "3001", "", "", "Gamma", "Person 01600000000"),
                        ],
                    },
                ],
            }
        ]
        records, sections = StaticHtmlAdapter.parse_rpgcl_cng_pdf_pages(pages)
        self.assertEqual(len(records), 4)
        self.assertEqual(sum(row["expected_count"] for row in sections), 5)
        self.assertEqual(sum(row["parsed_count"] for row in sections), 4)
        self.assertEqual(records[0]["publisher_id"], "1001")
        self.assertEqual(records[0]["name"], "ONE CNG FILLING STATION")
        self.assertIn("Alpha Road", records[0]["address"])
        self.assertNotIn("01700000000", json.dumps(records))

    def test_crack_platoon_leaf_tabs_and_private_exclusion(self) -> None:
        html = """
        <div role="tabpanel" id="region" aria-labelledby="region-title">
          <button role="tab">Nested station</button>
          Longitude & Latitude: 23.0, 90.0
        </div>
        <button id="public-title">Public Hub</button>
        <div role="tabpanel" aria-labelledby="public-title">
          <p>Charging Station Type: Public</p>
          <p>Location: N1, Comilla</p><p>District: Comilla</p>
          <p>Division: Chittagong</p>
          <p>Longitude & Latitude: 23.5, 91.1</p>
        </div>
        <button id="private-title">Private Hub</button>
        <div role="tabpanel" aria-labelledby="private-title">
          <p>Charging Station Type: Private for Mercedes</p>
          <p>Location: Tejgaon</p>
          <p>Longitude & Latitude: 23.7, 90.4</p>
        </div>
        <div class="station elementor-widget-icon-box" data-id="new-card">
          <h4 class="elementor-icon-box-title">New Public Hub</h4>
          <p class="elementor-icon-box-description">Ring Road, Dhaka</p>
        </div>
        """
        active, private, counts = StaticHtmlAdapter.parse_crack_platoon_ev(html)
        self.assertEqual(len(active), 2)
        self.assertEqual(len(private), 1)
        self.assertEqual(counts["public_coordinate_count"], 1)
        self.assertEqual(active[1]["name"], "New Public Hub")

    def test_e_amrit_discards_contact_fields(self) -> None:
        rows = StaticHtmlAdapter.parse_e_amrit_charging_stations(
            json.dumps(
                [
                    {
                        "stationid": "1",
                        "name": "Official Charger",
                        "address": "EDC Parking",
                        "city": "Goa",
                        "state": "Goa",
                        "pincode": "403503",
                        "lattitude": "15.5104722",
                        "longitude": "73.8372222",
                        "contact": "Person Name",
                        "phones": "9999999999",
                    }
                ]
            )
        )
        self.assertEqual(rows[0]["longitude"], "73.8372222")
        self.assertNotIn("9999999999", json.dumps(rows[0]))

    def test_fsq_schema_fixture(self) -> None:
        rows = json.loads((FIXTURES / "fsq_rows.json").read_text(encoding="utf-8"))
        FSQOpenSourceAdapter.validate_schema(rows[0].keys())

    def test_h2_missing_config(self) -> None:
        self.assertGreater(len(H2StationsAdapter.missing_config({})), 0)

    def test_overture_allowlist_rejects_gas_company(self) -> None:
        import csv

        with (FIXTURES / "overture_candidates.csv").open("r", encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        output = normalize_overture_rows(
            rows,
            run_id="fixture",
            country_name="Costa Rica",
            iso3="CRI",
            facility_type="PTR",
            source_table="fixture.csv",
            release_id="fixture-release",
        )
        self.assertEqual(len(output), 1)
        self.assertEqual(output[0]["station_name"], "Fixture Fuel")

    def test_overture_rejects_unsafe_resource_settings_before_connecting(self) -> None:
        with self.assertRaisesRegex(ValueError, "memory_limit"):
            OvertureAdapter.extract_candidates(
                ["https://fixture.test/places.parquet"],
                [[0.0, 0.0, 1.0, 1.0]],
                Path("unused.csv"),
                Path("unused_schema.json"),
                Path("unused_query.sql"),
                memory_limit="2GB; DROP TABLE places",
            )
        with self.assertRaisesRegex(ValueError, "threads"):
            OvertureAdapter.extract_candidates(
                ["https://fixture.test/places.parquet"],
                [[0.0, 0.0, 1.0, 1.0]],
                Path("unused.csv"),
                Path("unused_schema.json"),
                Path("unused_query.sql"),
                threads=0,
            )

    def test_anp_prefers_decimal_coordinates_over_dms_text(self) -> None:
        rows = [
            {
                "codigoSIMP": "1",
                "razaoSocial": "Fixture",
                "latitude": "-14.8600254",
                "longitude": "-40.5787314",
                "latitude_ANP4C": "-14:51:36,091",
                "longitude_ANP4C": "-40:34:43,433",
                "produtos": [{"produto": "GASOLINA C COMUM"}],
            }
        ]
        output = normalize_anp_rows(
            rows,
            run_id="fixture",
            facility_type="PTR",
            source_table="fixture.csv",
            source_url="https://fixture.test/anp",
        )
        self.assertEqual(output[0]["station_lon"], -40.5787314)
        self.assertEqual(output[0]["station_lat"], -14.8600254)

    def test_chile_ecocarga_collapses_connector_rows_to_physical_station(self) -> None:
        rows = [
            {
                "nombre": "Eco Uno",
                "direccion": "Calle 1",
                "comuna": "Santiago",
                "region": "Metropolitana",
                "latitud": -33.45,
                "longitud": -70.66,
                "conectores.tipo": connector,
                "conectores.carga": "DC",
                "potencia cargador (kW)": 50,
            }
            for connector in ("CCS", "CHAdeMO")
        ]
        output = normalize_chile_ecocarga_rows(
            rows,
            run_id="fixture",
            source_table="fixture.xlsx",
            source_url="https://fixture.test/ecocarga",
        )
        self.assertEqual(len(output), 1)
        attributes = json.loads(output[0]["source_attributes_json"])
        self.assertEqual(attributes["connection_row_count"], 2)
        self.assertEqual(output[0]["station_lon"], -70.66)

    def test_ocm_retains_provider_attribution_and_coordinates(self) -> None:
        rows = [
            {
                "ID": 1,
                "AddressInfo": {
                    "Title": "OCM Fixture",
                    "AddressLine1": "Calle 1",
                    "Town": "Montevideo",
                    "Latitude": -34.9,
                    "Longitude": -56.2,
                },
                "DataProvider": {
                    "ID": 2,
                    "Attribution": "Fixture attribution",
                    "License": "Fixture license",
                },
                "Connections": [{"ConnectionType": {"Title": "CCS"}}],
            }
        ]
        output = normalize_ocm_rows(
            rows,
            run_id="fixture",
            country_name="Uruguay",
            iso3="URY",
            source_table="fixture.json",
            source_url="https://fixture.test/ocm",
        )
        attributes = json.loads(output[0]["source_attributes_json"])
        self.assertEqual(attributes["_data_provider_attribution"], "Fixture attribution")
        self.assertEqual(output[0]["station_lon"], -56.2)

    def test_sugdneft_embedded_station_array_is_strict(self) -> None:
        html = """
        <script>
        const stations = [
          { id: 1, title: "AZS 1", address: "Site one", status: "Open",
            lat: 40.1, lng: 69.1, link: "https://example.test/1" },
          { id: 2, title: "AZS 2", address: "Site two", status: "Open",
            lat: 40.2, lng: 69.2, link: "https://example.test/2" }
        ];
        </script>
        """
        rows = StaticHtmlAdapter.parse_sugdneft_station_javascript(
            html, expected_rows=2
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]["longitude"], 69.2)

    def test_google_mymaps_kml_point_parser(self) -> None:
        payload = b"""<?xml version="1.0" encoding="UTF-8"?>
        <kml xmlns="http://www.opengis.net/kml/2.2"><Document>
          <Placemark><name>Fuel 1</name><description>Address 1</description>
            <Point><coordinates>68.78,38.56,0</coordinates></Point>
          </Placemark>
        </Document></kml>"""
        rows = StaticHtmlAdapter.parse_google_mymaps_kml(
            payload, expected_rows=1
        )
        self.assertEqual(rows[0]["longitude"], 68.78)
        self.assertEqual(rows[0]["latitude"], 38.56)

    def test_puma_africa_pdf_table_country_filter(self) -> None:
        page_tables = [
            (
                3,
                [
                    [
                        [
                            "Puma Energy Fixture",
                            "A1",
                            "Fixture Service Station",
                            "",
                            "Maseru",
                            "LS",
                            "24Hrs",
                        ],
                        [
                            "Puma Energy Other",
                            "B1",
                            "",
                            "",
                            "Gaborone",
                            "BW",
                            "24Hrs",
                        ],
                    ]
                ],
            )
        ]
        rows = StaticHtmlAdapter.parse_puma_africa_pdf_tables(
            page_tables, "LS", expected_rows=1
        )
        self.assertEqual(rows[0]["locality"], "Maseru")
        self.assertEqual(rows[0]["source_pdf_page"], 3)

    def test_ewura_cng_table_status_split_input(self) -> None:
        first = [["S/N", "NAME", "", "", "LOCATION", "COD", "", "", "STATUS"]]
        for serial in range(1, 7):
            first.append(
                [
                    str(serial),
                    "Operator {}".format(serial),
                    "",
                    "",
                    "Location {}".format(serial),
                    "2025",
                    "",
                    "",
                    "Operational",
                ]
            )
        continuation = [
            [
                "S/N",
                "NAME",
                "",
                "LOCATION",
                "",
                "",
                "COD",
                "",
                "STATUS",
                "",
                "",
                "",
            ]
        ]
        for serial in range(7, 17):
            continuation.append(
                [
                    str(serial),
                    "Operator {}".format(serial),
                    "",
                    "Location {}".format(serial),
                    "",
                    "",
                    "2025" if serial <= 9 else "-",
                    "",
                    "",
                    "Operational" if serial <= 9 else "Under Construction",
                    "",
                    "",
                ]
            )
        rows = StaticHtmlAdapter.parse_ewura_cng_station_tables(
            first, continuation
        )
        self.assertEqual(len(rows), 16)
        self.assertEqual(
            sum(row["status"] == "Operational" for row in rows), 9
        )

    def test_ghana_staroil_coordinate_array(self) -> None:
        html = """
        <script>
        const stations = [
          { lat: 5.61, lng: -0.20, title: 'Star Oil Fuel Station One' },
          { lat: 6.20, lng: -1.60, title: 'Star Oil Fuel Station Two' }
        ];
        </script>
        """
        rows = (
            StaticHtmlAdapter.parse_ghana_staroil_station_javascript(
                html, minimum_rows=2
            )
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["longitude"], -0.20)


class ConfigurationTests(unittest.TestCase):
    def test_full_configuration(self) -> None:
        config = load_config(Path("Latin_America/StationAcquisition/config"))
        self.assertEqual(len(config.tasks), 132)
        self.assertEqual(validate_config(config), [])

    def test_overture_antimeridian_boundary_is_split(self) -> None:
        boundary = MultiPolygon(
            [
                box(166.0, -47.0, 179.0, -34.0),
                box(-177.0, -45.0, -175.0, -43.0),
            ]
        )
        bboxes = _overture_query_bboxes(boundary)
        self.assertEqual(len(bboxes), 2)
        self.assertTrue(all(item[2] - item[0] < 180 for item in bboxes))
        self.assertEqual(bboxes[0], [-177.0, -45.0, -175.0, -43.0])
        self.assertEqual(bboxes[1], [166.0, -47.0, 179.0, -34.0])


if __name__ == "__main__":
    unittest.main()
