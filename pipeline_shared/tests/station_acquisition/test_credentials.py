from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from pipeline_shared.station_acquisition.credentials import (
    CredentialError,
    load_fsq_api_key,
    load_fsq_iceberg_token,
    load_google_places_keys,
    load_gridserve_api_key,
    load_lta_datamall_account_key,
    load_nobil_api_key,
    load_ocm_api_key,
    load_onemap_token,
)


class OcmCredentialTests(unittest.TestCase):
    def test_root_api_markdown_uuid_near_ocm_label(self) -> None:
        expected = "11111111-2222-3333-4444-555555555555"
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            (root / "API.md").write_text(
                "Open Charge Map\n\nAPI key: {}\n".format(expected),
                encoding="utf-8",
            )
            self.assertEqual(load_ocm_api_key(root, environ={}), expected)

    def test_environment_has_priority(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            (root / "API.md").write_text(
                "OCM\n11111111-2222-3333-4444-555555555555\n",
                encoding="utf-8",
            )
            self.assertEqual(load_ocm_api_key(root, environ={"OCM_API_KEY": "env-secret"}), "env-secret")

    def test_google_places_keys_use_dedicated_section(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            (root / "API.md").write_text(
                "1.2.geocoding\nAIza" + "A" * 30
                + "\n1.2.1 places text search\nAIza" + "B" * 30
                + "\nAIza" + "B" * 30
                + "\n1.3.distance\nAIza" + "C" * 30,
                encoding="utf-8",
            )
            self.assertEqual(
                load_google_places_keys(root, environ={}),
                ["AIza" + "B" * 30],
            )

    def test_southeast_asia_private_credentials(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            private = root / "Southeast_Asia" / "Sources"
            private.mkdir(parents=True)
            (private / "SE_API.md").write_text(
                "1. Singapore LTA DataMall AccountKey： heading\n"
                "API Account Key： lta-test-key\n"
                "2. Singapore OneMap\n"
                "eyJtest.token-value\n",
                encoding="utf-8",
            )
            self.assertEqual(
                load_lta_datamall_account_key(root, environ={}), "lta-test-key"
            )
            self.assertEqual(
                load_onemap_token(root, environ={}), "eyJtest.token-value"
            )

    def test_foursquare_service_key_and_dotted_iceberg_token_are_separate(self) -> None:
        service_key = "service_" + "A" * 40
        iceberg_token = "{}.{}.{}".format("a" * 24, "b" * 24, "c" * 24)
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            (root / "API.md").write_text(
                "///5.FourSquare\nkey1={}\nIceberg Token={}\n"
                "///6.Next\n".format(service_key, iceberg_token),
                encoding="utf-8",
            )
            self.assertEqual(load_fsq_api_key(root, environ={}), service_key)
            self.assertEqual(
                load_fsq_iceberg_token(root, environ={}), iceberg_token
            )

    def test_nobil_key_is_section_aware_and_strips_markdown_quotes(self) -> None:
        expected = "nobil-static-test-key"
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            private = root / "EU" / "Sources"
            private.mkdir(parents=True)
            (private / "EU_API.md").write_text(
                "## E-Control\nAPI Key: unrelated\n"
                "## NOBIL\nAPI Key：`{}`\n"
                "## Another\nAPI Key: also-unrelated\n".format(expected),
                encoding="utf-8-sig",
            )
            self.assertEqual(load_nobil_api_key(root, environ={}), expected)

    def test_nobil_explicit_label_and_environment_priority(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            private = root / "EU" / "Sources"
            private.mkdir(parents=True)
            (private / "EU_API.md").write_text(
                "NOBIL API Key: file-secret-value\n",
                encoding="utf-8",
            )
            self.assertEqual(
                load_nobil_api_key(root, environ={"NOBIL_API_KEY": "env-secret"}),
                "env-secret",
            )

    def _write_neu(self, root: Path, text: str) -> None:
        private = root / "Non_EU_European_countries" / "Sources"
        private.mkdir(parents=True, exist_ok=True)
        (private / "NEU_API.md").write_text(text, encoding="utf-8-sig")

    def test_loads_gridserve_api_key_assignment(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            self._write_neu(root, "GRIDSERVE_API_KEY=gridserve-dummy-12345\n")
            self.assertEqual(
                load_gridserve_api_key(root, environ={}),
                "gridserve-dummy-12345",
            )

    def test_loads_ec_subscription_key_label(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            self._write_neu(
                root,
                "## GRIDSERVE\n`ec-subscription-key`: gridserve-dummy-23456\n",
            )
            self.assertEqual(
                load_gridserve_api_key(root, environ={}),
                "gridserve-dummy-23456",
            )

    def test_loads_gridverse_typo_section_and_ignores_other_keys(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            self._write_neu(
                root,
                "## OCM\nAPI Key: ocm-dummy-should-be-ignored\n"
                "## NOBIL\nAPI Key: nobil-dummy-should-be-ignored\n"
                "## GRIDVERSE\nAPI Key: gridserve-dummy-34567\n",
            )
            self.assertEqual(
                load_gridserve_api_key(root, environ={}),
                "gridserve-dummy-34567",
            )

    def test_loads_gridserve_markdown_table(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            self._write_neu(root, "| GRIDSERVE | gridserve-dummy-45678 |\n")
            self.assertEqual(
                load_gridserve_api_key(root, environ={}),
                "gridserve-dummy-45678",
            )

    def test_loads_numbered_gridserve_section_with_generic_key(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            self._write_neu(
                root,
                "1. GRIDSERVE\nkey: gridserve-dummy-56789\n2. Other\nkey: ignore-me\n",
            )
            self.assertEqual(
                load_gridserve_api_key(root, environ={}),
                "gridserve-dummy-56789",
            )

    def test_gridserve_rejects_placeholder_and_two_candidates(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            self._write_neu(root, "## GRIDSERVE\nAPI Key: YOUR_API_KEY\n")
            with self.assertRaises(CredentialError):
                load_gridserve_api_key(root, environ={})
            self._write_neu(
                root,
                "## GRIDSERVE\nGRIDSERVE_API_KEY=gridserve-dummy-a\n"
                "ec-subscription-key: gridserve-dummy-b\n",
            )
            with self.assertRaises(CredentialError):
                load_gridserve_api_key(root, environ={})

    def test_gridserve_rejects_missing_file(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            with self.assertRaises(CredentialError):
                load_gridserve_api_key(Path(temp_dir), environ={})


if __name__ == "__main__":
    unittest.main()
