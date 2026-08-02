from __future__ import annotations

import pytest

from pipeline_shared.econtrol_public_probe import (
    classify_attempts,
    parse_econtrol_credentials_text,
    referer_candidates,
)


KEY_A = "12345678-1234-1234-1234-123456789ABC"
KEY_B = "87654321-4321-4321-4321-CBA987654321"


def test_parser_is_not_tied_to_line_number() -> None:
    credentials = parse_econtrol_credentials_text(
        "\ufeff# APIs\n\n"
        "## Austria E-Control\n\n"
        "API Key：`{}` <!-- private -->\n"
        "Registered Domains:\n"
        "- https://translab.top/\n"
        "- 8-216-49-217.sslip.io\n".format(KEY_A)
    )
    assert credentials.api_key == KEY_A
    assert credentials.registered_domains == (
        "translab.top",
        "8-216-49-217.sslip.io",
    )


def test_legacy_bare_domain_and_uuid_are_scoped_to_econtrol_section() -> None:
    credentials = parse_econtrol_credentials_text(
        "1. Austria E control\n"
        "8-216-49-217.sslip.io\n"
        "{}\n"
        "2. Other provider\n"
        "{}\n".format(KEY_A, KEY_B)
    )
    assert credentials.api_key == KEY_A
    assert credentials.key_line_numbers == (3,)
    assert credentials.registered_domains == (
        "8-216-49-217.sslip.io",
    )


def test_legacy_key_and_chinese_domain_labels_are_supported() -> None:
    credentials = parse_econtrol_credentials_text(
        "1. Austria E control\n"
        "使用的公网域名（待验证）: 8-216-49-217.sslip.io\n"
        "key: {}\n"
        "2. Other provider\n"
        "key: {}\n".format(KEY_A, KEY_B)
    )
    assert credentials.api_key == KEY_A
    assert credentials.registered_domains == (
        "8-216-49-217.sslip.io",
    )


def test_zero_width_character_is_removed() -> None:
    credentials = parse_econtrol_credentials_text(
        "## E-Control\n"
        "E-Control API Key: 12345678-1234-1234-\u200b1234-123456789ABC\n"
        "E-Control Domain: translab.top\n"
    )
    assert credentials.api_key == KEY_A


def test_multiple_different_section_keys_fail_closed() -> None:
    with pytest.raises(ValueError, match="Multiple different"):
        parse_econtrol_credentials_text(
            "## E-Control\n"
            "API Key: {}\n"
            "API Key: {}\n"
            "Registered Domains: translab.top\n".format(KEY_A, KEY_B)
        )


def test_missing_key_and_domain_fail_closed() -> None:
    with pytest.raises(ValueError, match="No valid"):
        parse_econtrol_credentials_text(
            "## E-Control\nRegistered Domains: translab.top\n"
        )
    with pytest.raises(ValueError, match="No registered"):
        parse_econtrol_credentials_text(
            "## E-Control\nAPI Key: {}\n".format(KEY_A)
        )


def test_referer_candidates_are_exact_and_deduplicated() -> None:
    assert referer_candidates(("translab.top", "translab.top")) == [
        "https://translab.top",
        "https://translab.top/",
        "http://translab.top",
        "http://translab.top/",
    ]


@pytest.mark.parametrize(
    ("statuses", "classification"),
    [
        ([200], "AUTH_WORKING"),
        ([401, 401], "AUTH_REJECTED_UNRESOLVED"),
        ([403, 403], "AUTH_FORBIDDEN"),
        ([429], "RATE_LIMITED"),
        ([302], "REDIRECT_REQUIRES_REVIEW"),
        ([400], "REQUEST_SCHEMA_REJECTED_AUTH_MAY_BE_WORKING"),
        ([401, 403], "REFERER_DOMAIN_MISMATCH_OR_POLICY"),
    ],
)
def test_probe_classification(statuses: list[int], classification: str) -> None:
    attempts = [
        {"status": status, "body_sha256": str(index)}
        for index, status in enumerate(statuses)
    ]
    assert classify_attempts(attempts) == classification
