from __future__ import annotations

import os
import re
import unicodedata
from pathlib import Path
from typing import Dict, List, Mapping, Optional


class CredentialError(RuntimeError):
    """Raised when a private credential cannot be selected unambiguously."""


def _read_private_text(path: Path) -> str:
    if not path.is_file():
        return ""
    return path.read_text(encoding="utf-8-sig", errors="replace")


def _unescape_markdown_secret(value: str) -> str:
    return re.sub(r"\\([_*\-])", r"\1", value.strip())


def _labeled_value(text: str, labels: List[str]) -> str:
    for label in labels:
        pattern = r"(?im)^\s*{}\s*[:=：]\s*(\S+)\s*$".format(re.escape(label))
        match = re.search(pattern, text)
        if match:
            return _unescape_markdown_secret(match.group(1))
    return ""


def _value_near_label(text: str, labels: List[str]) -> str:
    """Read a secret from a labeled line or the next two non-empty lines."""
    lines = text.splitlines()
    lowered_labels = [label.casefold() for label in labels]
    uuid_pattern = re.compile(
        r"(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"
    )
    for index, line in enumerate(lines):
        if not any(label in line.casefold() for label in lowered_labels):
            continue
        nearby = "\n".join(lines[index : min(index + 3, len(lines))])
        uuid_match = uuid_pattern.search(nearby)
        if uuid_match:
            return uuid_match.group(0)
        inline = re.search(r"[:=]\s*([^\s`|]+)", line)
        if inline:
            return _unescape_markdown_secret(inline.group(1))
    return ""


def load_socrata_app_token(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> str:
    environment = os.environ if environ is None else environ
    configured = str(environment.get("SOCRATA_APP_TOKEN", "")).strip()
    if configured:
        return configured
    text = _read_private_text(repo_root / "Latin_America" / "Sources" / "LA_API.md")
    return _labeled_value(text, ["APP Token", "SOCRATA_APP_TOKEN"])


def load_ocm_api_key(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> str:
    environment = os.environ if environ is None else environ
    configured = str(environment.get("OCM_API_KEY", "")).strip()
    if configured:
        return configured
    labels = ["OCM_API_KEY", "Open Charge Map API Key", "OCM API Key", "Open Charge Map", "OCM"]
    for private_path in (
        repo_root / "Latin_America" / "Sources" / "LA_API.md",
        repo_root / "API.md",
    ):
        text = _read_private_text(private_path)
        configured = _labeled_value(text, labels) or _value_near_label(text, labels)
        if configured:
            return configured
    return ""


def load_google_geocoding_keys(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> List[str]:
    environment = os.environ if environ is None else environ
    env_keys: List[str] = []
    for name, value in sorted(environment.items()):
        if name == "GOOGLE_GEOCODING_API_KEY" or name.startswith("GOOGLE_GEOCODING_"):
            candidate = str(value).strip()
            if candidate and candidate not in env_keys:
                env_keys.append(candidate)
    if env_keys:
        return env_keys

    text = _read_private_text(repo_root / "API.md")
    section_match = re.search(
        r"(?ims)^\s*1\.2\.geocoding\s*$"
        r"([\s\S]*?)(?=^\s*1\.2\.1\s+places\s+text\s+search\s*$|^\s*1\.[13]\.|\Z)",
        text,
    )
    section = section_match.group(1) if section_match else ""
    keys = [
        _unescape_markdown_secret(match.group(0))
        for match in re.finditer(r"AIza[0-9A-Za-z_\\-]{20,}", section)
    ]
    keys = list(dict.fromkeys(keys))
    if keys:
        return keys

    general_match = re.search(
        r"(?ims)^\s*1\.1\.general\s*$([\s\S]*?)(?=^\s*1\.[23]\.|\Z)",
        text,
    )
    general = general_match.group(1) if general_match else ""
    return list(
        dict.fromkeys(
            _unescape_markdown_secret(match.group(0))
            for match in re.finditer(r"AIza[0-9A-Za-z_\\-]{20,}", general)
        )
    )


def load_google_places_keys(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> List[str]:
    environment = os.environ if environ is None else environ
    env_keys: List[str] = []
    for name, value in sorted(environment.items()):
        if name == "GOOGLE_PLACES_API_KEY" or name.startswith("GOOGLE_PLACES_"):
            candidate = str(value).strip()
            if candidate and candidate not in env_keys:
                env_keys.append(candidate)
    if env_keys:
        return env_keys

    text = _read_private_text(repo_root / "API.md")
    section_match = re.search(
        r"(?ims)^\s*1\.2\.1\s+places\s+text\s+search\s*$"
        r"([\s\S]*?)(?=^\s*1\.3\.distance\s*$|\Z)",
        text,
    )
    section = section_match.group(1) if section_match else ""
    return list(
        dict.fromkeys(
            _unescape_markdown_secret(match.group(0))
            for match in re.finditer(r"AIza[0-9A-Za-z_\\-]{20,}", section)
        )
    )


def load_lta_datamall_account_key(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> str:
    environment = os.environ if environ is None else environ
    configured = str(environment.get("LTA_DATAMALL_ACCOUNT_KEY", "")).strip()
    if configured:
        return configured
    text = _read_private_text(
        repo_root / "Southeast_Asia" / "Sources" / "SE_API.md"
    )
    return _labeled_value(
        text,
        [
            "API Account Key",
            "LTA_DATAMALL_ACCOUNT_KEY",
            "Singapore LTA DataMall AccountKey",
        ],
    )


def load_onemap_token(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> str:
    environment = os.environ if environ is None else environ
    configured = str(environment.get("ONEMAP_TOKEN", "")).strip()
    if configured:
        return configured
    text = _read_private_text(
        repo_root / "Southeast_Asia" / "Sources" / "SE_API.md"
    )
    match = re.search(
        r"(?ims)^\s*2\.\s*Singapore\s+OneMap\s*$"
        r"([\s\S]*?)(?=^\s*\d+\.\s|\Z)",
        text,
    )
    section = match.group(1) if match else ""
    token = re.search(r"(?m)^\s*(eyJ[A-Za-z0-9._\-]+)\s*$", section)
    return token.group(1).strip() if token else ""


def load_fsq_api_key(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> str:
    environment = os.environ if environ is None else environ
    configured = str(
        environment.get("FSQ_PLACES_API_KEY")
        or environment.get("FOURSQUARE_API_KEY")
        or ""
    ).strip()
    if configured:
        return configured
    text = _read_private_text(repo_root / "API.md")
    section_match = re.search(
        r"(?ims)^\s*///5\.FourSquare\s*$([\s\S]*?)(?=^\s*///\d+\.|\Z)",
        text,
    )
    section = section_match.group(1) if section_match else ""
    match = re.search(r"(?i)\bkey\d*\s*[：:=]\s*([A-Za-z0-9._\-]{20,})", section)
    return _unescape_markdown_secret(match.group(1)) if match else ""


def load_fsq_iceberg_token(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> str:
    """Load the FSQ OS Iceberg JWT separately from the Places service key."""
    environment = os.environ if environ is None else environ
    configured = str(
        environment.get("FSQ_OS_ICEBERG_TOKEN")
        or environment.get("FOURSQUARE_ICEBERG_TOKEN")
        or ""
    ).strip()
    if configured:
        return configured
    text = _read_private_text(repo_root / "API.md")
    section_match = re.search(
        r"(?ims)^\s*///5\.FourSquare\s*$([\s\S]*?)(?=^\s*///\d+\.|\Z)",
        text,
    )
    section = section_match.group(1) if section_match else ""
    match = re.search(
        r"(?<![A-Za-z0-9_-])"
        r"([A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,})"
        r"(?![A-Za-z0-9_-])",
        section,
    )
    return _unescape_markdown_secret(match.group(1)) if match else ""


def _clean_markdown_secret(value: str) -> str:
    cleaned = re.sub(r"\s*<!--.*?-->\s*$", "", value.strip()).strip()
    pairs = {"`": "`", '"': '"', "'": "'", "“": "”", "‘": "’"}
    if len(cleaned) >= 2 and cleaned[0] in pairs and cleaned[-1] == pairs[cleaned[0]]:
        cleaned = cleaned[1:-1].strip()
    cleaned = "".join(
        character
        for character in cleaned
        if unicodedata.category(character) != "Cf"
    )
    return cleaned.strip()


def load_nobil_api_key(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> str:
    """Load the static NOBIL v3 key without confusing it with other EU keys."""
    environment = os.environ if environ is None else environ
    configured = str(environment.get("NOBIL_API_KEY", "")).strip()
    if configured:
        return configured

    text = _read_private_text(repo_root / "EU" / "Sources" / "EU_API.md")
    explicit_pattern = re.compile(
        r"(?im)^\s*NOBIL[\s_-]*(?:API[\s_-]*)?"
        r"(?:Key|密钥)\s*[:：=]\s*(.+?)\s*$"
    )
    explicit = [
        _clean_markdown_secret(match.group(1))
        for match in explicit_pattern.finditer(text)
    ]

    section_values: List[str] = []
    in_nobil_section = False
    section_heading = re.compile(
        r"^(?:#{1,6}\s*|\d+\s*[.)、._-]\s*)?"
        r"NOBIL(?:\s+API)?\s*$",
        re.IGNORECASE,
    )
    generic_pattern = re.compile(
        r"^(?:API[\s_-]*)?(?:Key|密钥)\s*[:：=]\s*(.+?)\s*$",
        re.IGNORECASE,
    )
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if line.startswith("#") or section_heading.match(line):
            in_nobil_section = bool(section_heading.match(line))
            continue
        if in_nobil_section:
            match = generic_pattern.match(line)
            if match:
                section_values.append(_clean_markdown_secret(match.group(1)))

    candidates = explicit or section_values
    valid = [
        value
        for value in candidates
        if len(value) >= 8 and not any(character.isspace() for character in value)
    ]
    unique = list(dict.fromkeys(valid))
    if len(unique) > 1:
        raise ValueError("Multiple different NOBIL API keys found")
    return unique[0] if unique else ""


_GRIDSERVE_PLACEHOLDERS = {
    "YOUR_API_KEY",
    "<API_KEY>",
    "<YOUR_API_KEY>",
    "REPLACE_ME",
    "CHANGEME",
    "XXXXXXXX",
    "********",
}


def _gridserve_candidate(value: str) -> str:
    cleaned = _clean_markdown_secret(value).rstrip("|").strip()
    upper = cleaned.upper()
    if not cleaned or upper in _GRIDSERVE_PLACEHOLDERS:
        return ""
    if set(cleaned) <= {"*", "x", "X", "-", "_"}:
        return ""
    if len(cleaned) < 8 or any(character.isspace() for character in cleaned):
        return ""
    return cleaned


def load_gridserve_api_key(
    repo_root: Path, environ: Optional[Mapping[str, str]] = None
) -> str:
    """Load one GRIDSERVE OCPI key and fail closed on ambiguity.

    ``GRIDVERSE`` is accepted only as a compatibility label for the user's
    documented typo.  The parser never searches for a generic API key outside
    a GRIDSERVE-labelled section.
    """

    environment = os.environ if environ is None else environ
    env_values = {
        _gridserve_candidate(str(environment.get(name, "")))
        for name in ("GRIDSERVE_API_KEY", "GRIDVERSE_API_KEY")
        if str(environment.get(name, "")).strip()
    }
    env_values.discard("")
    if len(env_values) > 1:
        raise CredentialError("Multiple different GRIDSERVE environment keys found")
    if env_values:
        return next(iter(env_values))

    private_path = (
        repo_root
        / "Non_EU_European_countries"
        / "Sources"
        / "NEU_API.md"
    )
    if not private_path.is_file():
        raise CredentialError("NEU_API.md is not mounted at the expected path")
    try:
        text = private_path.read_text(encoding="utf-8-sig")
    except OSError as exc:
        raise CredentialError("NEU_API.md could not be read") from exc

    heading_re = re.compile(
        r"(?im)^(?:#{1,6}\s*|\d+\s*[.)、._-]\s*)"
        r"GRID(?:SERVE|VERSE)(?:\s+API)?\s*$"
    )
    headings = list(heading_re.finditer(text))
    sections: List[str] = []
    for heading in headings:
        start = heading.end()
        next_heading = re.search(
            r"(?m)^(?:#{1,6}\s+|\d+\s*[.)、._-]\s*)", text[start:]
        )
        end = start + next_heading.start() if next_heading else len(text)
        sections.append(text[start:end])

    search_spaces = sections or [text]
    patterns = [
        re.compile(
            r"(?im)^\s*(?:[-*]\s*)?(?:`)?"
            r"GRIDSERVE(?:_API)?_?KEY(?:`)?\s*[:=：]\s*"
            r"(?P<value>[^\s`|]+)"
        ),
        re.compile(
            r"(?im)^\s*(?:[-*]\s*)?(?:`)?"
            r"GRIDVERSE(?:_API)?_?KEY(?:`)?\s*[:=：]\s*"
            r"(?P<value>[^\s`|]+)"
        ),
        re.compile(
            r"(?im)^\s*(?:[-*]\s*)?(?:`)?"
            r"ec-subscription-key(?:`)?\s*[:=：]\s*"
            r"(?P<value>[^\s`|]+)"
        ),
        re.compile(
            r"(?im)^\s*\|\s*GRID(?:SERVE|VERSE)\s*\|"
            r"\s*(?P<value>[^|]+?)\s*\|"
        ),
        # A generic Key label is acceptable only inside an explicitly named
        # GRIDSERVE/GRIDVERSE heading section.
        re.compile(
            r"(?im)^\s*(?:[-*]\s*)?(?:API\s*)?Key\s*[:=：]\s*"
            r"(?P<value>[^\s`|]+)"
        ),
    ]
    values = set()
    for space in search_spaces:
        for pattern in patterns:
            if pattern is patterns[-1] and not sections:
                continue
            for match in pattern.finditer(space):
                candidate = _gridserve_candidate(match.group("value"))
                if candidate:
                    values.add(candidate)

    if not values:
        raise CredentialError(
            "No valid GRIDSERVE/ec-subscription-key entry found in NEU_API.md"
        )
    if len(values) != 1:
        raise CredentialError(
            "Multiple different GRIDSERVE key candidates found; no request is allowed"
        )
    return next(iter(values))


def credential_inventory(repo_root: Path) -> Dict[str, int]:
    return {
        "google_geocoding_key_count": len(load_google_geocoding_keys(repo_root)),
        "google_places_key_count": len(load_google_places_keys(repo_root)),
        "socrata_app_token_count": int(bool(load_socrata_app_token(repo_root))),
        "ocm_api_key_count": int(bool(load_ocm_api_key(repo_root))),
        "fsq_places_api_key_count": int(bool(load_fsq_api_key(repo_root))),
        "fsq_os_iceberg_token_count": int(
            bool(load_fsq_iceberg_token(repo_root))
        ),
        "nobil_api_key_count": int(bool(load_nobil_api_key(repo_root))),
        "gridserve_api_key_count": int(bool(load_gridserve_api_key(repo_root))),
        "lta_datamall_key_count": int(bool(load_lta_datamall_account_key(repo_root))),
        "onemap_token_count": int(bool(load_onemap_token(repo_root))),
    }
