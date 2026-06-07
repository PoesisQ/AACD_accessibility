from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, List


SECTION_HEADERS = {
    "general": "1.1.general",
    "geocoding": "1.2.geocoding",
    "distance": "1.3.distance",
}

ENV_NAMES = {
    "general": {
        "active": ("GOOGLE_GENERAL_API_KEYS", "GOOGLE_GENERAL_API_KEY"),
        "reserve": ("GOOGLE_GENERAL_API_RESERVE_KEYS", "GOOGLE_GENERAL_API_RESERVE_KEY"),
        "disabled": ("GOOGLE_GENERAL_API_DISABLED_KEYS",),
        "reserve_count": "GOOGLE_GENERAL_KEY_RESERVE_COUNT",
    },
    "geocoding": {
        "active": ("GOOGLE_GEOCODING_API_KEYS", "GOOGLE_GEOCODING_API_KEY"),
        "reserve": ("GOOGLE_GEOCODING_API_RESERVE_KEYS", "GOOGLE_GEOCODING_API_RESERVE_KEY"),
        "disabled": ("GOOGLE_GEOCODING_API_DISABLED_KEYS",),
        "reserve_count": "GOOGLE_GEOCODING_KEY_RESERVE_COUNT",
    },
    "distance": {
        "active": ("GOOGLE_DISTANCE_API_KEYS", "GOOGLE_DISTANCE_API_KEY"),
        "reserve": ("GOOGLE_DISTANCE_API_RESERVE_KEYS", "GOOGLE_DISTANCE_API_RESERVE_KEY"),
        "disabled": ("GOOGLE_DISTANCE_API_DISABLED_KEYS",),
        "reserve_count": "GOOGLE_DISTANCE_KEY_RESERVE_COUNT",
    },
}


def _dedupe_keep_order(values: List[str]) -> List[str]:
    unique: List[str] = []
    seen = set()
    for value in values:
        if value and value not in seen:
            seen.add(value)
            unique.append(value)
    return unique


def _parse_key_lines(raw_value: str) -> List[str]:
    normalized = raw_value.replace("\r", "\n").replace(",", "\n")
    keys: List[str] = []
    for item in normalized.split("\n"):
        cleaned = item.strip().replace("\\_", "_")
        if cleaned.startswith("AIza"):
            keys.append(cleaned)
    return _dedupe_keep_order(keys)


def _read_env_keys(env_names: tuple[str, ...]) -> List[str]:
    keys: List[str] = []
    for env_name in env_names:
        raw_value = os.environ.get(env_name, "")
        if raw_value.strip():
            keys.extend(_parse_key_lines(raw_value))
    return _dedupe_keep_order(keys)


def _read_reserve_count(env_name: str) -> int:
    raw_value = os.environ.get(env_name, "").strip()
    if not raw_value:
        return 0
    try:
        return max(0, int(raw_value))
    except ValueError:
        return 0


def _read_api_md_section(api_md_path: Path, service: str) -> List[str]:
    section_header = SECTION_HEADERS[service].lower()
    keys: List[str] = []
    in_section = False
    for raw_line in api_md_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        lowered = line.lower()
        if lowered.startswith(section_header):
            in_section = True
            continue
        if in_section and (lowered.startswith("1.") or lowered.startswith("2.") or lowered.startswith("3.") or lowered.startswith("4.") or lowered.startswith("///")):
            break
        if in_section and line.startswith("AIza"):
            keys.append(line.replace("\\_", "_"))
    return _dedupe_keep_order(keys)


def build_key_alias_map(keys: List[str], service: str) -> Dict[str, str]:
    return {key: f"{service}_{index + 1:02d}" for index, key in enumerate(keys)}


def load_google_key_pool(service: str, api_md_path: Path | None = None, allow_general_fallback: bool = False) -> Dict[str, object]:
    normalized_service = service.strip().lower()
    if normalized_service not in ENV_NAMES:
        raise ValueError(f"Unsupported Google key service: {service}")

    env_names = ENV_NAMES[normalized_service]
    active_env_keys = _read_env_keys(env_names["active"])
    reserve_env_keys = _read_env_keys(env_names["reserve"])
    disabled_env_keys = set(_read_env_keys(env_names["disabled"]))
    reserve_count = _read_reserve_count(env_names["reserve_count"])

    source = ""
    section_used = SECTION_HEADERS[normalized_service]
    if active_env_keys or reserve_env_keys:
        source = "environment"
        active_keys = [key for key in active_env_keys if key not in disabled_env_keys]
        reserve_keys = [key for key in reserve_env_keys if key not in disabled_env_keys and key not in active_keys]
        if not active_keys and reserve_keys:
            active_keys = list(reserve_keys)
            reserve_keys = []
    else:
        if api_md_path is None:
            raise FileNotFoundError("API.md path is required when Google keys are not provided by environment variables.")
        if not api_md_path.exists():
            raise FileNotFoundError(f"API.md not found at {api_md_path}")
        source = "api_md"
        all_keys = _read_api_md_section(api_md_path, normalized_service)
        if not all_keys and allow_general_fallback and normalized_service != "general":
            all_keys = _read_api_md_section(api_md_path, "general")
            section_used = SECTION_HEADERS["general"]
        all_keys = [key for key in all_keys if key not in disabled_env_keys]
        if not all_keys:
            raise RuntimeError(f"No Google {normalized_service} API keys were found in {api_md_path.name} under {section_used}.")
        safe_reserve_count = min(max(0, reserve_count), max(0, len(all_keys) - 1))
        if safe_reserve_count > 0:
            active_keys = list(all_keys[:-safe_reserve_count])
            reserve_keys = list(all_keys[-safe_reserve_count:])
        else:
            active_keys = list(all_keys)
            reserve_keys = []

    all_configured = _dedupe_keep_order(active_keys + reserve_keys)
    return {
        "service": normalized_service,
        "source": source,
        "section_used": section_used,
        "active_keys": active_keys,
        "reserve_keys": reserve_keys,
        "all_keys": all_configured,
        "alias_map": build_key_alias_map(all_configured, normalized_service),
        "configured_disabled_key_count": len(disabled_env_keys),
        "requested_reserve_count": reserve_count,
    }
