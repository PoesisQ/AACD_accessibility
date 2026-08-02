"""Shared, scope-manifest-driven helpers for geospatial asset governance."""

from __future__ import annotations

import csv
import json
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple


STATION_LOCATION_MANIFEST_FIELDS = (
    "country_code", "station_type", "source_name", "raw_source_path", "source_standardized_path",
    "source_row_count", "accepted_coordinate_rows", "rejected_coordinate_rows", "address_only_pending_rows",
    "dedup_audit_path", "merged_station_table_path", "geocode_status", "updated_at_utc", "notes",
)


def timestamp_utc() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def repo_relative(path: Path, repo_root: Path) -> str:
    try:
        return path.resolve().relative_to(repo_root.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def read_csv_rows(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        return list(csv.DictReader(handle))


def valid_coordinate(row: Dict[str, str]) -> bool:
    try:
        lon = float(str(row.get("station_lon", "")).strip())
        lat = float(str(row.get("station_lat", "")).strip())
    except (TypeError, ValueError):
        return False
    return -180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0


def scope_rows(path: Path) -> List[Dict[str, str]]:
    rows = read_csv_rows(path)
    if not rows:
        raise ValueError(f"Scope manifest is empty or missing: {path}")
    fields = set(rows[0])
    if {"country_code", "station_type"}.issubset(fields):
        country_field = "country_code"
        station_field = "station_type"
    elif {"country_iso3", "facility_type"}.issubset(fields):
        country_field = "country_iso3"
        station_field = "facility_type"
    else:
        raise ValueError(
            "Scope manifest must contain country_code/station_type or "
            "country_iso3/facility_type."
        )
    seen: Set[Tuple[str, str]] = set()
    cleaned: List[Dict[str, str]] = []
    for row in rows:
        country_code = str(row.get(country_field, "")).strip().upper()
        station_type = str(row.get(station_field, "")).strip().upper()
        if not country_code or not station_type:
            raise ValueError("Scope manifest contains a blank country_code or station_type.")
        key = (country_code, station_type)
        if key in seen:
            raise ValueError(f"Scope manifest contains duplicate task key: {country_code}_{station_type}")
        seen.add(key)
        normalized = dict(row)
        normalized["country_code"] = country_code
        normalized["station_type"] = station_type
        cleaned.append(normalized)
    return cleaned


def write_text_resilient(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    last_error: Optional[PermissionError] = None
    for target in (path, path.with_name(f"{path.stem}_rebuilt{path.suffix}")):
        temporary = target.with_suffix(target.suffix + ".tmp")
        for _ in range(3):
            try:
                temporary.write_text(text, encoding="utf-8")
                temporary.replace(target)
                return target
            except PermissionError as exc:
                last_error = exc
                time.sleep(1.0)
    if last_error is not None:
        raise last_error
    return path


def write_json_resilient(path: Path, payload: Dict[str, object]) -> Path:
    return write_text_resilient(path, json.dumps(payload, ensure_ascii=False, indent=2))


def write_csv_resilient(path: Path, fields: Sequence[str], rows: Sequence[Dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    last_error: Optional[PermissionError] = None
    for target in (path, path.with_name(f"{path.stem}_rebuilt{path.suffix}")):
        temporary = target.with_suffix(target.suffix + ".tmp")
        for _ in range(3):
            try:
                with temporary.open("w", newline="", encoding="utf-8-sig") as handle:
                    writer = csv.DictWriter(handle, fieldnames=list(fields), extrasaction="ignore")
                    writer.writeheader()
                    writer.writerows(rows)
                temporary.replace(target)
                return target
            except PermissionError as exc:
                last_error = exc
                time.sleep(1.0)
    if last_error is not None:
        raise last_error
    return path


def backup_generated_file(path: Path, overwrite: bool) -> Optional[Path]:
    if not path.exists():
        return None
    if not overwrite:
        raise FileExistsError(f"Generated output exists: {path}. Use --overwrite to retain a timestamped backup.")
    backup = path.with_name(f"{path.stem}.backup_{timestamp_utc().replace(':', '-')}{path.suffix}")
    shutil.copy2(path, backup)
    return backup


def source_table_paths(station_dir: Path, country_code: str, station_type: str) -> List[Path]:
    merged_name = f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"
    pattern = f"stations_{country_code.lower()}_{station_type.lower()}_*_standardized.csv"
    return sorted(path for path in station_dir.glob(pattern) if path.name != merged_name)
