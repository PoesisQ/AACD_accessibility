from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from charset_normalizer import from_bytes
from shapely.geometry import Point, shape
from shapely.prepared import prep


SENSITIVE_QUERY_KEYS = {
    "apikey",
    "api_key",
    "app_token",
    "key",
    "token",
    "access_token",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def sanitize_url(url: str) -> str:
    parts = urlsplit(url)
    safe_query = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        safe_query.append((key, "<redacted>" if key.lower() in SENSITIVE_QUERY_KEYS else value))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(safe_query), parts.fragment))


def normalize_text(value: Any) -> str:
    text = "" if value is None else str(value)
    text = unicodedata.normalize("NFC", text)
    text = "".join(ch for ch in text if ch in "\t\n\r" or unicodedata.category(ch) != "Cc")
    return re.sub(r"\s+", " ", text.replace("\xa0", " ")).strip()


def atomic_write_text(path: Path, text: str, encoding: str = "utf-8") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding=encoding)
    for attempt in range(4):
        try:
            tmp.replace(path)
            return path
        except PermissionError:
            time.sleep(0.2 * (attempt + 1))
    fallback = path.with_name(path.stem + "_rebuilt" + path.suffix)
    tmp.replace(fallback)
    return fallback


def atomic_write_json(path: Path, payload: Mapping[str, Any]) -> Path:
    return atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


def write_jsonl(path: Path, rows: Iterable[Mapping[str, Any]]) -> int:
    payload = "".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n" for row in rows)
    atomic_write_text(path, payload)
    return payload.count("\n")


def write_csv(path: Path, fieldnames: Sequence[str], rows: Iterable[Mapping[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    count = 0
    with tmp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fieldnames), extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
            count += 1
    for attempt in range(4):
        try:
            tmp.replace(path)
            return count
        except PermissionError:
            time.sleep(0.2 * (attempt + 1))
    fallback = path.with_name(path.stem + "_rebuilt" + path.suffix)
    tmp.replace(fallback)
    return count


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def schema_hash(fieldnames: Sequence[str]) -> str:
    normalized = "\n".join(normalize_text(name).lower() for name in fieldnames)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def detect_text_encoding(data: bytes) -> Tuple[str, float]:
    if data.startswith(b"\xef\xbb\xbf"):
        return "utf-8-sig", 1.0
    match = from_bytes(data).best()
    if match is None or not match.encoding:
        return "utf-8", 0.0
    confidence = 1.0 - float(getattr(match, "percent_chaos", 100.0)) / 100.0
    return match.encoding, max(0.0, min(1.0, confidence))


def sniff_csv(data: bytes) -> Tuple[str, float, str]:
    encoding, confidence = detect_text_encoding(data)
    text = data.decode(encoding, errors="replace")
    try:
        delimiter = csv.Sniffer().sniff(text[:65536], delimiters=",;\t|").delimiter
    except csv.Error:
        delimiter = ","
    return encoding, confidence, delimiter


def load_boundary(boundary_path: Path):
    payload = json.loads(boundary_path.read_text(encoding="utf-8-sig"))
    if payload.get("type") == "FeatureCollection":
        geometries = [shape(feature["geometry"]) for feature in payload.get("features", []) if feature.get("geometry")]
        if not geometries:
            raise ValueError("Boundary has no geometries: {}".format(boundary_path))
        from shapely.ops import unary_union

        geometry = unary_union(geometries)
    elif payload.get("type") == "Feature":
        geometry = shape(payload["geometry"])
    else:
        geometry = shape(payload)
    return geometry


def validate_coordinates(
    rows: List[Dict[str, Any]],
    boundary_path: Optional[Path],
    lon_field: str = "station_lon",
    lat_field: str = "station_lat",
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    accepted: List[Dict[str, Any]] = []
    address_only: List[Dict[str, Any]] = []
    rejected: List[Dict[str, Any]] = []
    prepared = prep(load_boundary(boundary_path)) if boundary_path and boundary_path.exists() else None
    for row in rows:
        lon_value = row.get(lon_field)
        lat_value = row.get(lat_field)
        if lon_value in ("", None) or lat_value in ("", None):
            address_only.append(row)
            continue
        try:
            lon = float(str(lon_value).replace(",", "."))
            lat = float(str(lat_value).replace(",", "."))
        except (TypeError, ValueError):
            rejected.append(dict(row, coordinate_rejection_reason="non_numeric"))
            continue
        if not (-180 <= lon <= 180 and -90 <= lat <= 90):
            rejected.append(dict(row, coordinate_rejection_reason="invalid_range"))
            continue
        if prepared is not None and not prepared.covers(Point(lon, lat)):
            rejected.append(dict(row, coordinate_rejection_reason="outside_adm0"))
            continue
        normalized = dict(row)
        normalized[lon_field] = lon
        normalized[lat_field] = lat
        accepted.append(normalized)
    return accepted, address_only, rejected


def git_commit_or_unknown(repo_root: Path) -> str:
    head = repo_root / ".git" / "HEAD"
    if not head.exists():
        return "unknown"
    try:
        value = head.read_text(encoding="utf-8").strip()
        if value.startswith("ref: "):
            ref = repo_root / ".git" / value[5:]
            return ref.read_text(encoding="utf-8").strip() if ref.exists() else "unknown"
        return value
    except OSError:
        return "unknown"


def env_configured(name: str) -> bool:
    return bool(os.environ.get(name, "").strip())
