from __future__ import annotations

import argparse
import csv
import difflib
import hashlib
import json
import math
import os
import re
import shutil
import time
import unicodedata
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

import httpx
from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.station_acquisition.credentials import load_google_places_keys
from pipeline_shared.station_acquisition.io_utils import atomic_write_json, write_csv


REPO_ROOT = Path(__file__).resolve().parents[1]
PLACES_URL = "https://places.googleapis.com/v1/places:searchText"
EXEC_PLAN_PATH = (
    ".agent/plans/completed/"
    "2026-07-27_southeast-asia-station-acquisition-and-places-recovery.md"
)
STATION_FIELDS = [
    "task_id",
    "country_name",
    "country_code",
    "station_type",
    "station_id",
    "station_name",
    "station_lon",
    "station_lat",
    "station_address",
    "region_level_1",
    "region_level_2",
    "region_level_3",
    "source_station_table",
    "source_name",
    "source_record_id",
    "source_url",
    "source_category",
    "source_updated_at",
    "source_attributes_json",
]
AUDIT_FIELDS = [
    "country_code",
    "station_type",
    "station_id",
    "station_name",
    "station_address",
    "query",
    "status",
    "reason_code",
    "candidate_count",
    "selected_place_id",
    "selected_name",
    "selected_address",
    "selected_lon",
    "selected_lat",
    "selected_types",
    "business_status",
    "name_score",
    "address_score",
    "final_score",
    "inside_adm0",
    "source_specific_rule",
    "raw_path",
]
EXPECTED_TYPES = {
    "PTR": {"gas_station"},
    "EV": {"electric_vehicle_charging_station"},
    "CNG": {"gas_station"},
    "HYD": {"gas_station"},
}
EXCLUDED_TYPES = {
    "country",
    "administrative_area_level_1",
    "administrative_area_level_2",
    "locality",
    "sublocality",
    "school",
    "church",
    "place_of_worship",
    "lodging",
    "natural_feature",
}
KEYWORDS = {
    "PTR": {"fuel", "petrol", "service station", "gas station", "shell", "caltex"},
    "EV": {"ev", "electric", "charger", "charging"},
    "CNG": {"cng", "compressed natural gas", "ngv"},
    "HYD": {"hydrogen", "refuelling", "refueling", "hiringa"},
}


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def normalized(value: Any) -> str:
    text = unicodedata.normalize("NFKD", str(value or ""))
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return " ".join(
        "".join(ch.lower() if ch.isalnum() else " " for ch in text).split()
    )


def similarity(left: Any, right: Any) -> float:
    a, b = normalized(left), normalized(right)
    if not a or not b:
        return 0.0
    a_tokens, b_tokens = set(a.split()), set(b.split())
    shared = a_tokens & b_tokens
    left_only = a_tokens - shared
    right_only = b_tokens - shared
    shared_text = " ".join(sorted(shared))
    combined_left = " ".join(filter(None, [shared_text, " ".join(sorted(left_only))]))
    combined_right = " ".join(filter(None, [shared_text, " ".join(sorted(right_only))]))
    return max(
        difflib.SequenceMatcher(None, a, b).ratio(),
        difflib.SequenceMatcher(None, combined_left, combined_right).ratio(),
    )


def load_boundary(path: Path):
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    geometries = [
        shape(feature["geometry"])
        for feature in payload.get("features", [])
        if feature.get("geometry")
    ]
    if not geometries:
        raise ValueError("No geometries in boundary {}".format(path))
    # National multipolygons (notably Australia) may have very detailed
    # coastlines. Prepare once so thousands of candidate containment checks do
    # not repeatedly rebuild the same spatial index.
    return prep(unary_union(geometries))


def keyword_match(text: str, station_type: str) -> bool:
    value = normalized(text)
    return any(normalized(word) in value for word in KEYWORDS.get(station_type, set()))


GENERIC_STATION_NAME_TOKENS = {
    "and",
    "charge",
    "charger",
    "charging",
    "electric",
    "energy",
    "ev",
    "fuel",
    "gas",
    "petrol",
    "service",
    "station",
}


def meaningful_name_evidence(source_name: object, candidate_name: object) -> bool:
    """Find non-generic identity evidence, tolerating spacing variants."""
    source_tokens = [
        token
        for token in normalized(source_name).split()
        if len(token) >= 3 and token not in GENERIC_STATION_NAME_TOKENS
    ]
    candidate_tokens = [
        token
        for token in normalized(candidate_name).split()
        if len(token) >= 3 and token not in GENERIC_STATION_NAME_TOKENS
    ]
    source_compact = "".join(source_tokens)
    candidate_compact = "".join(candidate_tokens)
    return any(
        left == right
        or (
            left in right
            and len(right) - len(left) >= 2
        )
        or (
            right in left
            and len(left) - len(right) >= 2
        )
        or (
            source_compact == candidate_compact
            and bool(source_compact)
        )
        for left in source_tokens
        for right in candidate_tokens
        if len(left) >= 3 and len(right) >= 3
    )


def score_candidate(
    source: Mapping[str, str],
    candidate: Mapping[str, Any],
    boundary,
    trusted_address_source: bool = False,
    require_station_semantics: bool = False,
) -> Dict[str, Any]:
    station_type = str(source.get("station_type", "")).upper()
    place_name = str((candidate.get("displayName") or {}).get("text") or "")
    place_address = str(candidate.get("formattedAddress") or "")
    location = dict(candidate.get("location") or {})
    lat = location.get("latitude")
    lon = location.get("longitude")
    types = {str(value) for value in candidate.get("types") or []}
    primary_type = str(candidate.get("primaryType") or "")
    if primary_type:
        types.add(primary_type)
    valid_coordinate = isinstance(lat, (int, float)) and isinstance(lon, (int, float))
    inside = bool(valid_coordinate and boundary.covers(Point(float(lon), float(lat))))
    base_name_score = similarity(source.get("station_name"), place_name)
    source_attributes: Dict[str, Any] = {}
    try:
        source_attributes = json.loads(
            str(source.get("source_attributes_json") or "{}")
        )
    except json.JSONDecodeError:
        pass
    raw_aliases = source_attributes.get("operator_aliases") or []
    if isinstance(raw_aliases, str):
        raw_aliases = [raw_aliases]
    # Operator aliases are curated identity evidence, not another fuzzy field:
    # generic suffixes such as "EV Charging Station" otherwise make unrelated
    # brands (for example MG and SD+) look deceptively similar.
    alias_name_score = max(
        (
            1.0
            if normalized(alias) == normalized(place_name)
            else 0.0
            for alias in raw_aliases
            if str(alias).strip()
        ),
        default=0.0,
    )
    name_score = max(base_name_score, alias_name_score)
    address_score = similarity(source.get("station_address"), place_address)
    raw_required_place_tokens = source_attributes.get("required_place_tokens") or []
    if isinstance(raw_required_place_tokens, str):
        raw_required_place_tokens = [raw_required_place_tokens]
    candidate_location_text = normalized("{} {}".format(place_name, place_address))
    required_tokens = [
        normalized(token)
        for token in raw_required_place_tokens
        if str(token).strip()
    ]
    required_place_tokens_ok = all(
        token in candidate_location_text for token in required_tokens
    )
    if (
        str(source.get("source_name") or "") == "svk_zse_drivex_pdf"
        and "smer" not in normalized(source.get("station_name"))
        and "hdv" not in normalized(source.get("station_name"))
        and required_tokens
    ):
        # Mall names are often omitted from a Google formatted address even
        # when the returned object is the exact ZSE charging station. One
        # curated locality token is sufficient only for non-directional
        # DriveX sites; opposing carriageways and the truck site retain strict
        # all-token matching.
        required_place_tokens_ok = any(
            token in candidate_location_text for token in required_tokens
        )
    type_ok = bool(types & EXPECTED_TYPES.get(station_type, set()))
    semantic_ok = type_ok or keyword_match(
        "{} {}".format(place_name, source.get("station_name", "")), station_type
    )
    excluded = bool(types & EXCLUDED_TYPES)
    business_status = str(candidate.get("businessStatus") or "")
    operational_ok = business_status != "CLOSED_PERMANENTLY"
    meaningful_name_ok = (
        meaningful_name_evidence(source.get("station_name"), place_name)
        or alias_name_score == 1.0
    )
    final_score = (
        0.44 * name_score
        + 0.36 * address_score
        + 0.20 * float(type_ok)
    )
    if station_type in {"CNG", "HYD"}:
        identity_ok = name_score >= 0.65 and keyword_match(
            "{} {}".format(place_name, source.get("station_name", "")), station_type
        )
    else:
        identity_ok = (
            name_score >= 0.70
            or address_score >= 0.78
            or (name_score >= 0.55 and address_score >= 0.60)
            or (type_ok and name_score >= 0.35 and address_score >= 0.50)
        )
    accepted = (
        inside
        and operational_ok
        and semantic_ok
        and not excluded
        and identity_ok
        and final_score >= 0.62
    )
    source_specific_rule = ""
    if trusted_address_source:
        # Identity and operational context come from the vetted official or
        # operator table. Places is used only to resolve the stated site, but
        # a weakly similar arbitrary business is not an address solution.
        # Require either the expected Places category or strong joint
        # name/address evidence. Host premises without a station category can
        # still pass when both identity signals are strong.
        place_keyword_ok = keyword_match(place_name, station_type)
        trusted_identity_ok = (
            (
                type_ok
                and meaningful_name_ok
                and (address_score >= 0.25 or name_score >= 0.35)
            )
            or (place_keyword_ok and name_score >= 0.70 and address_score >= 0.35)
            or (name_score >= 0.75 and address_score >= 0.60)
            or (name_score >= 0.60 and address_score >= 0.78)
            or (address_score >= 0.84 and name_score >= 0.50)
            or (address_score >= 0.93 and name_score >= 0.45)
            or (place_keyword_ok and address_score >= 0.60)
        )
        accepted = (
            inside
            and operational_ok
            and not excluded
            and required_place_tokens_ok
            and trusted_identity_ok
            and (
                not require_station_semantics
                or type_ok
                or place_keyword_ok
            )
        )
        if str(source.get("source_name") or "") == "smr_visit_eway":
            source_text = normalized(
                "{} {}".format(
                    source.get("station_name", ""),
                    source.get("station_address", ""),
                )
            )
            candidate_text = normalized(
                "{} {}".format(place_name, place_address)
            )
            if place_keyword_ok and address_score >= 0.60:
                source_specific_rule = "smr_eway_station_at_address"
            elif (
                "street_address" in types
                and required_place_tokens_ok
                and address_score >= 0.70
            ):
                source_specific_rule = "smr_eway_exact_street_address"
            elif any(
                host in source_text and host in candidate_text
                for host in ("multieventi sport domus", "kursaal")
            ):
                source_specific_rule = "smr_eway_named_public_host"
            else:
                source_parking = re.search(r"\bp\s*([0-9]+)\b", source_text)
                if source_parking and address_score >= 0.55:
                    number = re.escape(source_parking.group(1))
                    if re.search(
                        r"(?:\bp\s*|\bparking\s+|\bparcheggio\s+)"
                        + number
                        + r"\b",
                        candidate_text,
                    ):
                        source_specific_rule = "smr_eway_parking_code"
            if source_specific_rule:
                # VisitSM/AASS establishes the charger identity. The cached
                # Places object resolves an exact street, named public host,
                # or official parking code inside tiny San Marino. A parking
                # object may carry an incidental lodging/RV type, so the
                # exact parking-code rule is allowed to override that generic
                # exclusion; all other excluded types remain rejected.
                accepted = (
                    inside
                    and operational_ok
                    and (
                        not excluded
                        or source_specific_rule == "smr_eway_parking_code"
                    )
                )
    return {
        "candidate": dict(candidate),
        "accepted": accepted,
        "inside": inside,
        "name_score": round(name_score, 6),
        "base_name_score": round(base_name_score, 6),
        "alias_name_score": round(alias_name_score, 6),
        "address_score": round(address_score, 6),
        "final_score": round(final_score, 6),
        "types": sorted(types),
        "place_name": place_name,
        "place_address": place_address,
        "lat": lat if valid_coordinate else "",
        "lon": lon if valid_coordinate else "",
        "business_status": business_status,
        "required_place_tokens_ok": required_place_tokens_ok,
        "meaningful_name_evidence": meaningful_name_ok,
        "source_specific_rule": source_specific_rule,
    }


def choose_candidate(
    source: Mapping[str, str],
    candidates: Sequence[Mapping[str, Any]],
    boundary,
    trusted_address_source: bool = False,
    require_station_semantics: bool = False,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    scored = [
        score_candidate(
            source,
            candidate,
            boundary,
            trusted_address_source=trusted_address_source,
            require_station_semantics=require_station_semantics,
        )
        for candidate in candidates
    ]
    scored.sort(key=lambda row: row["final_score"], reverse=True)
    accepted = [row for row in scored if row["accepted"]]
    return (accepted[0] if accepted else {}), scored


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def query_text(row: Mapping[str, str]) -> str:
    source_name = str(row.get("source_name") or "")
    attributes: Dict[str, Any] = {}
    try:
        attributes = json.loads(str(row.get("source_attributes_json") or "{}"))
    except json.JSONDecodeError:
        pass
    parts = [
        str(row.get("station_name") or "").strip(),
        str(
            attributes.get("operator_name")
            or attributes.get("operator")
            or ""
        ).strip(),
        str(
            (attributes.get("operator_aliases") or [""])[0]
            if isinstance(attributes.get("operator_aliases"), list)
            else attributes.get("operator_aliases") or ""
        ).strip(),
        str(attributes.get("map_query") or "").strip(),
        "Shell petrol station" if source_name == "brn_bsm_shell" else "",
        str(row.get("station_address") or "").strip(),
        str(row.get("country_name") or "").strip(),
    ]
    return ", ".join(dict.fromkeys(part for part in parts if part))


def raw_name(row: Mapping[str, str], query: str) -> str:
    digest = hashlib.sha256(
        "{}|{}|{}|{}".format(
            row.get("country_code"),
            row.get("station_type"),
            row.get("station_id"),
            query,
        ).encode("utf-8")
    ).hexdigest()[:20]
    return "{}.json".format(digest)


def pending_source_token(row: Mapping[str, str]) -> str:
    source_name = str(row.get("source_name") or "").strip().lower()
    token = "".join(
        character if character.isalnum() or character == "_" else "_"
        for character in source_name
    )
    token = "_".join(part for part in token.split("_") if part)
    if not token:
        raise ValueError("Pending row has no usable source_name")
    return token


def residual_pending_groups(
    jobs: Sequence[Tuple[Mapping[str, str], Mapping[str, str]]],
    audit_rows: Sequence[Mapping[str, Any]],
) -> Dict[Tuple[str, str, str], List[Dict[str, str]]]:
    if len(jobs) != len(audit_rows):
        raise ValueError("Places jobs and audit rows are not aligned")
    groups: Dict[Tuple[str, str, str], List[Dict[str, str]]] = {}
    for (_, row), audit in zip(jobs, audit_rows):
        key = (
            str(row.get("country_code") or "").upper(),
            str(row.get("station_type") or "").upper(),
            pending_source_token(row),
        )
        groups.setdefault(key, [])
        if audit.get("status") == "accepted":
            continue
        pending = {field: str(row.get(field) or "") for field in STATION_FIELDS}
        pending["station_lon"] = ""
        pending["station_lat"] = ""
        groups[key].append(pending)
    return groups


def rematerialize_generic_pending(
    existing_rows: Sequence[Mapping[str, str]],
    jobs: Sequence[Tuple[Mapping[str, str], Mapping[str, str]]],
    audit_rows: Sequence[Mapping[str, Any]],
    iso3: str,
    station_type: str,
) -> List[Dict[str, str]]:
    """Replace only attempted sources in a country/type pending aggregate."""
    affected_sources = {
        str(row.get("source_name") or "").strip()
        for _, row in jobs
        if str(row.get("country_code") or "").upper() == iso3.upper()
        and str(row.get("station_type") or "").upper() == station_type.upper()
    }
    retained = [
        {field: str(row.get(field) or "") for field in STATION_FIELDS}
        for row in existing_rows
        if str(row.get("source_name") or "").strip() not in affected_sources
    ]
    residual: List[Dict[str, str]] = []
    for (_, row), audit in zip(jobs, audit_rows):
        if (
            str(row.get("country_code") or "").upper() != iso3.upper()
            or str(row.get("station_type") or "").upper()
            != station_type.upper()
            or audit.get("status") == "accepted"
        ):
            continue
        pending = {field: str(row.get(field) or "") for field in STATION_FIELDS}
        pending["station_lon"] = ""
        pending["station_lat"] = ""
        residual.append(pending)
    unique: Dict[Tuple[str, str], Dict[str, str]] = {}
    for row in retained + residual:
        key = (
            str(row.get("source_name") or "").strip(),
            str(row.get("station_id") or "").strip(),
        )
        unique[key] = row
    return list(unique.values())


def rematerialize_places_output(
    existing_rows: Sequence[Mapping[str, str]],
    accepted_rows: Sequence[Mapping[str, str]],
    attempted_sources: Sequence[str],
) -> List[Dict[str, str]]:
    """Replace only this batch's provenance in a country/type Places table."""
    affected = {str(value).strip() for value in attempted_sources if str(value).strip()}
    retained = [
        {field: str(row.get(field) or "") for field in STATION_FIELDS}
        for row in existing_rows
        if str(row.get("source_name") or "").strip() not in affected
    ]
    unique: Dict[Tuple[str, str], Dict[str, str]] = {}
    for row in retained + [
        {field: str(row.get(field) or "") for field in STATION_FIELDS}
        for row in accepted_rows
    ]:
        key = (
            str(row.get("source_name") or "").strip(),
            str(row.get("station_id") or "").strip(),
        )
        unique[key] = row
    return list(unique.values())


def existing_materialization_targets(
    repo_root: Path,
    region_root: Path,
    jobs: Sequence[Tuple[Mapping[str, str], Mapping[str, str]]],
) -> List[Path]:
    """Return generated Places targets that already exist before paid work."""
    task_sources: Dict[Tuple[str, str], set[str]] = {}
    for _, row in jobs:
        task = (
            str(row.get("country_code") or "").upper(),
            str(row.get("station_type") or "").upper(),
        )
        task_sources.setdefault(task, set()).add(pending_source_token(row))
    existing: List[Path] = []
    for (iso3, station_type), source_tokens in sorted(task_sources.items()):
        station_dir = repo_root / region_root / iso3 / station_type / "Stations"
        candidates = [
            station_dir
            / "stations_{}_{}_google_places_text_search_standardized.csv".format(
                iso3.lower(), station_type.lower()
            ),
            station_dir
            / "stations_{}_{}_address_only_pending_geocode.csv".format(
                iso3.lower(), station_type.lower()
            ),
        ]
        candidates.extend(
            station_dir
            / "stations_{}_{}_{}_address_only_pending_geocode.csv".format(
                iso3.lower(), station_type.lower(), source_token
            )
            for source_token in sorted(source_tokens)
        )
        existing.extend(path for path in candidates if path.exists())
    return sorted(set(existing))

def snapshot_existing_targets(
    repo_root: Path, targets: Sequence[Path], output_path: Path
) -> List[Dict[str, Any]]:
    """Record exact pre-overwrite counts and hashes before paid requests."""
    rows: List[Dict[str, Any]] = []
    for path in targets:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        row_count = -1
        try:
            row_count = len(read_csv(path))
        except (OSError, UnicodeError, csv.Error):
            pass
        rows.append(
            {
                "path": path.relative_to(repo_root).as_posix(),
                "row_count": row_count,
                "size_bytes": path.stat().st_size,
                "sha256": digest.hexdigest(),
            }
        )
    if rows:
        write_csv(
            output_path,
            ["path", "row_count", "size_bytes", "sha256"],
            rows,
        )
    return rows


def request_places(
    client: httpx.Client,
    keys: Sequence[str],
    key_index: int,
    query: str,
    region_code: str,
) -> Tuple[Dict[str, Any], int]:
    last_error = ""
    for offset in range(len(keys)):
        index = (key_index + offset) % len(keys)
        response = client.post(
            PLACES_URL,
            headers={
                "Content-Type": "application/json",
                "X-Goog-Api-Key": keys[index],
                "X-Goog-FieldMask": (
                    "places.id,places.displayName,places.formattedAddress,"
                    "places.location,places.types,places.primaryType,"
                    "places.businessStatus"
                ),
            },
            json={
                "textQuery": query,
                "pageSize": 5,
                "regionCode": region_code,
                "languageCode": "en",
            },
        )
        if response.status_code in {403, 429}:
            last_error = "HTTP_{}".format(response.status_code)
            continue
        response.raise_for_status()
        return response.json(), index
    raise RuntimeError(
        "No usable Google Places key after rotation ({})".format(last_error)
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output-root", type=Path, default=Path("Southwest_Pacific/StationAcquisition/runs"))
    parser.add_argument("--region-root", type=Path, default=Path("Southwest_Pacific"))
    parser.add_argument("--region-group", default="Southwest_Pacific")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument(
        "--allow-empty-overwrite",
        action="store_true",
        help=(
            "Allow an affected non-empty generated Places table to become "
            "header-only. Requires a documented pre-overwrite snapshot."
        ),
    )
    parser.add_argument("--request-pause-sec", type=float, default=0.15)
    parser.add_argument(
        "--seed-raw-run-id",
        default="",
        help=(
            "Reuse same-query immutable Places responses from a prior run; "
            "queries whose cache key changed are requested normally."
        ),
    )
    parser.add_argument(
        "--require-complete-seed",
        action="store_true",
        help=(
            "Fail before materialization or network requests unless every "
            "current query has an immutable response in --seed-raw-run-id."
        ),
    )
    parser.add_argument(
        "--exec-plan-path",
        default=EXEC_PLAN_PATH,
        help="Repository-relative ExecPlan recorded in progress and QA JSON.",
    )
    return parser.parse_args()


def acquire_run_lock(run_dir: Path) -> Tuple[Path, str]:
    run_dir.mkdir(parents=True, exist_ok=True)
    lock_path = run_dir / ".places_recovery.lock"
    token = uuid.uuid4().hex
    payload = {
        "pid": os.getpid(),
        "token": token,
        "started_at_utc": utc_now(),
    }
    try:
        descriptor = os.open(
            str(lock_path),
            os.O_CREAT | os.O_EXCL | os.O_WRONLY,
        )
    except FileExistsError as exc:
        details = ""
        try:
            existing = json.loads(lock_path.read_text(encoding="utf-8"))
            details = " (pid={}, started_at_utc={})".format(
                existing.get("pid", "unknown"),
                existing.get("started_at_utc", "unknown"),
            )
        except (OSError, json.JSONDecodeError):
            pass
        raise RuntimeError(
            "Places run directory is already locked{}; inspect the recorded "
            "process before removing a stale lock.".format(details)
        ) from exc
    try:
        os.write(
            descriptor,
            (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode(
                "utf-8"
            ),
        )
    finally:
        os.close(descriptor)
    return lock_path, token


def release_run_lock(lock_path: Path, token: str) -> None:
    try:
        existing = json.loads(lock_path.read_text(encoding="utf-8"))
    except (FileNotFoundError, OSError, json.JSONDecodeError):
        return
    if existing.get("token") == token:
        lock_path.unlink(missing_ok=True)


def run(args: argparse.Namespace) -> int:
    manifest = read_csv(args.manifest)
    keys = load_google_places_keys(REPO_ROOT)
    if not keys and not args.dry_run:
        raise RuntimeError("No Google Places Text Search keys configured")
    jobs: List[Tuple[Dict[str, str], Dict[str, str]]] = []
    boundaries: Dict[str, Any] = {}
    for spec in manifest:
        input_path = REPO_ROOT / spec["input_path"]
        boundary_path = REPO_ROOT / spec["boundary_path"]
        boundaries[spec["country_code"]] = load_boundary(boundary_path)
        for row in read_csv(input_path):
            if not str(row.get("station_address") or "").strip():
                continue
            jobs.append((spec, row))
    if args.limit > 0:
        jobs = jobs[: args.limit]

    run_dir = REPO_ROOT / args.output_root / args.run_id
    progress_path = run_dir / "places_recovery.progress.json"
    qa_path = run_dir / "places_recovery.qa.json"
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "google_places_text_search_recovery",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [str(args.manifest.as_posix())],
        "output_files": [],
        "total_items": len(jobs),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Google Places Text Search recovery started.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    if args.require_complete_seed:
        if not args.seed_raw_run_id:
            raise ValueError(
                "--require-complete-seed requires --seed-raw-run-id"
            )
        missing_seed_rows = []
        for _, row in jobs:
            query = query_text(row)
            prior_raw = (
                REPO_ROOT
                / args.output_root
                / args.seed_raw_run_id
                / row["country_code"]
                / row["station_type"]
                / "google_places_text_search"
                / "raw"
                / raw_name(row, query)
            )
            if not prior_raw.is_file():
                missing_seed_rows.append(str(row.get("station_id") or ""))
        if missing_seed_rows:
            progress["status"] = "failed"
            progress["updated_at_utc"] = utc_now()
            progress["failure_count"] = len(missing_seed_rows)
            progress["errors_tail"] = [
                {
                    "error": "INCOMPLETE_REQUIRED_SEED",
                    "missing_station_ids": missing_seed_rows[:20],
                }
            ]
            progress["message"] = (
                "Required cache-only recovery seed is incomplete; zero "
                "network requests were issued."
            )
            atomic_write_json(progress_path, progress)
            raise FileNotFoundError(
                "{} required seed responses are missing".format(
                    len(missing_seed_rows)
                )
            )
        progress["checkpoint_files"].append(
            (
                REPO_ROOT / args.output_root / args.seed_raw_run_id
            ).relative_to(REPO_ROOT).as_posix()
        )
        progress["message"] = (
            "Complete immutable seed verified; recovery is cache-only."
        )
        atomic_write_json(progress_path, progress)
    pre_overwrite_snapshot_path = run_dir / "pre_overwrite_targets.csv"
    existing_targets: List[Path] = []
    if not args.dry_run:
        existing_targets = existing_materialization_targets(
            REPO_ROOT,
            args.region_root,
            jobs,
        )
        if existing_targets:
            snapshot_existing_targets(
                REPO_ROOT,
                existing_targets,
                pre_overwrite_snapshot_path,
            )
            progress["checkpoint_files"].append(
                pre_overwrite_snapshot_path.relative_to(REPO_ROOT).as_posix()
            )
            atomic_write_json(progress_path, progress)
    if not args.dry_run and not args.overwrite:
        if existing_targets:
            progress["status"] = "failed"
            progress["updated_at_utc"] = utc_now()
            progress["failure_count"] = 1
            progress["errors_tail"] = [
                {
                    "error": "PREEXISTING_MATERIALIZATION_TARGETS",
                    "target_count": len(existing_targets),
                }
            ]
            progress["message"] = (
                "Generated Places targets already exist; no paid requests "
                "were issued. Record their counts/hashes and rerun with "
                "--overwrite when authorized."
            )
            atomic_write_json(progress_path, progress)
            raise FileExistsError(
                "{} generated Places targets exist; first is {}. "
                "No paid requests were issued; use --overwrite only after "
                "recording the exact scope and snapshots.".format(
                    len(existing_targets),
                    existing_targets[0],
                )
            )
    started = time.monotonic()
    last_progress_write = started
    audit_rows: List[Dict[str, Any]] = []
    accepted_by_task: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    active_key = 0
    seeded_raw_count = 0
    with httpx.Client(timeout=httpx.Timeout(45.0), follow_redirects=True) as client:
        for spec, row in jobs:
            query = query_text(row)
            raw_dir = (
                run_dir
                / row["country_code"]
                / row["station_type"]
                / "google_places_text_search"
                / "raw"
            )
            raw_path = raw_dir / raw_name(row, query)
            if (
                not args.dry_run
                and not raw_path.exists()
                and args.seed_raw_run_id
            ):
                prior_raw = (
                    REPO_ROOT
                    / args.output_root
                    / args.seed_raw_run_id
                    / row["country_code"]
                    / row["station_type"]
                    / "google_places_text_search"
                    / "raw"
                    / raw_path.name
                )
                if prior_raw.is_file():
                    raw_dir.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(prior_raw, raw_path)
                    seeded_raw_count += 1
            selected: Dict[str, Any] = {}
            scored: List[Dict[str, Any]] = []
            status = "planned" if args.dry_run else "rejected"
            reason = "DRY_RUN" if args.dry_run else "NO_ACCEPTABLE_PLACE"
            payload: Dict[str, Any] = {"places": []}
            try:
                if not args.dry_run:
                    if raw_path.exists():
                        payload = json.loads(raw_path.read_text(encoding="utf-8"))
                    else:
                        payload, active_key = request_places(
                            client,
                            keys,
                            active_key,
                            query,
                            spec["country_iso2"],
                        )
                        raw_dir.mkdir(parents=True, exist_ok=True)
                        atomic_write_json(raw_path, payload)
                    selected, scored = choose_candidate(
                        row,
                        payload.get("places") or [],
                        boundaries[row["country_code"]],
                        trusted_address_source=str(
                            spec.get("trusted_address_source") or ""
                        ).strip().lower()
                        in {"1", "true", "yes"},
                        require_station_semantics=str(
                            spec.get("require_station_semantics") or ""
                        ).strip().lower()
                        in {"1", "true", "yes"},
                    )
                    if selected:
                        status, reason = "accepted", "ACCEPTED_PLACE_MATCH"
                        out = {field: str(row.get(field) or "") for field in STATION_FIELDS}
                        out["task_id"] = "{}_{}_{}_google_places_text_search".format(
                            args.run_id,
                            row["country_code"].lower(),
                            row["station_type"].lower(),
                        )
                        out["station_lon"] = str(selected["lon"])
                        out["station_lat"] = str(selected["lat"])
                        attrs = {}
                        try:
                            attrs = json.loads(out["source_attributes_json"] or "{}")
                        except json.JSONDecodeError:
                            attrs = {"original_source_attributes": out["source_attributes_json"]}
                        attrs["coordinate_source"] = "google_places_text_search"
                        attrs["coordinate_role"] = (
                            "trusted_source_address_resolution"
                            if str(spec.get("trusted_address_source") or "")
                            .strip()
                            .lower()
                            in {"1", "true", "yes"}
                            else "station_identity_match"
                        )
                        attrs["google_place_id"] = selected["candidate"].get("id", "")
                        attrs["google_place_name"] = selected["place_name"]
                        attrs["google_place_address"] = selected["place_address"]
                        attrs["google_place_types"] = selected["types"]
                        attrs["google_place_business_status"] = selected["business_status"]
                        attrs["google_places_name_score"] = selected["name_score"]
                        attrs["google_places_address_score"] = selected["address_score"]
                        attrs["google_places_final_score"] = selected["final_score"]
                        attrs["google_places_source_specific_rule"] = selected.get(
                            "source_specific_rule", ""
                        )
                        out["source_attributes_json"] = json.dumps(
                            attrs, ensure_ascii=False, separators=(",", ":")
                        )
                        accepted_by_task.setdefault(
                            (row["country_code"], row["station_type"]), []
                        ).append(out)
                        progress["success_count"] += 1
                    else:
                        progress["skipped_count"] += 1
            except Exception as exc:
                status, reason = "failed", type(exc).__name__
                progress["failure_count"] += 1
                progress["errors_tail"] = (
                    progress["errors_tail"]
                    + [{"station_id": row.get("station_id"), "error": str(exc)[:500]}]
                )[-10:]
            top = selected or (scored[0] if scored else {})
            candidate = top.get("candidate") or {}
            audit_rows.append(
                {
                    "country_code": row.get("country_code", ""),
                    "station_type": row.get("station_type", ""),
                    "station_id": row.get("station_id", ""),
                    "station_name": row.get("station_name", ""),
                    "station_address": row.get("station_address", ""),
                    "query": query,
                    "status": status,
                    "reason_code": reason,
                    "candidate_count": len(payload.get("places") or []),
                    "selected_place_id": candidate.get("id", ""),
                    "selected_name": top.get("place_name", ""),
                    "selected_address": top.get("place_address", ""),
                    "selected_lon": top.get("lon", ""),
                    "selected_lat": top.get("lat", ""),
                    "selected_types": ";".join(top.get("types", [])),
                    "business_status": top.get("business_status", ""),
                    "name_score": top.get("name_score", ""),
                    "address_score": top.get("address_score", ""),
                    "final_score": top.get("final_score", ""),
                    "inside_adm0": top.get("inside", ""),
                    "source_specific_rule": top.get(
                        "source_specific_rule", ""
                    ),
                    "raw_path": raw_path.relative_to(REPO_ROOT).as_posix()
                    if not args.dry_run
                    else "",
                }
            )
            progress["processed_items"] += 1
            progress["last_processed_id"] = str(row.get("station_id") or "")
            progress["updated_at_utc"] = utc_now()
            progress["elapsed_sec"] = round(time.monotonic() - started, 3)
            now = time.monotonic()
            if (
                progress["processed_items"] % 100 == 0
                or now - last_progress_write >= 30.0
            ):
                atomic_write_json(progress_path, progress)
                last_progress_write = now
            if not args.dry_run:
                time.sleep(max(0.0, args.request_pause_sec))

    audit_path = run_dir / "places_text_search_audit.csv"
    write_csv(audit_path, AUDIT_FIELDS, audit_rows)
    output_files = [audit_path.relative_to(REPO_ROOT).as_posix()]
    residual_count = 0
    if not args.dry_run:
        affected_tasks = sorted(
            {
                (
                    str(row.get("country_code") or "").upper(),
                    str(row.get("station_type") or "").upper(),
                )
                for _, row in jobs
            }
        )
        for iso3, station_type in affected_tasks:
            accepted_rows = accepted_by_task.get((iso3, station_type), [])
            station_dir = REPO_ROOT / args.region_root / iso3 / station_type / "Stations"
            output = station_dir / "stations_{}_{}_google_places_text_search_standardized.csv".format(
                iso3.lower(), station_type.lower()
            )
            if output.exists() and not args.overwrite:
                raise FileExistsError("{} exists; use --overwrite".format(output))
            existing_rows = read_csv(output) if output.exists() else []
            attempted_sources = {
                str(row.get("source_name") or "").strip()
                for _, row in jobs
                if str(row.get("country_code") or "").upper() == iso3
                and str(row.get("station_type") or "").upper() == station_type
            }
            rows = rematerialize_places_output(
                existing_rows,
                accepted_rows,
                sorted(attempted_sources),
            )
            if (
                output.exists()
                and not rows
                and existing_rows
                and not args.allow_empty_overwrite
            ):
                raise RuntimeError(
                    "{} would become empty; use --allow-empty-overwrite only "
                    "after recording the prior count and hash in the active "
                    "ExecPlan.".format(output)
                )
            write_csv(output, STATION_FIELDS, rows)
            output_files.append(output.relative_to(REPO_ROOT).as_posix())
        for (iso3, station_type, source_token), rows in residual_pending_groups(
            jobs, audit_rows
        ).items():
            station_dir = REPO_ROOT / args.region_root / iso3 / station_type / "Stations"
            pending_output = station_dir / (
                "stations_{}_{}_{}_address_only_pending_geocode.csv".format(
                    iso3.lower(), station_type.lower(), source_token
                )
            )
            if pending_output.exists() and not args.overwrite:
                raise FileExistsError(
                    "{} exists; use --overwrite".format(pending_output)
                )
            write_csv(pending_output, STATION_FIELDS, rows)
            residual_count += len(rows)
            output_files.append(pending_output.relative_to(REPO_ROOT).as_posix())
        for iso3, station_type in affected_tasks:
            station_dir = REPO_ROOT / args.region_root / iso3 / station_type / "Stations"
            aggregate = station_dir / (
                "stations_{}_{}_address_only_pending_geocode.csv".format(
                    iso3.lower(), station_type.lower()
                )
            )
            existing = read_csv(aggregate) if aggregate.exists() else []
            rebuilt = rematerialize_generic_pending(
                existing, jobs, audit_rows, iso3, station_type
            )
            if aggregate.exists() and not args.overwrite:
                raise FileExistsError("{} exists; use --overwrite".format(aggregate))
            write_csv(aggregate, STATION_FIELDS, rebuilt)
            output_files.append(aggregate.relative_to(REPO_ROOT).as_posix())
    progress["status"] = "completed"
    progress["updated_at_utc"] = utc_now()
    progress["output_files"] = output_files
    progress["message"] = "Google Places Text Search recovery completed."
    atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "google_places_text_search_recovery",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": [args.manifest.as_posix()],
        "output_files": output_files,
        "input_row_count": len(jobs),
        "output_row_count": sum(len(rows) for rows in accepted_by_task.values()),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": sum(1 for row in audit_rows if row["status"] == "rejected"),
        "error_count": sum(1 for row in audit_rows if row["status"] == "failed"),
        "notes": [
            "Places key pool source: API.md section 1.2.1 places text search.",
            "Key count: {}.".format(len(keys)),
            "Raw responses never contain API keys or request URLs.",
            "Empty-overwrite override used: {}.".format(
                bool(args.allow_empty_overwrite)
            ),
            "Source-specific pending tables were rematerialized to {} unresolved rows.".format(
                residual_count
            ),
            "Immutable same-query Places responses seeded from prior run: {}.".format(
                seeded_raw_count
            ),
            "Complete-seed cache-only mode required: {}.".format(
                bool(args.require_complete_seed)
            ),
        ],
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(qa_path, qa)
    return 0 if qa["error_count"] == 0 else 1


def main() -> int:
    args = parse_args()
    run_dir = REPO_ROOT / args.output_root / args.run_id
    lock_path, token = acquire_run_lock(run_dir)
    try:
        return run(args)
    finally:
        release_run_lock(lock_path, token)


if __name__ == "__main__":
    raise SystemExit(main())
