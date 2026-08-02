from __future__ import annotations

import csv
import hashlib
import json
import math
import time
from collections import defaultdict
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import numpy as np
from scipy.spatial import cKDTree

from .adapters import STANDARD_STATION_FIELDS
from .config import AcquisitionConfig
from .io_utils import atomic_write_json, normalize_text, utc_now, write_csv


EARTH_RADIUS_M = 6_371_008.8
MANIFEST_FIELDS = [
    "country_code",
    "station_type",
    "source_name",
    "raw_source_path",
    "source_standardized_path",
    "source_row_count",
    "accepted_coordinate_rows",
    "rejected_coordinate_rows",
    "address_only_pending_rows",
    "dedup_audit_path",
    "merged_station_table_path",
    "geocode_status",
    "updated_at_utc",
    "notes",
]


def _read_csv(path: Path) -> List[Dict[str, str]]:
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def _identity(value: Any) -> str:
    return "".join(character for character in normalize_text(value).lower() if character.isalnum())


def _source_priority(source_name: str) -> int:
    source = source_name.lower()
    if "google_geocode" in source:
        return 60
    if any(
        token in source
        for token in (
            "anp",
            "ckan",
            "cne",
            "aresep",
            "sicom",
            "micm",
            "au_ga_",
            "au_qld_",
            "au_nsw_",
            "au_vic_",
            "au_sa_",
            "nz_eeca_",
            "nz_hiringa_",
            "wsm_samoa_",
            "mhl_pcreee_",
        )
    ):
        return 10
    if any(
        token in source
        for token in (
            "findyello",
            "fastfind",
            "plw_ipe_",
            "vut_au_bon_",
            "glpautogas",
        )
    ):
        return 20
    if any(token in source for token in ("epm", "npmc")):
        return 30
    if "openchargemap" in source:
        return 35
    if "osm_geofabrik" in source:
        return 36
    if "fsq" in source:
        return 40
    if "overture" in source:
        return 50
    return 35


def _source_id_family(source_name: Any) -> str:
    """Return the namespace in which a provider's stable record ID is unique.

    Some providers expose the same globally stable ID through multiple products
    (notably Foursquare OS Iceberg and Foursquare Places API).  Treating those
    product labels as unrelated sources leaves an identical physical station in
    the merged table twice when its name is a recurrent brand and its address is
    blank.  Provider-local numeric IDs from unrelated publishers must remain in
    separate namespaces.
    """

    source = normalize_text(source_name).lower()
    if "fsq" in source or "foursquare" in source:
        return "foursquare"
    if "openchargemap" in source or "open_charge_map" in source:
        return "openchargemap"
    if source.startswith("osm_") or "openstreetmap" in source:
        return "openstreetmap"
    if "overture" in source:
        return "overture"
    # Timor-Leste ANP/ANPM licence records have been published in multiple
    # vintages under separate source labels, but the licence identifier remains
    # in one authority-controlled namespace.
    if source.startswith("tls_anp_") or source.startswith("tls_anpm_"):
        return "tls_anp"
    return source


class UnionFind:
    def __init__(self, size: int) -> None:
        self.parent = list(range(size))

    def find(self, value: int) -> int:
        while self.parent[value] != value:
            self.parent[value] = self.parent[self.parent[value]]
            value = self.parent[value]
        return value

    def union(self, left: int, right: int) -> None:
        left_root = self.find(left)
        right_root = self.find(right)
        if left_root != right_root:
            self.parent[right_root] = left_root


def _unit_vectors(rows: Sequence[Mapping[str, Any]]) -> np.ndarray:
    lon = np.radians(np.array([float(row["station_lon"]) for row in rows], dtype=float))
    lat = np.radians(np.array([float(row["station_lat"]) for row in rows], dtype=float))
    cos_lat = np.cos(lat)
    return np.column_stack((cos_lat * np.cos(lon), cos_lat * np.sin(lon), np.sin(lat)))


def deduplicate_station_rows(
    rows: Sequence[Mapping[str, Any]],
    coordinate_tolerance_m: float = 75.0,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], Dict[str, int]]:
    station_rows = [dict(row) for row in rows]
    if not station_rows:
        return [], [], {"id_based_merge_count": 0, "name_address_based_merge_count": 0}

    union_find = UnionFind(len(station_rows))
    exact_seen: Dict[Tuple[str, str], int] = {}
    for index, row in enumerate(station_rows):
        source = normalize_text(row.get("source_name", ""))
        record_id = normalize_text(row.get("source_record_id") or row.get("station_id"))
        exact_key = (_source_id_family(source), record_id)
        if not record_id:
            continue
        if exact_key in exact_seen:
            prior = exact_seen[exact_key]
            union_find.union(prior, index)
        else:
            exact_seen[exact_key] = index

    chord_radius = 2.0 * math.sin(coordinate_tolerance_m / (2.0 * EARTH_RADIUS_M))
    tree = cKDTree(_unit_vectors(station_rows))
    source_name_counts: Dict[Tuple[str, str], int] = defaultdict(int)
    for row in station_rows:
        source = normalize_text(row.get("source_name", ""))
        name = _identity(row.get("station_name", ""))
        if source and name:
            source_name_counts[(source, name)] += 1
    for left, right in tree.query_pairs(chord_radius):
        left_row = station_rows[left]
        right_row = station_rows[right]
        left_source = normalize_text(left_row.get("source_name", ""))
        right_source = normalize_text(right_row.get("source_name", ""))
        if left_source == right_source:
            # Distinct records emitted by one source can describe two real
            # same-brand sites (for example opposite motorway facilities).
            # Exact stable source IDs were handled above; do not infer a
            # second same-source identity from proximity alone.
            continue
        left_name = _identity(left_row.get("station_name", ""))
        right_name = _identity(right_row.get("station_name", ""))
        left_address = _identity(left_row.get("station_address", ""))
        right_address = _identity(right_row.get("station_address", ""))
        names_are_station_specific = bool(
            left_name
            and right_name
            and source_name_counts[(left_source, left_name)] == 1
            and source_name_counts[(right_source, right_name)] == 1
        )
        name_match = bool(
            names_are_station_specific and left_name == right_name
        )
        address_match = bool(left_address and left_address == right_address)
        fuzzy_name_match = bool(
            names_are_station_specific
            and min(len(left_name), len(right_name)) >= 6
            and SequenceMatcher(None, left_name, right_name).ratio() >= 0.94
        )
        if name_match or address_match or fuzzy_name_match:
            union_find.union(left, right)

    groups: Dict[int, List[int]] = defaultdict(list)
    for index in range(len(station_rows)):
        groups[union_find.find(index)].append(index)

    merged: List[Dict[str, Any]] = []
    audit: List[Dict[str, Any]] = []
    component_signatures: List[str] = []
    id_based_merge_count = 0
    name_address_based_merge_count = 0
    for indices in groups.values():
        exact_key_counts: Dict[Tuple[str, str], int] = defaultdict(int)
        for index in indices:
            row = station_rows[index]
            source = normalize_text(row.get("source_name", ""))
            record_id = normalize_text(row.get("source_record_id") or row.get("station_id"))
            if record_id:
                exact_key_counts[(_source_id_family(source), record_id)] += 1
        component_id_merges = sum(max(0, count - 1) for count in exact_key_counts.values())
        id_based_merge_count += component_id_merges
        name_address_based_merge_count += max(0, len(indices) - 1 - component_id_merges)
        ordered = sorted(
            indices,
            key=lambda index: (
                _source_priority(str(station_rows[index].get("source_name", ""))),
                -int(bool(normalize_text(station_rows[index].get("station_address", "")))),
                str(station_rows[index].get("station_id", "")),
            ),
        )
        primary = dict(station_rows[ordered[0]])
        source_names = sorted(
            {normalize_text(station_rows[index].get("source_name", "")) for index in indices if normalize_text(station_rows[index].get("source_name", ""))}
        )
        source_tables = sorted(
            {
                normalize_text(station_rows[index].get("source_station_table", ""))
                for index in indices
                if normalize_text(station_rows[index].get("source_station_table", ""))
            }
        )
        if len(indices) > 1:
            component_ids = sorted(normalize_text(station_rows[index].get("station_id", "")) for index in indices)
            primary["station_id"] = "merge_" + hashlib.sha256("|".join(component_ids).encode("utf-8")).hexdigest()[:20]
        primary["source_name"] = ";".join(source_names)
        primary["source_station_table"] = ";".join(source_tables)
        merged.append(primary)
        component_signatures.append(
            "|".join(
                sorted(
                    "{}:{}".format(
                        _source_id_family(station_rows[index].get("source_name", "")),
                        normalize_text(
                            station_rows[index].get("source_record_id")
                            or station_rows[index].get("station_id", "")
                        ),
                    )
                    for index in indices
                )
            )
        )
        audit.append(
            {
                "merged_station_id": primary.get("station_id", ""),
                "component_count": len(indices),
                "component_station_ids": ";".join(
                    normalize_text(station_rows[index].get("station_id", "")) for index in indices
                ),
                "source_names": ";".join(source_names),
                "dedup_method": (
                    "source_id_exact"
                    if len(indices) > 1 and component_id_merges == len(indices) - 1
                    else "source_id_exact_plus_75m_cross_source_identity"
                    if len(indices) > 1 and component_id_merges
                    else "75m_cross_source_identity"
                    if len(indices) > 1
                    else "singleton"
                ),
            }
        )

    # Provider-local IDs such as "1" are not globally unique across unrelated
    # publishers. Keep those facilities separate, but deterministically
    # namespace only colliding output IDs so downstream joins and nearest-two
    # selection always address one canonical physical station.
    station_id_groups: Dict[str, List[int]] = defaultdict(list)
    for index, row in enumerate(merged):
        station_id_groups[normalize_text(row.get("station_id", ""))].append(index)
    for station_id, indices in station_id_groups.items():
        if station_id and len(indices) == 1:
            continue
        for index in indices:
            merged[index]["station_id"] = "ns_" + hashlib.sha256(
                component_signatures[index].encode("utf-8")
            ).hexdigest()[:20]
            audit[index]["merged_station_id"] = merged[index]["station_id"]

    canonical_ids = [normalize_text(row.get("station_id", "")) for row in merged]
    if any(not station_id for station_id in canonical_ids):
        raise ValueError("Canonical station_id generation produced a blank value")
    if len(set(canonical_ids)) != len(canonical_ids):
        raise ValueError("Canonical station_id generation produced duplicate values")
    merged.sort(
        key=lambda row: (
            normalize_text(row.get("station_name", "")).lower(),
            float(row.get("station_lon", 0)),
            float(row.get("station_lat", 0)),
            normalize_text(row.get("station_id", "")),
        )
    )
    return merged, audit, {
        "id_based_merge_count": id_based_merge_count,
        "name_address_based_merge_count": name_address_based_merge_count,
    }


def _source_tables(stations_dir: Path, iso3: str, facility_type: str) -> List[Path]:
    merged_name = "stations_{}_{}_standardized.csv".format(iso3.lower(), facility_type.lower())
    return sorted(
        path
        for path in stations_dir.glob(
            "stations_{}_{}_*_standardized.csv".format(iso3.lower(), facility_type.lower())
        )
        if path.name != merged_name
    )


def _latest_source_manifest(
    config: AcquisitionConfig, iso3: str, facility_type: str, source_name: str
) -> Optional[Tuple[Path, Dict[str, Any]]]:
    candidates = list(
        config.run_root.glob(
            "*/{}/{}/{}/source_manifest.json".format(iso3, facility_type, source_name)
        )
    )
    if not candidates:
        return None
    path = max(candidates, key=lambda item: item.stat().st_mtime)
    try:
        return path, json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def reconcile_country_type(
    config: AcquisitionConfig,
    iso3: str,
    facility_type: str,
    *,
    overwrite: bool,
    allow_large_drop: bool = False,
) -> Dict[str, Any]:
    stations_dir = config.region_root / iso3 / facility_type / "Stations"
    source_paths = _source_tables(stations_dir, iso3, facility_type)
    if not source_paths:
        return {
            "country_code": iso3,
            "station_type": facility_type,
            "status": "no_coordinate_source",
            "source_table_count": 0,
            "source_row_count": 0,
            "merged_row_count": 0,
            "output_files": [],
        }
    source_rows: Dict[str, List[Dict[str, str]]] = {}
    all_rows: List[Dict[str, str]] = []
    for path in source_paths:
        rows = _read_csv(path)
        source_rows[path.name] = rows
        all_rows.extend(rows)
    merged_rows, component_audit, dedup_stats = deduplicate_station_rows(all_rows)
    merged_path = stations_dir / "stations_{}_{}_standardized.csv".format(iso3.lower(), facility_type.lower())
    dedup_path = stations_dir / "stations_dedup_audit.csv"
    component_path = stations_dir / "stations_dedup_components.csv"
    manifest_path = stations_dir / "stations_location_manifest.csv"
    qa_path = stations_dir / "stations_{}_{}.qa.json".format(iso3.lower(), facility_type.lower())
    for path in (merged_path, dedup_path, component_path, manifest_path, qa_path):
        if path.exists() and not overwrite:
            raise FileExistsError("Refusing to overwrite {} without --overwrite".format(path))

    previous_merged_count = len(_read_csv(merged_path)) if merged_path.exists() else 0
    if previous_merged_count and not allow_large_drop:
        if not merged_rows:
            raise ValueError(
                "Refusing non-empty-to-empty merged overwrite: {} had {} rows".format(
                    merged_path, previous_merged_count
                )
            )
        minimum_expected = int(previous_merged_count * 0.7)
        if len(merged_rows) < minimum_expected:
            raise ValueError(
                "Refusing unexpected merged-row drop for {}: {} -> {}. "
                "Inspect source manifests and use --allow-large-drop only after "
                "recording the scope and pre-overwrite snapshot in the ExecPlan.".format(
                    merged_path, previous_merged_count, len(merged_rows)
                )
            )

    write_csv(merged_path, STANDARD_STATION_FIELDS, merged_rows)
    merged_groups = sum(1 for row in component_audit if int(row["component_count"]) > 1)
    write_csv(
        dedup_path,
        [
            "before_merging",
            "after_merging",
            "deleted_or_merged",
            "suspected_repetition_merged",
            "source_file",
            "dedup_method",
            "coordinate_tolerance_m",
            "id_based_merge_count",
            "name_address_based_merge_count",
            "invalid_coordinate_count",
            "notes",
        ],
        [
            {
                "before_merging": len(all_rows),
                "after_merging": len(merged_rows),
                "deleted_or_merged": len(all_rows) - len(merged_rows),
                "suspected_repetition_merged": merged_groups,
                "source_file": ";".join(str(path.relative_to(config.repo_root)).replace("\\", "/") for path in source_paths),
                "dedup_method": (
                    "stable provider-family source ID exact dedup, then cross-source 75 m plus "
                    "exact address or non-recurrent exact/fuzzy station name"
                ),
                "coordinate_tolerance_m": 75,
                "id_based_merge_count": dedup_stats["id_based_merge_count"],
                "name_address_based_merge_count": dedup_stats["name_address_based_merge_count"],
                "invalid_coordinate_count": 0,
                "notes": "Cross-source merged rows retain semicolon-delimited source_name and source_station_table provenance.",
            }
        ],
    )
    write_csv(
        component_path,
        [
            "merged_station_id",
            "component_count",
            "component_station_ids",
            "source_names",
            "dedup_method",
        ],
        component_audit,
    )

    pending_path = stations_dir / "stations_{}_{}_address_only_pending_geocode.csv".format(
        iso3.lower(), facility_type.lower()
    )
    pending_rows = _read_csv(pending_path)
    pending_by_source: Dict[str, int] = defaultdict(int)
    for row in pending_rows:
        pending_by_source[normalize_text(row.get("source_name", ""))] += 1
    merged_by_source: Dict[str, int] = defaultdict(int)
    for row in merged_rows:
        for source_name in normalize_text(row.get("source_name", "")).split(";"):
            if source_name:
                merged_by_source[source_name] += 1
    manifest_rows = []
    for source_path in source_paths:
        rows = source_rows[source_path.name]
        source_name = normalize_text(rows[0].get("source_name", "")) if rows else source_path.stem
        latest = _latest_source_manifest(config, iso3, facility_type, source_name)
        raw_paths: List[str] = []
        rejected = 0
        if latest:
            _, payload = latest
            raw_paths.extend(payload.get("raw_files", []) or payload.get("shared_raw_paths", []) or [])
            rejected = int(payload.get("rejected_coordinate_rows", 0))
        manifest_rows.append(
            {
                "country_code": iso3,
                "station_type": facility_type,
                "source_name": source_name,
                "raw_source_path": ";".join(sorted(set(raw_paths))),
                "source_standardized_path": str(source_path.relative_to(config.repo_root)).replace("\\", "/"),
                "source_row_count": len(rows),
                "accepted_coordinate_rows": len(rows),
                "rejected_coordinate_rows": rejected,
                "address_only_pending_rows": pending_by_source.get(source_name, 0),
                "dedup_audit_path": str(dedup_path.relative_to(config.repo_root)).replace("\\", "/"),
                "merged_station_table_path": str(merged_path.relative_to(config.repo_root)).replace("\\", "/"),
                "geocode_status": "pending" if pending_by_source.get(source_name, 0) else "not_needed_or_no_address_rows",
                "updated_at_utc": utc_now(),
                "notes": "Merged contribution rows={}; manifest derives from explicit acquisition scope.".format(
                    merged_by_source.get(source_name, 0)
                ),
            }
        )
    for source_name, count in sorted(pending_by_source.items()):
        if source_name and not any(row["source_name"] == source_name for row in manifest_rows):
            manifest_rows.append(
                {
                    "country_code": iso3,
                    "station_type": facility_type,
                    "source_name": source_name,
                    "raw_source_path": "",
                    "source_standardized_path": "",
                    "source_row_count": 0,
                    "accepted_coordinate_rows": 0,
                    "rejected_coordinate_rows": 0,
                    "address_only_pending_rows": count,
                    "dedup_audit_path": str(dedup_path.relative_to(config.repo_root)).replace("\\", "/"),
                    "merged_station_table_path": str(merged_path.relative_to(config.repo_root)).replace("\\", "/"),
                    "geocode_status": "pending",
                    "updated_at_utc": utc_now(),
                    "notes": "Address-only source has no coordinate-bearing source table yet.",
                }
            )
    write_csv(manifest_path, MANIFEST_FIELDS, manifest_rows)
    qa = {
        "schema_version": "1.0",
        "task_id": "{}_{}_station_reconcile".format(iso3.lower(), facility_type.lower()),
        "stage": "station_standardization",
        "country_code": iso3,
        "region_group": config.region_group,
        "station_type": facility_type,
        "created_at_utc": utc_now(),
        "input_files": [str(path.relative_to(config.repo_root)).replace("\\", "/") for path in source_paths],
        "output_files": [
            str(path.relative_to(config.repo_root)).replace("\\", "/")
            for path in (merged_path, dedup_path, component_path, manifest_path)
        ],
        "input_row_count": len(all_rows),
        "output_row_count": len(merged_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": len(all_rows) - len(merged_rows),
        "warning_count": 0,
        "error_count": 0,
        "notes": [],
        "raw_station_rows": len(all_rows),
        "standardized_station_rows": len(merged_rows),
        "deleted_or_merged_rows": len(all_rows) - len(merged_rows),
        "suspected_repetition_merged": merged_groups,
        "encoding_used": "utf-8-sig",
        "coordinate_validation_method": "source tables already passed WGS84 and local ADM0 covers",
        "station_location_manifest_path": str(manifest_path.relative_to(config.repo_root)).replace("\\", "/"),
        "accepted_coordinate_rows": len(all_rows),
        "rejected_coordinate_rows": sum(int(row["rejected_coordinate_rows"]) for row in manifest_rows),
        "address_only_pending_rows": len(pending_rows),
        "exec_plan_path": config.exec_plan_path,
    }
    atomic_write_json(qa_path, qa)
    return {
        "country_code": iso3,
        "station_type": facility_type,
        "status": "completed",
        "source_table_count": len(source_paths),
        "source_row_count": len(all_rows),
        "merged_row_count": len(merged_rows),
        "output_files": qa["output_files"] + [str(qa_path.relative_to(config.repo_root)).replace("\\", "/")],
    }


def reconcile_all(
    config: AcquisitionConfig,
    *,
    overwrite: bool,
    allow_large_drop: bool,
    progress_path: Path,
    qa_path: Path,
    country_filter: Sequence[str] = (),
    facility_type_filter: Sequence[str] = (),
) -> List[Dict[str, Any]]:
    started = time.monotonic()
    tasks = [(row["country_iso3"].upper(), row["facility_type"].upper()) for row in config.tasks]
    allowed_countries = {item.strip().upper() for item in country_filter if item.strip()}
    allowed_types = {item.strip().upper() for item in facility_type_filter if item.strip()}
    if allowed_countries:
        tasks = [task for task in tasks if task[0] in allowed_countries]
    if allowed_types:
        tasks = [task for task in tasks if task[1] in allowed_types]
    if not tasks:
        raise ValueError("Reconciliation filters produced an empty task scope")
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": "{}_station_reconcile_{}".format(
            config.region_group.lower(), utc_now().replace(":", "-")
        ),
        "stage": "station_standardization",
        "country_code": "MULTI",
        "region_group": config.region_group,
        "station_type": next(iter(allowed_types)) if len(allowed_types) == 1 else "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [
            str((config.config_dir / "task_manifest.csv").relative_to(config.repo_root)).replace("\\", "/")
        ],
        "output_files": [],
        "total_items": len(tasks),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": None,
        "elapsed_sec": 0,
        "rate_per_min": 0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Station reconciliation started for explicit filtered scope.",
        "exec_plan_path": config.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    results = []
    for iso3, facility_type in tasks:
        try:
            result = reconcile_country_type(
                config,
                iso3,
                facility_type,
                overwrite=overwrite,
                allow_large_drop=allow_large_drop,
            )
            results.append(result)
            if result["status"] == "completed":
                progress["success_count"] += 1
                progress["output_files"].extend(result["output_files"])
            else:
                progress["skipped_count"] += 1
        except Exception as exc:
            result = {
                "country_code": iso3,
                "station_type": facility_type,
                "status": "failed",
                "error": str(exc),
            }
            results.append(result)
            progress["failure_count"] += 1
            progress["errors_tail"] = (progress["errors_tail"] + [result])[-10:]
        progress["processed_items"] += 1
        progress["last_processed_id"] = "{}_{}".format(iso3, facility_type)
        progress["updated_at_utc"] = utc_now()
        progress["elapsed_sec"] = round(time.monotonic() - started, 3)
        progress["rate_per_min"] = round(
            progress["processed_items"] / max(progress["elapsed_sec"], 0.001) * 60.0, 3
        )
        atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": "station_standardization",
        "country_code": "MULTI",
        "region_group": config.region_group,
        "station_type": next(iter(allowed_types)) if len(allowed_types) == 1 else "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": progress["output_files"],
        "input_row_count": sum(int(result.get("source_row_count", 0)) for result in results),
        "output_row_count": sum(int(result.get("merged_row_count", 0)) for result in results),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": sum(
            int(result.get("source_row_count", 0)) - int(result.get("merged_row_count", 0))
            for result in results
        ),
        "warning_count": sum(result["status"] == "no_coordinate_source" for result in results),
        "error_count": sum(result["status"] == "failed" for result in results),
        "notes": [
            "No-coordinate-source tasks are explicit gaps, not zero-station conclusions.",
            "Deduplication uses stable provider-family source IDs, then a 75 m plus identity rule.",
            "Subset scope is derived from explicit country and facility-type filters.",
        ],
        "exec_plan_path": config.exec_plan_path,
        "task_results": results,
    }
    atomic_write_json(qa_path, qa)
    progress["status"] = "failed" if progress["failure_count"] else "completed"
    progress["updated_at_utc"] = utc_now()
    progress["output_files"].append(str(qa_path.relative_to(config.repo_root)).replace("\\", "/"))
    progress["message"] = "Station reconciliation finished."
    atomic_write_json(progress_path, progress)
    return results
