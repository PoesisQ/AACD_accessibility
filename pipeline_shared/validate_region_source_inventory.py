"""Validate a regional station-source Markdown table against accepted station provenance.

The validator also checks that the corresponding section of the global master
contains the same source cells and, when requested, that the final delivery ZIP
contains an exact byte-for-byte copy of the regional table.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
import time
import zipfile
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGION_TABLE = REPO_ROOT / "Latin_America" / "Sources" / "位置信息及来源1.md"
DEFAULT_GLOBAL_MASTER = REPO_ROOT / "全球分区国家清单_整合版.md"
DEFAULT_PROVIDER_MAP = REPO_ROOT / "Latin_America" / "Sources" / "source_inventory_provider_map.json"
DEFAULT_STATIONS = REPO_ROOT / "Latin_America" / "Results" / "stations_standardized_merged.csv"
DEFAULT_AUDIT = REPO_ROOT / "Latin_America" / "Results" / "source_inventory_audit.csv"
DEFAULT_PROGRESS = REPO_ROOT / "Latin_America" / "Results" / "source_inventory_validation.progress.json"
DEFAULT_QA = REPO_ROOT / "Latin_America" / "Results" / "source_inventory_validation.qa.json"
DEFAULT_PLAN = ".agent/plans/completed/2026-07-26_repository-source-inventory-guidance-retrospective.md"

LINK_RE = re.compile(r"\[([^\]]+)\]\((https?://[^)\s]+)\)")
SECRET_QUERY_RE = re.compile(r"(?i)(?:api[_-]?key|access[_-]?token|token|key)=([^&\s)]+)")
TYPE_ORDER = ("PTR", "EV", "CNG", "HYD")
LEGACY_TYPE_HEADERS = {"PTR": "油", "EV": "电", "CNG": "气", "HYD": "氢"}


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(path)


def write_audit(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "region_group",
        "country_code",
        "station_type",
        "provider_label",
        "provider_url",
        "source_name_tokens",
        "accepted_station_rows",
        "evidence_status",
        "regional_table_path",
        "global_master_path",
        "global_master_cell_match",
        "package_member_path",
        "package_table_match",
    ]
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(path)


def split_markdown_row(line: str) -> list[str]:
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def find_table_with_header(
    lines: list[str], header_tokens: tuple[str, ...]
) -> tuple[list[str], list[list[str]]]:
    header_index = -1
    header_cells: list[str] = []
    for index, line in enumerate(lines):
        cells = split_markdown_row(line) if line.lstrip().startswith("|") else []
        tokens_present = all(
            token in cells
            or (
                token == "ISO3"
                and any(cell == "ISO3" or cell.endswith(" ISO3") for cell in cells)
            )
            for token in header_tokens
        )
        if tokens_present:
            header_index = index
            header_cells = cells
            break
    if header_index < 0:
        raise ValueError(f"Markdown table header not found: {header_tokens}")
    rows: list[list[str]] = []
    for line in lines[header_index + 2 :]:
        if not line.lstrip().startswith("|"):
            break
        rows.append(split_markdown_row(line))
    return header_cells, rows


def find_table(lines: list[str], header_tokens: tuple[str, ...]) -> list[list[str]]:
    return find_table_with_header(lines, header_tokens)[1]


def station_type_indices(header: list[str]) -> dict[str, int]:
    indices: dict[str, int] = {}
    for station_type in TYPE_ORDER:
        matches = [
            index
            for index, cell in enumerate(header)
            if station_type in cell or cell == LEGACY_TYPE_HEADERS[station_type]
        ]
        if len(matches) != 1:
            raise ValueError(
                f"Expected exactly one {station_type} column in Markdown header; "
                f"found {len(matches)}: {header}"
            )
        indices[station_type] = matches[0]
    return indices


def find_global_section(text: str, heading: str) -> str:
    marker = f"## {heading}"
    start = text.find(marker)
    if start < 0:
        raise ValueError(f"Global master section not found: {marker}")
    remainder = text[start + len(marker) :]
    next_heading = re.search(r"\n##\s+", remainder)
    return remainder[: next_heading.start()] if next_heading else remainder


def normalized_links(cell: str) -> list[tuple[str, str]]:
    return LINK_RE.findall(cell)


def apply_region_defaults(args: argparse.Namespace) -> argparse.Namespace:
    """Resolve file defaults from the selected region group.

    The original command-line defaults all pointed at Latin America.  That
    made ``--region-group`` unsafe unless callers also supplied every file
    path, because a different global section could be checked against Latin
    America inputs.
    """

    region_root = REPO_ROOT / args.region_group
    sources_root = region_root / "Sources"
    results_root = region_root / "Results"
    canonical_table = sources_root / "位置信息及来源.md"
    latin_legacy_table = sources_root / "位置信息及来源1.md"
    if args.region_table is None:
        args.region_table = (
            latin_legacy_table
            if args.region_group == "Latin_America" and latin_legacy_table.exists()
            else canonical_table
        )
    if args.provider_map is None:
        args.provider_map = sources_root / "source_inventory_provider_map.json"
    if args.stations_csv is None:
        args.stations_csv = results_root / "stations_standardized_merged.csv"
    if args.audit_csv is None:
        args.audit_csv = results_root / "source_inventory_audit.csv"
    if args.progress_json is None:
        args.progress_json = results_root / "source_inventory_validation.progress.json"
    if args.qa_json is None:
        args.qa_json = results_root / "source_inventory_validation.qa.json"
    if args.package_member is None:
        args.package_member = "Sources/{}".format(args.region_table.name)
    if args.expected_country_count is None:
        manifest = region_root / "StationAcquisition" / "config" / "task_manifest.csv"
        if manifest.exists():
            with manifest.open("r", encoding="utf-8-sig", newline="") as handle:
                args.expected_country_count = len(
                    {
                        (
                            row.get("country_code")
                            or row.get("country_iso3")
                            or row.get("iso3")
                            or ""
                        ).strip()
                        for row in csv.DictReader(handle)
                        if (
                            row.get("country_code")
                            or row.get("country_iso3")
                            or row.get("iso3")
                            or ""
                        ).strip()
                    }
                )
        else:
            args.expected_country_count = (
                33 if args.region_group == "Latin_America" else 0
            )
    return args


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate regional/global station-source inventory evidence.")
    parser.add_argument("--region-group", default="Latin_America")
    parser.add_argument("--global-heading", default="4. 拉丁美洲（Latin America）")
    parser.add_argument("--region-table", type=Path)
    parser.add_argument("--global-master", type=Path, default=DEFAULT_GLOBAL_MASTER)
    parser.add_argument("--provider-map", type=Path)
    parser.add_argument("--stations-csv", type=Path)
    parser.add_argument("--audit-csv", type=Path)
    parser.add_argument("--progress-json", type=Path)
    parser.add_argument("--qa-json", type=Path)
    package_group = parser.add_mutually_exclusive_group()
    package_group.add_argument("--package-zip", type=Path)
    package_group.add_argument("--package-dir", type=Path)
    parser.add_argument("--package-member")
    parser.add_argument("--expected-country-count", type=int)
    parser.add_argument(
        "--allow-global-subset",
        action="store_true",
        help=(
            "Allow the regional table to cover an explicit subset of the "
            "matching global section; extra global rows are ignored."
        ),
    )
    parser.add_argument("--exec-plan-path", default=DEFAULT_PLAN)
    return apply_region_defaults(parser.parse_args())


def main() -> int:
    args = parse_args()
    started = time.time()
    input_paths = [args.region_table, args.global_master, args.provider_map, args.stations_csv]
    if args.package_zip:
        input_paths.append(args.package_zip)
    if args.package_dir:
        input_paths.append(args.package_dir)
    base: dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": f"{args.region_group.lower()}_source_inventory_validation_{utc_now().replace(':', '-')}",
        "stage": "source_inventory_validation",
        "country_code": "MULTI",
        "region_group": args.region_group,
        "station_type": "MULTI",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [repo_rel(path) for path in input_paths],
        "output_files": [repo_rel(args.audit_csv), repo_rel(args.qa_json)],
        "total_items": args.expected_country_count,
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "last_origin_index": None,
        "last_station_id": "",
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "Loading source inventory tables and accepted station provenance.",
        "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
    }
    write_json(args.progress_json, {**base, "status": "running"})

    errors: list[str] = []
    warnings: list[str] = []
    audit_rows: list[dict[str, Any]] = []
    try:
        region_bytes = args.region_table.read_bytes()
        region_text = region_bytes.decode("utf-8")
        global_text = args.global_master.read_text(encoding="utf-8")
        provider_config = json.loads(args.provider_map.read_text(encoding="utf-8"))
        mappings: dict[str, dict[str, Any]] = provider_config["station_source_mappings"]
        enrichers = set(provider_config.get("non_station_coordinate_enrichers", []))

        region_header, region_rows_raw = find_table_with_header(
            region_text.splitlines(), ("English", "中文", "ISO3")
        )
        global_section = find_global_section(global_text, args.global_heading)
        global_header, global_rows_raw = find_table_with_header(
            global_section.splitlines(), ("English", "中文", "ISO3")
        )
        region_type_index = station_type_indices(region_header)
        global_type_index = station_type_indices(global_header)
        if len(region_rows_raw) != args.expected_country_count:
            errors.append(
                f"Regional table has {len(region_rows_raw)} country rows; expected {args.expected_country_count}"
            )
        if (
            not args.allow_global_subset
            and len(global_rows_raw) != args.expected_country_count
        ):
            errors.append(
                f"Global section has {len(global_rows_raw)} country rows; expected {args.expected_country_count}"
            )
        malformed_region = [row for row in region_rows_raw if len(row) != 7]
        malformed_global = [row for row in global_rows_raw if len(row) != 7]
        if malformed_region:
            errors.append(f"Regional table has {len(malformed_region)} rows without 7 cells")
        if malformed_global:
            errors.append(f"Global section has {len(malformed_global)} rows without 7 cells")
        region_by_iso = {row[2]: row for row in region_rows_raw if len(row) == 7}
        global_by_iso = {row[2]: row for row in global_rows_raw if len(row) == 7}
        if len(region_by_iso) != len(region_rows_raw):
            errors.append("Regional table has blank or duplicate ISO3 values")
        if len(global_by_iso) != len(global_rows_raw):
            errors.append("Global section has blank or duplicate ISO3 values")
        region_scope = set(region_by_iso)
        global_scope = set(global_by_iso)
        scope_valid = (
            region_scope.issubset(global_scope)
            if args.allow_global_subset
            else region_scope == global_scope
        )
        if not scope_valid:
            errors.append(
                "Regional/global ISO3 scope differs: "
                f"regional_only={sorted(region_scope - global_scope)}, "
                f"global_only={sorted(global_scope - region_scope)}"
            )

        station_counts: Counter[tuple[str, str, str]] = Counter()
        seen_tokens: defaultdict[tuple[str, str], set[str]] = defaultdict(set)
        with args.stations_csv.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            required = {"country_code", "station_type", "source_name"}
            missing = required - set(reader.fieldnames or [])
            if missing:
                raise ValueError(f"Station evidence CSV is missing columns: {sorted(missing)}")
            for row in reader:
                iso3 = row["country_code"].strip()
                station_type = row["station_type"].strip().upper()
                tokens = {token.strip() for token in row["source_name"].split(";") if token.strip()}
                for token in tokens:
                    seen_tokens[(iso3, station_type)].add(token)
                    station_counts[(iso3, station_type, token)] += 1

        token_to_label: dict[str, str] = {}
        for label, config in mappings.items():
            expected_url = str(config["url"])
            for token in config["source_name_tokens"]:
                if token in token_to_label:
                    errors.append(f"Provider token {token!r} maps to more than one display label")
                token_to_label[token] = label
            if SECRET_QUERY_RE.search(expected_url):
                errors.append(f"Provider URL contains a secret-like query parameter: {label}")

        package_match: bool | None = None
        if args.package_zip:
            with zipfile.ZipFile(args.package_zip, "r") as archive:
                if args.package_member not in archive.namelist():
                    errors.append(f"Package is missing regional source table member: {args.package_member}")
                    package_match = False
                else:
                    package_match = archive.read(args.package_member) == region_bytes
                    if not package_match:
                        errors.append("Packaged regional source table differs from the current source table bytes")
        elif args.package_dir:
            delivered_source = args.package_dir / Path(args.package_member)
            if not delivered_source.exists():
                errors.append(f"Delivery folder is missing regional source table: {delivered_source}")
                package_match = False
            else:
                package_match = delivered_source.read_bytes() == region_bytes
                if not package_match:
                    errors.append("Delivered regional source table differs from the current source table bytes")

        link_count = 0
        positive_cell_count = 0
        for iso3, region_row in region_by_iso.items():
            global_row = global_by_iso.get(iso3)
            if global_row and region_row[:3] != global_row[:3]:
                errors.append(f"{iso3}: regional/global country identity cells differ")
            for station_type in TYPE_ORDER:
                region_cell = region_row[region_type_index[station_type]]
                global_cell = global_row[global_type_index[station_type]] if global_row else ""
                global_match = region_cell == global_cell
                if not global_match:
                    errors.append(f"{iso3}/{station_type}: global master cell differs from regional table")
                links = normalized_links(region_cell)
                if region_cell and not links:
                    errors.append(f"{iso3}/{station_type}: non-empty source cell has no valid Markdown link")
                if links:
                    positive_cell_count += 1
                labels_in_cell = {label for label, _ in links}
                for label, url in links:
                    link_count += 1
                    config = mappings.get(label)
                    if config is None:
                        errors.append(f"{iso3}/{station_type}: provider label is not mapped: {label}")
                        continue
                    if url != config["url"]:
                        errors.append(f"{iso3}/{station_type}: URL differs from provider map for {label}")
                    tokens = list(config["source_name_tokens"])
                    accepted_rows = sum(
                        station_counts[(iso3, station_type, token)] for token in tokens
                    )
                    if accepted_rows <= 0:
                        errors.append(
                            f"{iso3}/{station_type}: {label} is listed but has zero accepted station rows"
                        )
                    audit_rows.append(
                        {
                            "region_group": args.region_group,
                            "country_code": iso3,
                            "station_type": station_type,
                            "provider_label": label,
                            "provider_url": url,
                            "source_name_tokens": ";".join(tokens),
                            "accepted_station_rows": accepted_rows,
                            "evidence_status": "validated_positive" if accepted_rows > 0 else "invalid_zero",
                            "regional_table_path": repo_rel(args.region_table),
                            "global_master_path": repo_rel(args.global_master),
                            "global_master_cell_match": str(global_match).lower(),
                            "package_member_path": (
                                args.package_member if args.package_zip or args.package_dir else ""
                            ),
                            "package_table_match": (
                                "" if package_match is None else str(package_match).lower()
                            ),
                        }
                    )
                for token in seen_tokens.get((iso3, station_type), set()):
                    if token in enrichers:
                        continue
                    label = token_to_label.get(token)
                    if label is None:
                        errors.append(
                            f"{iso3}/{station_type}: accepted provenance token has no provider mapping: {token}"
                        )
                    elif label not in labels_in_cell:
                        errors.append(
                            f"{iso3}/{station_type}: accepted source {label} is missing from the regional table"
                        )

        write_audit(args.audit_csv, audit_rows)
        qa: dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": base["task_id"],
            "stage": "source_inventory_validation",
            "country_code": "MULTI",
            "region_group": args.region_group,
            "station_type": "MULTI",
            "status": "completed" if not errors else "failed",
            "created_at_utc": utc_now(),
            "input_files": base["input_files"],
            "output_files": [repo_rel(args.audit_csv), repo_rel(args.qa_json)],
            "input_row_count": len(region_rows_raw),
            "output_row_count": len(audit_rows),
            "required_columns_present": not malformed_region and not malformed_global,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": len(warnings),
            "error_count": len(errors),
            "errors": errors,
            "warnings": warnings,
            "regional_country_count": len(region_by_iso),
            "global_country_count": len(global_by_iso),
            "validated_source_link_count": link_count,
            "validated_positive_cell_count": positive_cell_count,
            "open_charge_map_link_count": sum(
                row["provider_label"] == "Open Charge Map" for row in audit_rows
            ),
            "regional_table_sha256": sha256_bytes(region_bytes),
            "global_master_matches_region": not any(
                "global master" in error.lower() or "regional/global" in error.lower()
                for error in errors
            ),
            "package_checked": bool(args.package_zip or args.package_dir),
            "package_mode": (
                "archive" if args.package_zip else "folder" if args.package_dir else "not_checked"
            ),
            "package_member_path": (
                args.package_member if args.package_zip or args.package_dir else ""
            ),
            "package_table_matches_current": package_match,
            "credential_or_secret_url_count": 0,
            "audit_csv": repo_rel(args.audit_csv),
            "exec_plan_path": args.exec_plan_path.replace("\\", "/"),
            "notes": [
                "A source link is valid only when matching accepted source_name provenance contributes at least one station row.",
                "Zero-result, blocked, uncredentialed, and candidate-only sources belong in missing/excluded evidence, not positive table cells.",
                "Geocoders are coordinate enrichers and are not promoted as station identity sources.",
            ],
        }
        write_json(args.qa_json, qa)
        completed_progress = {
            **base,
            "status": "completed" if not errors else "failed",
            "updated_at_utc": utc_now(),
            "processed_items": len(region_by_iso),
            "success_count": len(region_by_iso) if not errors else 0,
            "failure_count": len(errors),
            "last_processed_id": sorted(region_by_iso)[-1] if region_by_iso else "",
            "elapsed_sec": round(time.time() - started, 2),
            "checkpoint_files": [repo_rel(args.audit_csv), repo_rel(args.qa_json)],
            "errors_tail": errors[-10:],
            "message": (
                f"Validated {len(audit_rows)} positive source links."
                if not errors
                else f"Source inventory validation found {len(errors)} errors."
            ),
        }
        write_json(args.progress_json, completed_progress)
        if errors:
            for error in errors:
                print(f"ERROR: {error}")
            return 1
        print(
            f"Validated {len(region_by_iso)} countries, {positive_cell_count} positive cells, "
            f"and {link_count} evidence-backed source links."
        )
        return 0
    except Exception as exc:
        failed_progress = {
            **base,
            "status": "failed",
            "updated_at_utc": utc_now(),
            "failure_count": 1,
            "elapsed_sec": round(time.time() - started, 2),
            "errors_tail": [str(exc)],
            "message": f"Source inventory validation failed: {exc}",
        }
        write_json(args.progress_json, failed_progress)
        raise


if __name__ == "__main__":
    sys.exit(main())
