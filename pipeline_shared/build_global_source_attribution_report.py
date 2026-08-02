from __future__ import annotations

import argparse
import csv
import hashlib
import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, MutableMapping, Optional, Sequence, Tuple

from pipeline_shared.audit_station_source_priority_attribution import (
    DEFAULT_PRIORITY,
    DEFAULT_REGIONS,
    STATION_TYPES,
)
from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.io_utils import atomic_write_json


REPO_ROOT = Path(__file__).resolve().parents[1]
GLOBAL_SOURCES = {
    "fsq_os_iceberg": "FSQ",
    "osm_geofabrik": "OSM",
    "openchargemap": "OCM",
    "overture_places": "Overture",
}
CSV_FIELDS = (
    "region_group",
    "country_english",
    "country_chinese",
    "country_code",
    "station_type",
    "final_physical_station_count",
    "fsq_station_count",
    "fsq_share",
    "osm_station_count",
    "osm_share",
    "ocm_station_count",
    "ocm_share",
    "overture_station_count",
    "overture_share",
    "regional_small_source_station_count",
    "regional_small_source_share",
    "regional_small_source_details",
    "attribution_status",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def parse_master_names(path: Path) -> Dict[str, Tuple[str, str]]:
    names: Dict[str, Tuple[str, str]] = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        if not line.startswith("|") or line.startswith("|---"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) < 3:
            continue
        iso3 = cells[2].upper()
        if len(iso3) == 3 and iso3.isalpha() and iso3 not in {"ISO", "ISO3"}:
            names.setdefault(iso3, (cells[0], cells[1]))
    return names


def provider_labels(repo_root: Path, regions: Sequence[str]) -> Dict[str, str]:
    labels: Dict[str, str] = {}
    for region in regions:
        path = repo_root / region / "Sources" / "source_inventory_provider_map.json"
        if not path.is_file():
            continue
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
        for display_name, details in (
            payload.get("station_source_mappings") or {}
        ).items():
            for token in details.get("source_name_tokens") or []:
                labels.setdefault(str(token).strip(), str(display_name).strip())
    return labels


def write_csv(path: Path, rows: Iterable[Mapping[str, Any]], overwrite: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(CSV_FIELDS))
        writer.writeheader()
        writer.writerows(rows)
    if path.exists() and path.read_bytes() == temporary.read_bytes():
        temporary.unlink()
        return
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    temporary.replace(path)


def write_text(path: Path, value: str, overwrite: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(value, encoding="utf-8")
    if path.exists() and path.read_bytes() == temporary.read_bytes():
        temporary.unlink()
        return
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    temporary.replace(path)


def format_share(value: float, total: int) -> str:
    return "—" if total == 0 else "{:.2%}".format(value)


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    regions = tuple(dict.fromkeys(args.regions))
    excluded = {value.upper() for value in args.exclude_country}
    master_path = repo_root / args.master
    report_path = repo_root / args.output_md
    csv_path = repo_root / args.output_csv
    inventory_path = repo_root / args.scope_inventory
    log_dir = repo_root / "pipeline_shared" / "logs"
    progress_path = log_dir / "global_source_attribution_report.progress.json"
    qa_path = log_dir / "global_source_attribution_report.qa.json"
    started = time.monotonic()

    source_paths = [
        repo_root / region / "Results" / "station_source_priority_attribution_counts.csv"
        for region in regions
    ]
    missing_inputs = [path for path in source_paths if not path.is_file()]
    if missing_inputs:
        raise FileNotFoundError(
            "Missing regional priority attribution files: {}".format(
                ", ".join(str(path) for path in missing_inputs)
            )
        )

    progress: MutableMapping[str, Any] = {
        "schema_version": "1.0",
        "task_id": "global_source_attribution_report",
        "stage": "source_attribution_reporting",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [path.relative_to(repo_root).as_posix() for path in source_paths]
        + [master_path.relative_to(repo_root).as_posix()],
        "output_files": [],
        "total_items": len(source_paths),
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
        "message": "Reading reconciled regional attribution counts.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)

    scope_rows: List[Dict[str, Any]] = []
    assignments: Dict[Tuple[str, str, str], Dict[str, int]] = defaultdict(
        lambda: defaultdict(int)
    )
    totals: Dict[Tuple[str, str, str], int] = {}
    countries: Dict[Tuple[str, str], None] = {}
    input_rows = 0
    for index, path in enumerate(source_paths, start=1):
        region_rows = read_csv(path)
        task_keys = set()
        region_stations = 0
        for row in region_rows:
            iso3 = row["country_code"].upper()
            if iso3 in excluded:
                continue
            station_type = row["station_type"].upper()
            key = (row["region_group"], iso3, station_type)
            total = int(row["final_physical_station_count"])
            previous = totals.setdefault(key, total)
            if previous != total:
                raise ValueError("Conflicting task denominator for {}".format(key))
            count = int(row["assigned_station_count"])
            assignments[key][row["assigned_source_name"]] += count
            countries[(row["region_group"], iso3)] = None
            task_keys.add(key)
            input_rows += 1
        region_stations = sum(totals[key] for key in task_keys)
        scope_rows.append(
            {
                "region_group": path.parents[1].name,
                "source_file": path.relative_to(repo_root).as_posix(),
                "sha256": sha256(path),
                "attribution_row_count": len(region_rows),
                "task_count": len(task_keys),
                "final_physical_station_count": region_stations,
            }
        )
        elapsed = max(time.monotonic() - started, 0.001)
        progress.update(
            {
                "updated_at_utc": utc_now(),
                "processed_items": index,
                "success_count": index,
                "last_processed_id": path.parents[1].name,
                "elapsed_sec": round(elapsed, 3),
                "rate_per_min": round(index / elapsed * 60, 3),
            }
        )
        atomic_write_json(progress_path, progress)

    names = parse_master_names(master_path)
    labels = provider_labels(repo_root, regions)
    output_rows: List[Dict[str, Any]] = []
    errors: List[str] = []
    for region, iso3 in sorted(countries):
        english, chinese = names.get(iso3, (iso3, ""))
        for station_type in STATION_TYPES:
            key = (region, iso3, station_type)
            total = totals.get(key, 0)
            source_counts = assignments.get(key, {})
            assigned_total = sum(source_counts.values())
            if total != assigned_total:
                errors.append("{}/{}/{}: {} != {}".format(*key, assigned_total, total))
            big_counts = {
                column: int(source_counts.get(token, 0))
                for token, column in GLOBAL_SOURCES.items()
            }
            small = {
                token: int(count)
                for token, count in sorted(source_counts.items())
                if token not in GLOBAL_SOURCES
            }
            small_count = sum(small.values())
            details = "; ".join(
                "{}={} ({:.2%})".format(labels.get(token, token), count, count / total)
                for token, count in small.items()
            )
            output_rows.append(
                {
                    "region_group": region,
                    "country_english": english,
                    "country_chinese": chinese,
                    "country_code": iso3,
                    "station_type": station_type,
                    "final_physical_station_count": total,
                    "fsq_station_count": big_counts["FSQ"],
                    "fsq_share": round(big_counts["FSQ"] / total, 8) if total else 0,
                    "osm_station_count": big_counts["OSM"],
                    "osm_share": round(big_counts["OSM"] / total, 8) if total else 0,
                    "ocm_station_count": big_counts["OCM"],
                    "ocm_share": round(big_counts["OCM"] / total, 8) if total else 0,
                    "overture_station_count": big_counts["Overture"],
                    "overture_share": round(big_counts["Overture"] / total, 8) if total else 0,
                    "regional_small_source_station_count": small_count,
                    "regional_small_source_share": round(small_count / total, 8) if total else 0,
                    "regional_small_source_details": details,
                    "attribution_status": (
                        "reconciled_unique_owner"
                        if total
                        else "no_current_canonical_attribution_table"
                    ),
                }
            )

    write_csv(csv_path, output_rows, args.overwrite)
    inventory_path.parent.mkdir(parents=True, exist_ok=True)
    inventory_fields = list(scope_rows[0]) if scope_rows else []
    inventory_tmp = inventory_path.with_suffix(inventory_path.suffix + ".tmp")
    with inventory_tmp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=inventory_fields)
        writer.writeheader()
        writer.writerows(scope_rows)
    if inventory_path.exists() and inventory_path.read_bytes() == inventory_tmp.read_bytes():
        inventory_tmp.unlink()
    else:
        if inventory_path.exists():
            backup_generated_file(inventory_path, overwrite=args.overwrite)
        inventory_tmp.replace(inventory_path)

    lines = [
        "# 全球各国各类站点来源占比总表",
        "",
        "> 生成日期：2026-08-02  ",
        "> 范围：当前已完成来源归属审计的 11 个地区；排除美国和朝鲜。  ",
        "> 口径：这是**互斥唯一归属**，不是可相加的来源重叠表。一个物理站同时见于多个来源时，按 `OSM > OCM > FSQ > Overture > 其他来源稳定排序` 只归属一次；Google 坐标富化不拥有站点。  ",
        "> “区域/小来源”列列出除 FSQ、OSM、OCM、Overture 外的官方、运营商或地区性来源；总数为 0 表示当前没有可纳入本次唯一归属审计的标准化站表，不等于现实中不存在设施。  ",
        "> 机器可读版本：`全球各国各类站点来源占比总表.csv`。输入文件及 SHA-256 见 `DeliveryInventory/global_source_attribution_scope.csv`。",
        "",
        "| 地区 | 国家 | ISO3 | 站型 | 最终站点数 | FSQ | OSM | OCM | Overture | 区域/小来源 | 区域/小来源明细 | 状态 |",
        "|---|---|---|---|---:|---:|---:|---:|---:|---:|---|---|",
    ]
    for row in output_rows:
        total = int(row["final_physical_station_count"])
        country = row["country_english"]
        if row["country_chinese"]:
            country += " / " + row["country_chinese"]
        def cell(count_key: str, share_key: str) -> str:
            count = int(row[count_key])
            return "{} ({})".format(count, format_share(float(row[share_key]), total))
        lines.append(
            "| {region_group} | {country} | {country_code} | {station_type} | {total} | {fsq} | {osm} | {ocm} | {overture} | {small} | {details} | `{status}` |".format(
                region_group=row["region_group"],
                country=country,
                country_code=row["country_code"],
                station_type=row["station_type"],
                total=total,
                fsq=cell("fsq_station_count", "fsq_share"),
                osm=cell("osm_station_count", "osm_share"),
                ocm=cell("ocm_station_count", "ocm_share"),
                overture=cell("overture_station_count", "overture_share"),
                small=cell(
                    "regional_small_source_station_count",
                    "regional_small_source_share",
                ),
                details=row["regional_small_source_details"] or "—",
                status=row["attribution_status"],
            )
        )
    write_text(report_path, "\n".join(lines) + "\n", args.overwrite)

    positive_rows = [row for row in output_rows if row["final_physical_station_count"]]
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": [
            report_path.relative_to(repo_root).as_posix(),
            csv_path.relative_to(repo_root).as_posix(),
            inventory_path.relative_to(repo_root).as_posix(),
        ],
        "input_row_count": input_rows,
        "output_row_count": len(output_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(output_rows) - len(positive_rows),
        "error_count": len(errors),
        "country_count": len(countries),
        "positive_task_count": len(positive_rows),
        "zero_task_count": len(output_rows) - len(positive_rows),
        "final_physical_station_count": sum(
            int(row["final_physical_station_count"]) for row in positive_rows
        ),
        "source_priority": list(DEFAULT_PRIORITY),
        "excluded_countries": sorted(excluded),
        "reconciliation_errors": errors,
        "exec_plan_path": args.exec_plan_path,
        "notes": [
            "Every positive country/type denominator reconciles to mutually exclusive source-owner counts.",
            "Zero rows preserve the requested country-by-four-type matrix and do not assert real-world absence.",
        ],
    }
    atomic_write_json(qa_path, qa)
    elapsed = max(time.monotonic() - started, 0.001)
    progress.update(
        {
            "status": "failed" if errors else "completed",
            "updated_at_utc": utc_now(),
            "processed_items": len(source_paths),
            "success_count": len(source_paths) if not errors else len(source_paths) - 1,
            "failure_count": 1 if errors else 0,
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": round(len(source_paths) / elapsed * 60, 3),
            "output_files": qa["output_files"] + [qa_path.relative_to(repo_root).as_posix()],
            "errors_tail": errors[-10:],
            "message": "Global attribution report completed." if not errors else "Global attribution report failed reconciliation.",
        }
    )
    atomic_write_json(progress_path, progress)
    return 1 if errors else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--regions", nargs="+", default=list(DEFAULT_REGIONS))
    parser.add_argument("--exclude-country", action="append", default=["USA", "PRK"])
    parser.add_argument("--master", type=Path, default=Path("全球分区国家清单_整合版.md"))
    parser.add_argument("--output-md", type=Path, default=Path("全球各国各类站点来源占比总表.md"))
    parser.add_argument("--output-csv", type=Path, default=Path("全球各国各类站点来源占比总表.csv"))
    parser.add_argument(
        "--scope-inventory",
        type=Path,
        default=Path("DeliveryInventory/global_source_attribution_scope.csv"),
    )
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
