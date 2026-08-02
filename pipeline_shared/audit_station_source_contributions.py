from __future__ import annotations

import argparse
import csv
import json
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, MutableMapping, Sequence, Tuple

from pipeline_shared.geospatial_asset_utils import backup_generated_file
from pipeline_shared.station_acquisition.io_utils import atomic_write_json, normalize_text


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGIONS = (
    "Latin_America",
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
)


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def atomic_csv(
    path: Path,
    fields: Sequence[str],
    rows: Iterable[Mapping[str, Any]],
    *,
    overwrite: bool,
) -> None:
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fields))
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def atomic_text(path: Path, value: str, *, overwrite: bool) -> None:
    if path.exists():
        backup_generated_file(path, overwrite=overwrite)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(value, encoding="utf-8")
    temporary.replace(path)


def parse_tokens(value: str, enrichers: set[str]) -> Tuple[str, ...]:
    return tuple(
        sorted(
            {
                token
                for token in (
                    normalize_text(part) for part in normalize_text(value).split(";")
                )
                if token and token not in enrichers
            }
        )
    )


def load_enrichers(region: str) -> set[str]:
    path = REPO_ROOT / region / "Sources" / "source_inventory_provider_map.json"
    if not path.is_file():
        return set()
    payload = json.loads(path.read_text(encoding="utf-8"))
    return {
        normalize_text(value)
        for value in payload.get("non_station_coordinate_enrichers") or []
        if normalize_text(value)
    }


def audit_region(
    region: str,
    *,
    overwrite: bool,
    exec_plan_path: str,
) -> Dict[str, Any]:
    started = time.monotonic()
    merged = REPO_ROOT / region / "Results" / "stations_standardized_merged.csv"
    if not merged.is_file():
        raise FileNotFoundError(merged)
    results = merged.parent
    progress_path = results / "station_source_contribution_audit.progress.json"
    qa_path = results / "station_source_contribution_audit.qa.json"
    counts_path = results / "station_source_contribution_counts.csv"
    combinations_path = results / "station_source_overlap_combinations.csv"
    report_path = REPO_ROOT / region / "Sources" / "站点来源贡献统计.md"
    enrichers = load_enrichers(region)
    total_by_task: Counter[Tuple[str, str]] = Counter()
    inclusive: Counter[Tuple[str, str, str]] = Counter()
    exclusive: Counter[Tuple[str, str, str]] = Counter()
    combinations: Counter[Tuple[str, str, Tuple[str, ...]]] = Counter()
    missing_source = 0
    row_count = 0
    progress: MutableMapping[str, Any] = {
        "schema_version": "1.0",
        "task_id": "{}_station_source_contribution_audit".format(region.lower()),
        "stage": "station_source_contribution_audit",
        "country_code": "MULTI",
        "region_group": region,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [merged.relative_to(REPO_ROOT).as_posix()],
        "output_files": [],
        "total_items": 0,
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
        "message": "Scanning current regional merged station provenance.",
        "exec_plan_path": exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    last_heartbeat = time.monotonic()
    with merged.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"country_code", "station_type", "source_name"}
        missing = sorted(required.difference(reader.fieldnames or []))
        if missing:
            raise ValueError("Missing merged-station columns: {}".format(missing))
        for row in reader:
            row_count += 1
            iso3 = normalize_text(row["country_code"]).upper()
            station_type = normalize_text(row["station_type"]).upper()
            tokens = parse_tokens(row["source_name"], enrichers)
            total_by_task[(iso3, station_type)] += 1
            if not tokens:
                missing_source += 1
            for token in tokens:
                inclusive[(iso3, station_type, token)] += 1
            if len(tokens) == 1:
                exclusive[(iso3, station_type, tokens[0])] += 1
            combinations[(iso3, station_type, tokens)] += 1
            now = time.monotonic()
            if row_count % 100 == 0 or now - last_heartbeat >= 30:
                elapsed = max(now - started, 0.001)
                progress.update(
                    {
                        "updated_at_utc": utc_now(),
                        "processed_items": row_count,
                        "success_count": row_count,
                        "last_processed_id": "{}_{}".format(iso3, station_type),
                        "last_station_id": row.get("station_id", ""),
                        "elapsed_sec": round(elapsed, 3),
                        "rate_per_min": round(row_count / elapsed * 60, 3),
                    }
                )
                atomic_write_json(progress_path, progress)
                last_heartbeat = now

    count_rows: List[Dict[str, Any]] = []
    for key in sorted(inclusive):
        iso3, station_type, token = key
        total = total_by_task[(iso3, station_type)]
        include_count = inclusive[key]
        only_count = exclusive[key]
        count_rows.append(
            {
                "region_group": region,
                "country_code": iso3,
                "station_type": station_type,
                "source_name": token,
                "final_physical_station_count": total,
                "inclusive_station_count": include_count,
                "inclusive_share": round(include_count / total, 8) if total else 0,
                "exclusive_station_count": only_count,
                "shared_station_count": include_count - only_count,
                "counting_note": (
                    "inclusive counts retain every provenance token; exclusive "
                    "counts require exactly one non-enricher source token"
                ),
            }
        )
    combination_rows: List[Dict[str, Any]] = []
    for (iso3, station_type, tokens), count in sorted(combinations.items()):
        total = total_by_task[(iso3, station_type)]
        combination_rows.append(
            {
                "region_group": region,
                "country_code": iso3,
                "station_type": station_type,
                "source_combination": ";".join(tokens) if tokens else "MISSING",
                "source_count": len(tokens),
                "station_count": count,
                "share_of_final_physical_stations": (
                    round(count / total, 8) if total else 0
                ),
            }
        )
    for task, total in total_by_task.items():
        combination_total = sum(
            count
            for (iso3, station_type, _), count in combinations.items()
            if (iso3, station_type) == task
        )
        if combination_total != total:
            raise ValueError(
                "Combination count mismatch for {}/{}: {} != {}".format(
                    task[0], task[1], combination_total, total
                )
            )

    atomic_csv(
        counts_path,
        [
            "region_group",
            "country_code",
            "station_type",
            "source_name",
            "final_physical_station_count",
            "inclusive_station_count",
            "inclusive_share",
            "exclusive_station_count",
            "shared_station_count",
            "counting_note",
        ],
        count_rows,
        overwrite=overwrite,
    )
    atomic_csv(
        combinations_path,
        [
            "region_group",
            "country_code",
            "station_type",
            "source_combination",
            "source_count",
            "station_count",
            "share_of_final_physical_stations",
        ],
        combination_rows,
        overwrite=overwrite,
    )
    multi_source_tasks = sorted(
        {
            (iso3, station_type)
            for iso3, station_type, _ in inclusive
            if sum(
                1
                for candidate in inclusive
                if candidate[0] == iso3 and candidate[1] == station_type
            )
            > 1
        }
    )
    lines = [
        "# 站点来源贡献统计",
        "",
        "> 地区：`{}`  ".format(region),
        "> 统计口径：当前 `Results/stations_standardized_merged.csv` 的最终物理站点。  ",
        "> `inclusive_station_count`：合并站点保留某来源即计入，因此多来源站点会分别计入各来源；不可相加当作物理站总数。  ",
        "> `exclusive_station_count`：仅保留一个非坐标增强来源的站点数。  ",
        "> `shared_station_count`：该来源与至少一个其他来源共同支持的站点数。  ",
        "> Google Places/Geocoding 等坐标增强器按 provider map 排除，不作为站点身份来源。  ",
        "> 机器可读明细：`Results/station_source_contribution_counts.csv` 与 `Results/station_source_overlap_combinations.csv`。  ",
        "> 更新日期：{}".format(datetime.now().date().isoformat()),
        "",
        "| ISO3 | 类型 | 最终物理站 | 来源 | 包含计数 | 独占计数 | 共享计数 | 包含占比 |",
        "|---|---:|---:|---|---:|---:|---:|---:|",
    ]
    row_lookup = defaultdict(list)
    for row in count_rows:
        row_lookup[(row["country_code"], row["station_type"])].append(row)
    for task in multi_source_tasks:
        for row in sorted(row_lookup[task], key=lambda value: value["source_name"]):
            lines.append(
                "| {country_code} | {station_type} | {final_physical_station_count} | "
                "`{source_name}` | {inclusive_station_count} | "
                "{exclusive_station_count} | {shared_station_count} | "
                "{inclusive_share:.2%} |".format(**row)
            )
    if not multi_source_tasks:
        lines.append("| - | - | - | - | - | - | - | - |")
    atomic_text(report_path, "\n".join(lines) + "\n", overwrite=overwrite)

    outputs = [counts_path, combinations_path, report_path]
    elapsed = max(time.monotonic() - started, 0.001)
    progress.update(
        {
            "status": "completed",
            "updated_at_utc": utc_now(),
            "processed_items": row_count,
            "success_count": row_count,
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": round(row_count / elapsed * 60, 3),
            "output_files": [
                path.relative_to(REPO_ROOT).as_posix() for path in outputs
            ],
            "message": "Station source contribution audit completed.",
        }
    )
    atomic_write_json(progress_path, progress)
    qa = {
        "schema_version": "1.0",
        "task_id": progress["task_id"],
        "stage": progress["stage"],
        "country_code": "MULTI",
        "region_group": region,
        "station_type": "MULTI",
        "created_at_utc": utc_now(),
        "input_files": progress["input_files"],
        "output_files": progress["output_files"],
        "input_row_count": row_count,
        "output_row_count": len(count_rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 1 if missing_source else 0,
        "error_count": 0 if not missing_source else 1,
        "missing_non_enricher_source_rows": missing_source,
        "task_count": len(total_by_task),
        "multi_source_task_count": len(multi_source_tasks),
        "combination_row_count": len(combination_rows),
        "exec_plan_path": exec_plan_path,
        "notes": [
            "Combination counts reconcile exactly to final physical station totals.",
            "Inclusive source counts are intentionally non-additive for multi-source stations.",
        ],
    }
    atomic_write_json(qa_path, qa)
    if missing_source:
        raise ValueError(
            "{} final rows have no non-enricher source provenance".format(
                missing_source
            )
        )
    return qa


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--regions", nargs="+", default=list(DEFAULT_REGIONS))
    parser.add_argument("--exec-plan-path", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    for region in args.regions:
        audit_region(
            region,
            overwrite=args.overwrite,
            exec_plan_path=args.exec_plan_path,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
