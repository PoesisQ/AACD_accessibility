from __future__ import annotations

import argparse
import csv
import hashlib
import os
import re
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, MutableMapping, Optional, Sequence, Tuple

from pipeline_shared.audit_station_source_priority_attribution import DEFAULT_REGIONS
from pipeline_shared.station_acquisition.io_utils import atomic_write_json


ROUTE_REGIONS = (
    "USA_Canada",
    "Southwest_Pacific",
    "Southeast_Asia",
    "South_Asia",
    "USSR_Mongolia",
    "Non_EU_European_countries",
    "Latin_America",
    "Sub-Saharan",
    "EU",
)
DELIVERY_NAME = "route_results_final_20260802"
RESULT_FILES = {
    "point_times_standardized_merged.csv",
    "overall_summary_standardized_merged.csv",
    "regional_summary_standardized_merged.csv",
    "results_source_audit.csv",
    "source_inventory_audit.csv",
    "route_task_success_failure_summary.csv",
    "route_failure_reason_summary.csv",
    "results_delivery_manifest.csv",
    "MISSING_AND_EXCLUDED.md",
    "route_results_standardize.qa.json",
    "downstream_staleness_registry.csv",
}
BASE_FILES = (
    "README.md",
    "AGENTS.md",
    "pyproject.toml",
    "uv.lock",
    ".python-version",
    "全球各国各类站点来源占比总表.md",
    "全球各国各类站点来源占比总表.csv",
    "全球分区国家清单_整合版.md",
    "DeliveryInventory/global_source_attribution_scope.csv",
)
SECRET_NAME_RE = re.compile(r"(credential_dump|secret_dump|private_key)", re.I)
SECRET_VALUE_RES = (
    re.compile(rb"AIza[0-9A-Za-z_-]{30,}"),
    re.compile(rb"sk-[0-9A-Za-z_-]{20,}"),
    re.compile(rb"(?:ghp|github_pat)_[0-9A-Za-z_-]{20,}"),
)
MANIFEST_FIELDS = ("source_path", "publication_path", "size_bytes", "sha256")


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def add_file(
    files: Dict[str, Path], source: Path, publication_path: Path
) -> None:
    if not source.is_file():
        raise FileNotFoundError(source)
    key = publication_path.as_posix()
    previous = files.setdefault(key, source)
    if previous != source:
        raise ValueError("Duplicate publication target: {}".format(key))


def collect_files(repo_root: Path) -> Dict[str, Path]:
    files: Dict[str, Path] = {}
    for relative in BASE_FILES:
        add_file(files, repo_root / relative, Path(relative))
    for source in sorted((repo_root / "pipeline_shared").rglob("*")):
        if not source.is_file() or "__pycache__" in source.parts:
            continue
        relative = source.relative_to(repo_root)
        if source.suffix.lower() == ".py" or (
            "docs" in relative.parts and source.suffix.lower() == ".md"
        ):
            add_file(files, source, relative)
    for name in (
        "global_station_source_priority_attribution_counts.csv",
        "global_station_source_priority_attribution.md",
        "global_station_source_priority_attribution.progress.json",
        "global_station_source_priority_attribution.qa.json",
        "global_source_attribution_report.progress.json",
        "global_source_attribution_report.qa.json",
    ):
        source = repo_root / "pipeline_shared" / "logs" / name
        add_file(files, source, source.relative_to(repo_root))
    for region in ROUTE_REGIONS:
        delivery = repo_root / region / "Delivery" / DELIVERY_NAME
        result_root = delivery / "Results"
        for name in sorted(RESULT_FILES):
            source = result_root / name
            if source.is_file():
                add_file(files, source, Path(region) / "Results" / name)
        for source in sorted((delivery / "DeliveryInventory").glob("*")):
            if source.is_file() and source.suffix.lower() in {".csv", ".json", ".md"}:
                add_file(
                    files,
                    source,
                    Path(region) / "DeliveryInventory" / source.name,
                )
        for source in sorted((delivery / "Sources").glob("*")):
            if (
                source.is_file()
                and source.name != "全球分区国家清单_整合版.md"
                and source.suffix.lower() in {".csv", ".json", ".md"}
            ):
                add_file(files, source, Path(region) / "Sources" / source.name)
    for region in DEFAULT_REGIONS:
        priority = (
            repo_root
            / region
            / "Results"
            / "station_source_priority_attribution_counts.csv"
        )
        add_file(
            files,
            priority,
            Path(region) / "Results" / priority.name,
        )
        if region in {"Korea_Japan", "MiddleEast_NorthAfrica"}:
            sources = repo_root / region / "Sources"
            for name in ("位置信息及来源.md", "source_inventory_provider_map.json"):
                source = sources / name
                if source.is_file():
                    add_file(files, source, Path(region) / "Sources" / source.name)
    return files


def write_manifest(path: Path, rows: Iterable[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(MANIFEST_FIELDS))
        writer.writeheader()
        writer.writerows(rows)


def run(args: argparse.Namespace) -> int:
    repo_root = args.repo_root.resolve()
    target_root = args.target_root.resolve()
    if target_root == repo_root or repo_root not in target_root.parents:
        raise ValueError("Publication target must be a dedicated child of repo root")
    files = collect_files(repo_root)
    oversized = [
        (relative, source.stat().st_size)
        for relative, source in files.items()
        if source.stat().st_size > args.max_file_bytes
    ]
    if oversized:
        raise ValueError("Oversized selected files: {}".format(oversized))
    inventory = target_root / "PublicationInventory"
    progress_path = inventory / "github_publication.progress.json"
    qa_path = inventory / "github_publication.qa.json"
    manifest_path = inventory / "github_publication_manifest.csv"
    omissions_path = inventory / "github_publication_omissions.md"
    started = time.monotonic()
    progress: MutableMapping[str, Any] = {
        "schema_version": "1.0",
        "task_id": "github_publication_20260802",
        "stage": "github_publication",
        "country_code": "MULTI",
        "region_group": "MULTI",
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [source.relative_to(repo_root).as_posix() for source in files.values()],
        "output_files": [],
        "total_items": len(files),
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
        "checkpoint_files": [manifest_path.relative_to(target_root).as_posix()],
        "errors_tail": [],
        "message": "Materializing size-gated GitHub publication.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    rows: List[Dict[str, Any]] = []
    secret_hits: List[str] = []
    for index, (relative, source) in enumerate(sorted(files.items()), start=1):
        filename = Path(relative).name
        if filename.lower() in {"api.md", ".env"} or SECRET_NAME_RE.search(filename):
            secret_hits.append(relative + " (filename)")
            continue
        payload = source.read_bytes()
        if any(pattern.search(payload) for pattern in SECRET_VALUE_RES):
            secret_hits.append(relative + " (value pattern)")
            continue
        destination = target_root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        rows.append(
            {
                "source_path": source.relative_to(repo_root).as_posix(),
                "publication_path": relative,
                "size_bytes": source.stat().st_size,
                "sha256": sha256(destination),
            }
        )
        if index % 100 == 0 or index == len(files):
            write_manifest(manifest_path, rows)
            elapsed = max(time.monotonic() - started, 0.001)
            progress.update(
                {
                    "updated_at_utc": utc_now(),
                    "processed_items": index,
                    "success_count": len(rows),
                    "failure_count": len(secret_hits),
                    "last_processed_id": relative,
                    "elapsed_sec": round(elapsed, 3),
                    "rate_per_min": round(index / elapsed * 60, 3),
                }
            )
            atomic_write_json(progress_path, progress)
    omissions_path.write_text(
        "# GitHub publication omissions\n\n"
        "The complete validated local delivery remains under "
        "`Global_Delivery/global_accessibility_review_20260802/`. To keep Git "
        "usable and respect GitHub file-size limits, this publication omits:\n\n"
        "- PNG/JPG/PDF visual outputs;\n"
        "- raw and merged station-coordinate tables;\n"
        "- generated backup siblings, temporary files, server checkpoints, and logs not required for QA;\n"
        "- the 16.18 GiB cross-region browseable copy itself; and\n"
        "- all credential files, private API notes, and environment files.\n\n"
        "Final merged point-time tables, overall and regional analysis CSVs, "
        "success/failure summaries, source audits, scripts, and canonical "
        "guidance are included.\n",
        encoding="utf-8",
    )
    errors = secret_hits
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
            manifest_path.relative_to(target_root).as_posix(),
            omissions_path.relative_to(target_root).as_posix(),
        ],
        "input_row_count": len(files),
        "output_row_count": len(rows),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": len(errors),
        "publication_total_bytes": sum(int(row["size_bytes"]) for row in rows),
        "maximum_file_bytes": max((int(row["size_bytes"]) for row in rows), default=0),
        "secret_scan_hits": secret_hits,
        "max_file_gate_bytes": args.max_file_bytes,
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(qa_path, qa)
    elapsed = max(time.monotonic() - started, 0.001)
    progress.update(
        {
            "status": "failed" if errors else "completed",
            "updated_at_utc": utc_now(),
            "processed_items": len(files),
            "success_count": len(rows),
            "failure_count": len(errors),
            "elapsed_sec": round(elapsed, 3),
            "rate_per_min": round(len(files) / elapsed * 60, 3),
            "estimated_remaining_sec": 0,
            "output_files": qa["output_files"] + [qa_path.relative_to(target_root).as_posix()],
            "errors_tail": errors[-10:],
            "message": "GitHub publication materialized." if not errors else "GitHub publication blocked by secret scan.",
        }
    )
    atomic_write_json(progress_path, progress)
    return 1 if errors else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--target-root", type=Path, required=True)
    parser.add_argument("--max-file-bytes", type=int, default=95 * 1024 * 1024)
    parser.add_argument("--exec-plan-path", required=True)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    return run(build_parser().parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
