"""Prepare validated browseable Stage 6 delivery folders for route-result regions."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import shutil
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Sequence, Tuple


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc, write_csv
from pipeline_shared.refresh_multi_region_station_evidence import JOBS


REGIONS = tuple(JOBS)
DEFAULT_PLAN = ".agent/plans/active/2026-07-30_multi-region-route-recompute-server.md"
DEFAULT_DELIVERY_NAME = "route_results_station_refresh_20260730"
AUTOMATION_ROOT = REPO_ROOT / "pipeline_shared/route_automation/multi_region_20260730"
POSTPROCESS_ROOT = AUTOMATION_ROOT / "postprocessing"
FORBIDDEN_NAMES = {"API.md", "EU_API.md", "SE_API.md", "LA_API.md", ".env"}
ARCHIVE_SUFFIXES = {".zip", ".7z", ".tar", ".gz", ".tgz", ".rar"}
SECRET_PATTERNS = (
    re.compile(rb"AIza[0-9A-Za-z_-]{20,}"),
    re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    re.compile(
        rb"(?i)(?:^|[?&;,])(?:api[_-]?key|access[_-]?token|token|key)="
        rb"(?!REDACTED(?:[&\s)]|$))[^&\s)]+"
    ),
)
REQUIRED_TASK_FILES = (
    "point_times_standardized.csv",
    "overall_summary_standardized.csv",
    "regional_summary_standardized.csv",
    "distribution_pdf_curve.png",
    "region_map_mean_drive_time.png",
)
REQUIRED_ROOT_FILES = (
    "stations_standardized_merged.csv",
    "station_source_contribution_counts.csv",
    "station_source_overlap_combinations.csv",
    "station_source_priority_attribution_counts.csv",
    "point_times_standardized_merged.csv",
    "overall_summary_standardized_merged.csv",
    "regional_summary_standardized_merged.csv",
    "results_source_audit.csv",
    "results_delivery_manifest.csv",
    "route_task_success_failure_summary.csv",
    "source_inventory_audit.csv",
    "source_inventory_validation.qa.json",
    "MISSING_AND_EXCLUDED.md",
)
INVENTORY_FIELDS = [
    "delivery_path",
    "repo_source_path",
    "content_type",
    "size_bytes",
    "sha256",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build browseable non-archive result deliveries for one or more regions."
    )
    parser.add_argument("--region-group", action="append", choices=REGIONS)
    parser.add_argument("--delivery-name", default=DEFAULT_DELIVERY_NAME)
    parser.add_argument("--postprocess-root", type=Path, default=POSTPROCESS_ROOT)
    parser.add_argument("--exec-plan-path", default=DEFAULT_PLAN)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path).replace("\\", "/")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def secret_hits(path: Path) -> List[int]:
    hits = set()
    overlap = b""
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(4 * 1024 * 1024), b""):
            payload = overlap + block
            for index, pattern in enumerate(SECRET_PATTERNS):
                if pattern.search(payload):
                    hits.add(index)
            overlap = payload[-512:]
    return sorted(hits)


def safe_child(path: Path, parent: Path) -> None:
    resolved = path.resolve()
    base = parent.resolve()
    if resolved == base or base not in resolved.parents:
        raise RuntimeError(f"Unsafe delivery path outside {parent}: {path}")


def region_slug(region: str) -> str:
    return region.lower().replace("-", "_")


def load_csv(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def source_table(region: str) -> Path:
    configured = REPO_ROOT / JOBS[region]["table"]
    if not configured.is_file():
        raise FileNotFoundError(configured)
    return configured


def latest_readiness(region_root: Path) -> Path:
    candidates = sorted(
        region_root.joinpath("Sources").glob("source_readiness_matrix_*.csv"),
        key=lambda path: path.name,
    )
    current = [path for path in candidates if ".backup_" not in path.name]
    if not current:
        raise FileNotFoundError(f"No current source readiness matrix under {region_root / 'Sources'}")
    return current[-1]


def sync_results_missing_note(region_root: Path, *, overwrite: bool) -> Path:
    """Keep the Results compatibility copy identical to current source evidence."""
    source = region_root / "Sources/MISSING_AND_EXCLUDED.md"
    destination = region_root / "Results/MISSING_AND_EXCLUDED.md"
    if not source.is_file() or source.stat().st_size <= 0:
        raise FileNotFoundError(f"Missing or empty canonical exclusion note: {source}")
    if destination.is_file() and destination.read_bytes() == source.read_bytes():
        return destination
    if destination.exists() and not overwrite:
        raise RuntimeError(
            f"Stale Results exclusion note requires --overwrite: {destination}"
        )
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, destination)
    return destination


def collect_copy_pairs(
    *,
    region: str,
    region_manifest: Path,
    staging: Path,
) -> tuple[List[Tuple[Path, Path, str]], List[str]]:
    region_root = REPO_ROOT / region
    results_root = region_root / "Results"
    manifest_rows = load_csv(region_manifest)
    expected_tasks = {(row["country_code"], row["station_type"]) for row in manifest_rows}
    if not expected_tasks:
        raise RuntimeError(f"Empty regional postprocessing manifest: {region_manifest}")

    pairs: List[Tuple[Path, Path, str]] = []
    seen_destinations = set()

    def add(source: Path, relative: Path, content_type: str) -> None:
        if not source.is_file() or source.stat().st_size <= 0:
            raise FileNotFoundError(f"Missing or empty delivery input: {source}")
        if source.name in FORBIDDEN_NAMES or source.suffix.lower() in ARCHIVE_SUFFIXES:
            raise RuntimeError(f"Forbidden delivery input: {source}")
        destination = staging / relative
        key = destination.as_posix().lower()
        if key in seen_destinations:
            return
        seen_destinations.add(key)
        pairs.append((source, destination, content_type))

    for name in REQUIRED_ROOT_FILES:
        add(results_root / name, Path("Results") / name, "regional_result")

    for source in sorted(path for path in results_root.iterdir() if path.is_file()):
        if source.name in {"final_delivery.progress.json", "final_delivery.qa.json"}:
            continue
        if source.suffix.lower() in ARCHIVE_SUFFIXES or source.name in FORBIDDEN_NAMES:
            continue
        add(source, Path("Results") / source.name, "regional_result")

    for country_code, station_type in sorted(expected_tasks):
        task_dir = results_root / f"Results_{country_code}" / station_type
        station_name = f"stations_{country_code.lower()}_{station_type.lower()}_standardized.csv"
        for name in (*REQUIRED_TASK_FILES, station_name):
            add(
                task_dir / name,
                Path("Results") / f"Results_{country_code}" / station_type / name,
                "country_result",
            )
        country_count = (
            results_root
            / f"Results_{country_code}"
            / f"station_count_distribution_{station_type.lower()}.png"
        )
        add(
            country_count,
            Path("Results")
            / f"Results_{country_code}"
            / country_count.name,
            "country_visual",
        )

    visuals_root = results_root / "Visuals"
    if not visuals_root.is_dir():
        raise FileNotFoundError(visuals_root)
    for source in sorted(path for path in visuals_root.rglob("*") if path.is_file()):
        if source.suffix.lower() in ARCHIVE_SUFFIXES or source.name in FORBIDDEN_NAMES:
            continue
        add(
            source,
            Path("Results") / "Visuals" / source.relative_to(visuals_root),
            "visual",
        )
    for station_type in sorted({station_type for _, station_type in expected_tasks}):
        type_lower = station_type.lower()
        required_regional = (
            ("AdminStationCount", f"regional_admin_station_count_{type_lower}.png"),
            ("AdminMeanDriveTime", f"regional_admin_mean_drive_time_{type_lower}.png"),
            ("CountryStationCount", f"regional_country_station_count_{type_lower}.png"),
            ("CountryStationDensity", f"regional_country_station_density_{type_lower}.png"),
            ("CountryMeanDriveTime", f"regional_country_mean_drive_time_{type_lower}.png"),
        )
        for family, name in required_regional:
            path = visuals_root / "Regional" / family / name
            if not path.is_file() or path.stat().st_size <= 0:
                raise FileNotFoundError(f"Missing canonical regional visual: {path}")

    table = source_table(region)
    source_inputs = (
        table,
        region_root / "Sources/source_inventory_provider_map.json",
        latest_readiness(region_root),
        region_root / "Sources/MISSING_AND_EXCLUDED.md",
        region_root / "Sources/站点来源贡献统计.md",
        REPO_ROOT / "全球分区国家清单_整合版.md",
    )
    for source in source_inputs:
        add(source, Path("Sources") / source.name, "source_evidence")
    add(
        region_manifest,
        Path("DeliveryInventory") / region_manifest.name,
        "scope_manifest",
    )

    expected_country_dirs = {f"Results_{country}" for country, _ in expected_tasks}
    extra_dirs = sorted(
        path.name
        for path in results_root.glob("Results_*")
        if path.is_dir() and path.name not in expected_country_dirs
    )
    return pairs, extra_dirs


def copy_pairs(
    pairs: Sequence[Tuple[Path, Path, str]],
    *,
    staging: Path,
    progress_path: Path,
    base_progress: Dict[str, object],
    started_monotonic: float,
) -> List[Dict[str, object]]:
    inventory: List[Dict[str, object]] = []
    last_update = time.monotonic()
    for index, (source, destination, content_type) in enumerate(pairs, start=1):
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        source_hash = sha256_file(source)
        delivered_hash = sha256_file(destination)
        if source_hash != delivered_hash:
            raise RuntimeError(f"Copy hash mismatch: {source} -> {destination}")
        inventory.append(
            {
                "delivery_path": destination.relative_to(staging).as_posix(),
                "repo_source_path": repo_rel(source),
                "content_type": content_type,
                "size_bytes": destination.stat().st_size,
                "sha256": delivered_hash,
            }
        )
        now = time.monotonic()
        if index % 100 == 0 or now - last_update >= 25 or index == len(pairs):
            atomic_write_json(
                progress_path,
                {
                    **{k: v for k, v in base_progress.items() if not k.startswith("_")},
                    "updated_at_utc": timestamp_utc(),
                    "processed_items": index,
                    "success_count": index,
                    "last_processed_id": destination.relative_to(staging).as_posix(),
                    "elapsed_sec": round(now - started_monotonic, 2),
                    "message": f"Copied {index}/{len(pairs)} delivery payload files.",
                },
            )
            last_update = now
    return inventory


def run_source_package_validation(
    *,
    region: str,
    package_dir: Path,
    exec_plan_path: str,
    heartbeat_path: Path,
    heartbeat_payload: Dict[str, object],
    started_monotonic: float,
    processed_items: int,
) -> None:
    config = JOBS[region]
    region_root = REPO_ROOT / region
    command = [
        sys.executable,
        str(REPO_ROOT / "pipeline_shared/validate_region_source_inventory.py"),
        "--region-group",
        region,
        "--global-heading",
        str(config["heading"]),
        "--region-table",
        str(source_table(region)),
        "--provider-map",
        str(region_root / "Sources/source_inventory_provider_map.json"),
        "--stations-csv",
        str(region_root / "Results/stations_standardized_merged.csv"),
        "--audit-csv",
        str(region_root / "Results/source_inventory_audit.csv"),
        "--progress-json",
        str(region_root / "Results/source_inventory_validation.progress.json"),
        "--qa-json",
        str(region_root / "Results/source_inventory_validation.qa.json"),
        "--package-dir",
        str(package_dir),
        "--package-member",
        f"Sources/{source_table(region).name}",
        "--exec-plan-path",
        exec_plan_path,
    ]
    if config.get("allow_global_subset"):
        command.append("--allow-global-subset")
    process = subprocess.Popen(
        command,
        cwd=REPO_ROOT,
        text=True,
        encoding="utf-8",
        errors="replace",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    while process.poll() is None:
        time.sleep(5)
        atomic_write_json(
            heartbeat_path,
            {
                **heartbeat_payload,
                "updated_at_utc": timestamp_utc(),
                "processed_items": processed_items,
                "success_count": processed_items,
                "elapsed_sec": round(time.monotonic() - started_monotonic, 2),
                "message": f"Running package-aware source validation for {region}.",
            },
        )
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        raise RuntimeError(
            f"Package-aware source validation failed for {region}: "
            f"{(stdout or '')[-1000:]} {(stderr or '')[-1000:]}"
        )
    qa = json.loads(
        (region_root / "Results/source_inventory_validation.qa.json").read_text(
            encoding="utf-8-sig"
        )
    )
    if (
        qa.get("status") != "completed"
        or int(qa.get("error_count") or 0) != 0
        or not qa.get("package_checked")
        or not qa.get("package_table_matches_current")
    ):
        raise RuntimeError(f"Package-aware source QA did not pass for {region}.")
    shutil.copy2(
        region_root / "Results/source_inventory_audit.csv",
        package_dir / "Results/source_inventory_audit.csv",
    )
    shutil.copy2(
        region_root / "Results/source_inventory_validation.qa.json",
        package_dir / "Results/source_inventory_validation.qa.json",
    )
    shutil.copy2(
        region_root / "Results/source_inventory_validation.progress.json",
        package_dir / "Results/source_inventory_validation.progress.json",
    )


def validate_task_scope(delivery_dir: Path, manifest_rows: Sequence[Dict[str, str]]) -> List[str]:
    errors: List[str] = []
    for row in manifest_rows:
        task_dir = (
            delivery_dir
            / "Results"
            / f"Results_{row['country_code']}"
            / row["station_type"]
        )
        station_name = (
            f"stations_{row['country_code'].lower()}_"
            f"{row['station_type'].lower()}_standardized.csv"
        )
        for name in (*REQUIRED_TASK_FILES, station_name):
            path = task_dir / name
            if not path.is_file() or path.stat().st_size <= 0:
                errors.append(path.relative_to(delivery_dir).as_posix())
    return errors


def final_inventory(delivery_dir: Path) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    controls = {
        "DeliveryInventory/delivery_manifest.csv",
        "DeliveryInventory/delivery_qa.json",
    }
    for path in sorted(item for item in delivery_dir.rglob("*") if item.is_file()):
        relative = path.relative_to(delivery_dir).as_posix()
        if relative in controls:
            continue
        rows.append(
            {
                "delivery_path": relative,
                "repo_source_path": "",
                "content_type": "validated_payload",
                "size_bytes": path.stat().st_size,
                "sha256": sha256_file(path),
            }
        )
    return rows


def prepare_region(args: argparse.Namespace, region: str) -> Dict[str, object]:
    region_root = REPO_ROOT / region
    delivery_parent = region_root / "Delivery"
    delivery_dir = delivery_parent / args.delivery_name
    safe_child(delivery_dir, delivery_parent)
    manifest = (
        args.postprocess_root
        / f"{region_slug(region)}_route_completed_manifest.csv"
    )
    manifest_rows = load_csv(manifest)
    if not manifest_rows:
        raise RuntimeError(f"Empty final region manifest: {manifest}")
    sync_results_missing_note(region_root, overwrite=args.overwrite)
    staging = delivery_parent / f".{args.delivery_name}.staging-{uuid.uuid4().hex}"
    safe_child(staging, delivery_parent)
    staging.mkdir(parents=True, exist_ok=False)
    progress_path = region_root / "Results/final_delivery.progress.json"
    qa_path = region_root / "Results/final_delivery.qa.json"
    pairs, extra_result_dirs = collect_copy_pairs(
        region=region,
        region_manifest=manifest,
        staging=staging,
    )
    started = time.monotonic()
    base_progress: Dict[str, object] = {
        "schema_version": "1.0",
        "task_id": f"{region_slug(region)}_results_delivery_{timestamp_utc().replace(':', '-')}",
        "stage": "delivery_folder_preparation",
        "country_code": "MULTI",
        "region_group": region,
        "station_type": "MULTI",
        "status": "running",
        "started_at_utc": timestamp_utc(),
        "updated_at_utc": timestamp_utc(),
        "input_files": [repo_rel(manifest), repo_rel(region_root / "Results")],
        "output_files": [repo_rel(delivery_dir), repo_rel(qa_path)],
        "total_items": len(pairs),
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
        "message": "Building browseable final results delivery in staging.",
        "exec_plan_path": args.exec_plan_path,
    }
    progress_payload = {k: v for k, v in base_progress.items() if not k.startswith("_")}
    atomic_write_json(progress_path, progress_payload)
    backup_path: Path | None = None
    promoted = False
    try:
        copy_pairs(
            pairs,
            staging=staging,
            progress_path=progress_path,
            base_progress=base_progress,
            started_monotonic=started,
        )
        pre_secret_hits: List[str] = []
        for path in sorted(item for item in staging.rglob("*") if item.is_file()):
            hits = secret_hits(path)
            if hits:
                pre_secret_hits.append(
                    f"{path.relative_to(staging).as_posix()}:{','.join(map(str, hits))}"
                )
        if pre_secret_hits:
            raise RuntimeError(f"Secret scan hits in staged delivery: {pre_secret_hits[:10]}")
        missing_task_files = validate_task_scope(staging, manifest_rows)
        if missing_task_files:
            raise RuntimeError(f"Missing task delivery files: {missing_task_files[:20]}")
        delivered_table = staging / "Sources" / source_table(region).name
        if delivered_table.read_bytes() != source_table(region).read_bytes():
            raise RuntimeError("Staged source table differs from the current regional source table.")

        if delivery_dir.exists():
            if not args.overwrite:
                raise FileExistsError(
                    f"Delivery exists; use --overwrite for recoverable replacement: {delivery_dir}"
                )
            backup_parent = delivery_parent / "Legacy/FolderBackups"
            backup_parent.mkdir(parents=True, exist_ok=True)
            backup_path = backup_parent / f"{args.delivery_name}_{utc_stamp()}"
            safe_child(backup_path, delivery_parent)
            delivery_dir.replace(backup_path)
        staging.replace(delivery_dir)
        promoted = True

        run_source_package_validation(
            region=region,
            package_dir=delivery_dir,
            exec_plan_path=args.exec_plan_path,
            heartbeat_path=progress_path,
            heartbeat_payload=progress_payload,
            started_monotonic=started,
            processed_items=len(pairs),
        )
        final_rows = final_inventory(delivery_dir)
        inventory_path = delivery_dir / "DeliveryInventory/delivery_manifest.csv"
        write_csv(inventory_path, INVENTORY_FIELDS, final_rows)
        final_secret_hits: List[str] = []
        forbidden_files: List[str] = []
        archives: List[str] = []
        for path in sorted(item for item in delivery_dir.rglob("*") if item.is_file()):
            relative = path.relative_to(delivery_dir).as_posix()
            if path.name in FORBIDDEN_NAMES:
                forbidden_files.append(relative)
            if path.suffix.lower() in ARCHIVE_SUFFIXES:
                archives.append(relative)
            hits = secret_hits(path)
            if hits:
                final_secret_hits.append(f"{relative}:{','.join(map(str, hits))}")
        if forbidden_files or archives or final_secret_hits:
            raise RuntimeError(
                f"Final delivery scan failed: forbidden={forbidden_files}, "
                f"archives={archives}, secret_hits={final_secret_hits[:10]}"
            )
        missing_task_files = validate_task_scope(delivery_dir, manifest_rows)
        if missing_task_files:
            raise RuntimeError(f"Final task scope validation failed: {missing_task_files[:20]}")
        source_qa = json.loads(
            (delivery_dir / "Results/source_inventory_validation.qa.json").read_text(
                encoding="utf-8-sig"
            )
        )
        qa_payload = {
            "schema_version": "1.0",
            "task_id": base_progress["task_id"],
            "stage": "delivery_folder_preparation",
            "country_code": "MULTI",
            "region_group": region,
            "station_type": "MULTI",
            "status": "completed",
            "created_at_utc": timestamp_utc(),
            "updated_at_utc": timestamp_utc(),
            "input_files": [repo_rel(manifest), repo_rel(region_root / "Results")],
            "output_files": [repo_rel(delivery_dir), repo_rel(inventory_path)],
            "input_row_count": len(manifest_rows),
            "output_row_count": len(manifest_rows),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": len(extra_result_dirs),
            "error_count": 0,
            "delivery_mode": "folder",
            "delivery_dir": repo_rel(delivery_dir),
            "delivery_payload_file_count": len(final_rows),
            "delivery_total_file_count": len(final_rows) + 2,
            "inventory_sha256": sha256_file(inventory_path),
            "per_file_hash_mismatch_count": 0,
            "forbidden_file_count": 0,
            "secret_scan_hit_count": 0,
            "source_table_delivery_path": f"Sources/{source_table(region).name}",
            "source_table_sha256": sha256_file(source_table(region)),
            "source_table_matches_current": True,
            "source_inventory_package_checked": source_qa.get("package_checked"),
            "source_inventory_package_matches": source_qa.get(
                "package_table_matches_current"
            ),
            "compressed_archive_created": False,
            "replaced_delivery_backup": repo_rel(backup_path) if backup_path else "",
            "excluded_extra_results_directories": extra_result_dirs,
            "task_count": len(manifest_rows),
            "exec_plan_path": args.exec_plan_path,
            "notes": [
                "The delivery is a browseable folder; no compressed archive was created.",
                "Only manifest-derived Results_<ISO3>/<TYPE> task folders were copied; extra legacy result directories are listed but not deleted.",
                "The packaged regional source table was package-aware validated against accepted merged station provenance and the global master.",
            ],
        }
        delivery_qa_path = delivery_dir / "DeliveryInventory/delivery_qa.json"
        atomic_write_json(delivery_qa_path, qa_payload)
        atomic_write_json(qa_path, qa_payload)
        atomic_write_json(
            progress_path,
            {
                **progress_payload,
                "status": "completed",
                "updated_at_utc": timestamp_utc(),
                "processed_items": len(pairs),
                "success_count": len(pairs),
                "elapsed_sec": round(time.monotonic() - started, 2),
                "estimated_remaining_sec": 0,
                "checkpoint_files": [repo_rel(inventory_path)],
                "message": "Browseable final results delivery completed and validated.",
            },
        )
        return qa_payload
    except Exception as exc:
        atomic_write_json(
            progress_path,
            {
                **progress_payload,
                "status": "failed",
                "updated_at_utc": timestamp_utc(),
                "failure_count": 1,
                "elapsed_sec": round(time.monotonic() - started, 2),
                "errors_tail": [{"message": str(exc)}],
                "message": "Final results delivery failed validation.",
            },
        )
        if staging.exists():
            failed_parent = delivery_parent / "Legacy/FailedStaging"
            failed_parent.mkdir(parents=True, exist_ok=True)
            failed = failed_parent / f"{args.delivery_name}_{utc_stamp()}"
            safe_child(failed, delivery_parent)
            staging.replace(failed)
        elif promoted and delivery_dir.exists():
            failed_parent = delivery_parent / "Legacy/FailedStaging"
            failed_parent.mkdir(parents=True, exist_ok=True)
            failed = failed_parent / f"{args.delivery_name}_{utc_stamp()}"
            safe_child(failed, delivery_parent)
            delivery_dir.replace(failed)
            if backup_path and backup_path.exists():
                backup_path.replace(delivery_dir)
        raise


def main() -> None:
    args = parse_args()
    regions = args.region_group or list(REGIONS)
    results = [prepare_region(args, region) for region in regions]
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
