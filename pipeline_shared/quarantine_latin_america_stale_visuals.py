from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
REGION_ROOT = REPO_ROOT / "Latin_America"
RESULTS_ROOT = REGION_ROOT / "Results"
DEFAULT_MANIFEST = REGION_ROOT / "RouteAutomation/latin_america_current_route_task_manifest.csv"
DEFAULT_AUDIT = RESULTS_ROOT / "stale_visual_quarantine_manifest.csv"
DEFAULT_QA = RESULTS_ROOT / "stale_visual_quarantine.qa.json"
EXEC_PLAN_PATH = ".agent/plans/completed/2026-07-24_latin-america-matching-route-scheduler.md"


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def assert_within(path: Path, parent: Path) -> None:
    resolved = path.resolve()
    root = parent.resolve()
    if resolved != root and root not in resolved.parents:
        raise RuntimeError(f"Resolved path escapes intended root: {path}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Move stale generated country station-count maps into explicit Legacy paths."
    )
    parser.add_argument("--manifest-csv", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--audit-csv", type=Path, default=DEFAULT_AUDIT)
    parser.add_argument("--qa-json", type=Path, default=DEFAULT_QA)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    with args.manifest_csv.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = [
            row
            for row in csv.DictReader(handle)
            if row.get("status") == "completed"
        ]
    allowed = {(row["country_code"], row["station_type"]) for row in rows}
    countries = sorted({row["country_code"] for row in rows})
    moved: list[dict[str, str | int]] = []
    for iso3 in countries:
        candidates: list[tuple[str, Path, Path]] = []
        for station_type in ("PTR", "EV", "CNG", "HYD"):
            if (iso3, station_type) in allowed:
                continue
            name = f"station_count_distribution_{station_type.lower()}.png"
            legacy_root = RESULTS_ROOT / "Visuals/Legacy/Countries" / iso3 / "StationCount"
            candidates.extend(
                [
                    (
                        "country_local",
                        REGION_ROOT / iso3 / f"Results_{iso3}" / name,
                        REGION_ROOT / iso3 / f"Results_{iso3}" / "Legacy/StationCount" / name,
                    ),
                    (
                        "delivery_country_root",
                        RESULTS_ROOT / f"Results_{iso3}" / name,
                        legacy_root / f"delivery_root__{name}",
                    ),
                    (
                        "structured_browsing",
                        RESULTS_ROOT / "Visuals/Countries" / iso3 / "StationCount" / name,
                        legacy_root / f"structured__{name}",
                    ),
                ]
            )
        for layer, source, destination in candidates:
            if not source.exists():
                continue
            assert_within(source, REGION_ROOT)
            assert_within(destination, REGION_ROOT)
            if destination.exists() and not args.overwrite:
                raise FileExistsError(f"Refusing to replace existing legacy file: {rel(destination)}")
            source_hash = sha256(source)
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.exists():
                destination.unlink()
            shutil.move(str(source), str(destination))
            if sha256(destination) != source_hash:
                raise RuntimeError(f"Hash changed while moving {rel(source)}")
            moved.append(
                {
                    "country_code": iso3,
                    "station_type": source.stem.removeprefix("station_count_distribution_").upper(),
                    "source_layer": layer,
                    "original_path": rel(source),
                    "legacy_path": rel(destination),
                    "size_bytes": destination.stat().st_size,
                    "sha256": source_hash,
                    "reason": "country/type is absent from the current completed route manifest",
                }
            )
    args.audit_csv.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "country_code",
        "station_type",
        "source_layer",
        "original_path",
        "legacy_path",
        "size_bytes",
        "sha256",
        "reason",
    ]
    temp = args.audit_csv.with_suffix(args.audit_csv.suffix + ".tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(moved)
    temp.replace(args.audit_csv)
    qa = {
        "schema_version": "1.0",
        "task_id": f"latin_america_stale_visual_quarantine_{utc_now().replace(':', '-')}",
        "stage": "visual_inventory_cleanup",
        "country_code": "LATAM",
        "region_group": "Latin_America",
        "station_type": "MULTI",
        "status": "completed",
        "created_at_utc": utc_now(),
        "input_files": [rel(args.manifest_csv)],
        "output_files": [rel(args.audit_csv)],
        "input_row_count": len(rows),
        "output_row_count": len(moved),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": 0,
        "error_count": 0,
        "moved_file_count": len(moved),
        "moved_country_count": len({row["country_code"] for row in moved}),
        "moved_station_types": sorted({str(row["station_type"]) for row in moved}),
        "recoverable": True,
        "exec_plan_path": EXEC_PLAN_PATH,
        "notes": [
            "Only generated country station-count PNGs outside the explicit current route scope were moved.",
            "Files remain recoverable from their recorded Legacy paths; no raw source, station table, route result, or current visual was deleted.",
        ],
    }
    args.qa_json.parent.mkdir(parents=True, exist_ok=True)
    temp_qa = args.qa_json.with_suffix(args.qa_json.suffix + ".tmp")
    temp_qa.write_text(json.dumps(qa, ensure_ascii=False, indent=2), encoding="utf-8")
    temp_qa.replace(args.qa_json)


if __name__ == "__main__":
    main()
