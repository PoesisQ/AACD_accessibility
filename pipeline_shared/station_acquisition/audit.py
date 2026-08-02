from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Dict, List

from .io_utils import atomic_write_json, sha256_file, utc_now


def _csv_rows(path: Path) -> int:
    if not path.is_file():
        return 0
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def _accepted_csv_path(
    repo_root: Path, source_dir: Path, manifest: Dict[str, Any]
) -> Path:
    canonical = source_dir / "parsed" / "records_standardized.csv"
    if canonical.is_file():
        return canonical
    candidates: List[Path] = []
    for relative in manifest.get("output_files", []) or []:
        output_path = (repo_root / str(relative)).resolve()
        try:
            output_path.relative_to(repo_root)
        except ValueError:
            continue
        lowered = output_path.name.lower()
        if (
            output_path.is_file()
            and lowered.endswith("_standardized.csv")
            and "address_only" not in lowered
            and "rejected" not in lowered
        ):
            candidates.append(output_path)
    return candidates[0] if len(candidates) == 1 else canonical


def audit_run(repo_root: Path, run_dir: Path, *, repair_shared_hashes: bool = False) -> Dict[str, Any]:
    repo_root = repo_root.resolve()
    run_dir = run_dir.resolve()
    try:
        run_dir.relative_to(repo_root)
    except ValueError as exc:
        raise ValueError("Run directory must be inside the repository") from exc

    results: List[Dict[str, Any]] = []
    errors: List[Dict[str, Any]] = []
    repaired = 0
    for manifest_path in sorted(run_dir.glob("*/*/*/source_manifest.json")):
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        declared = list(
            dict.fromkeys(
                list(manifest.get("raw_files", []))
                + list(manifest.get("shared_raw_paths", []))
            )
        )
        hashes: Dict[str, str] = dict(manifest.get("raw_sha256", {}))
        missing_files: List[str] = []
        hash_mismatches: List[str] = []
        for relative in declared:
            raw_path = (repo_root / relative).resolve()
            try:
                raw_path.relative_to(repo_root)
            except ValueError:
                missing_files.append(relative)
                continue
            if not raw_path.is_file():
                missing_files.append(relative)
                continue
            actual_hash = sha256_file(raw_path)
            if hashes.get(relative) != actual_hash:
                hash_mismatches.append(relative)
                if repair_shared_hashes:
                    hashes[relative] = actual_hash
        source_dir = manifest_path.parent
        actual_counts = {
            "accepted_coordinate_rows": _csv_rows(
                _accepted_csv_path(repo_root, source_dir, manifest)
            ),
            "address_only_rows": _csv_rows(source_dir / "parsed" / "address_only.csv"),
            "rejected_coordinate_rows": _csv_rows(source_dir / "qa" / "rejected_coordinates.csv"),
        }
        count_mismatches = {
            field: {"manifest": int(manifest.get(field, 0)), "actual": actual}
            for field, actual in actual_counts.items()
            if int(manifest.get(field, 0)) != actual
        }
        if repair_shared_hashes and hash_mismatches and not missing_files:
            manifest["raw_sha256"] = hashes
            atomic_write_json(manifest_path, manifest)
            qa_path = source_dir / "qa_summary.json"
            if qa_path.is_file():
                qa = json.loads(qa_path.read_text(encoding="utf-8"))
                qa["input_files"] = declared
                atomic_write_json(qa_path, qa)
            repaired += 1
            hash_mismatches = []
        result = {
            "manifest_path": str(manifest_path.relative_to(repo_root)).replace("\\", "/"),
            "declared_raw_files": len(declared),
            "hashed_raw_files": len(hashes),
            "missing_files": missing_files,
            "hash_mismatches": hash_mismatches,
            "count_mismatches": count_mismatches,
        }
        results.append(result)
        if missing_files or hash_mismatches or count_mismatches:
            errors.append(result)

    payload = {
        "schema_version": "1.0",
        "stage": "station_source_manifest_audit",
        "created_at_utc": utc_now(),
        "run_dir": str(run_dir.relative_to(repo_root)).replace("\\", "/"),
        "manifest_count": len(results),
        "repaired_manifest_count": repaired,
        "error_count": len(errors),
        "status": "completed" if not errors else "failed",
        "results": results,
        "errors": errors,
    }
    atomic_write_json(run_dir / "manifest_audit.json", payload)
    return payload
