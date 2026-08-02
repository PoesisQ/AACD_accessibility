"""Validate AAACDEIM's canonical guidance and ExecPlan documentation graph."""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path
from typing import Dict, Iterable, List, Tuple


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LOG_DIR = REPO_ROOT / "pipeline_shared" / "logs"

CANONICAL_FILES = {
    "AGENTS.md": REPO_ROOT / "AGENTS.md",
    "guidance_index.md": REPO_ROOT / "pipeline_shared" / "docs" / "guidance_index.md",
    "pipeline_workflow.md": REPO_ROOT / "pipeline_shared" / "docs" / "pipeline_workflow.md",
    "standardized_schemas.md": REPO_ROOT / "pipeline_shared" / "docs" / "standardized_schemas.md",
    "progress_json_schema.md": REPO_ROOT / "pipeline_shared" / "docs" / "progress_json_schema.md",
    "route_api_rules.md": REPO_ROOT / "pipeline_shared" / "docs" / "route_api_rules.md",
    "visualization_rules.md": REPO_ROOT / "pipeline_shared" / "docs" / "visualization_rules.md",
    "encoding_rules.md": REPO_ROOT / "pipeline_shared" / "docs" / "encoding_rules.md",
    "lessons_learned.md": REPO_ROOT / "pipeline_shared" / "docs" / "lessons_learned.md",
    "geospatial_asset_rules.md": REPO_ROOT / "pipeline_shared" / "docs" / "geospatial_asset_rules.md",
    "source_inventory_rules.md": REPO_ROOT / "pipeline_shared" / "docs" / "source_inventory_rules.md",
    "全球分区国家清单_整合版.md": REPO_ROOT / "全球分区国家清单_整合版.md",
    "PLANS.md": REPO_ROOT / ".agent" / "plans" / "PLANS.md",
    "INDEX.md": REPO_ROOT / ".agent" / "plans" / "INDEX.md",
    "template_country_pipeline.md": REPO_ROOT / ".agent" / "plans" / "template_country_pipeline.md",
    "template_batch_pipeline.md": REPO_ROOT / ".agent" / "plans" / "template_batch_pipeline.md",
}


def write_json(path: Path, payload: Dict[str, object]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    text = json.dumps(payload, ensure_ascii=False, indent=2)
    last_error = None
    for _ in range(3):
        try:
            temp_path.write_text(text, encoding="utf-8")
            temp_path.replace(path)
            return path
        except PermissionError as exc:
            last_error = exc
            time.sleep(1.0)

    fallback_path = path.with_name(f"{path.stem}_rebuilt{path.suffix}")
    fallback_temp_path = fallback_path.with_suffix(fallback_path.suffix + ".tmp")
    for _ in range(3):
        try:
            fallback_temp_path.write_text(text, encoding="utf-8")
            fallback_temp_path.replace(fallback_path)
            return fallback_path
        except PermissionError as exc:
            last_error = exc
            time.sleep(1.0)
    if last_error is not None:
        raise last_error
    return path


def repo_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def require_contains(
    text_by_name: Dict[str, str],
    document_name: str,
    expected: Iterable[str],
    errors: List[str],
) -> None:
    content = text_by_name.get(document_name, "")
    for token in expected:
        if token.lower() not in content.lower():
            errors.append(f"{document_name} is missing required reference or rule: {token}")


def collect_indexed_plans(index_text: str) -> List[str]:
    return sorted(set(re.findall(r"`((?:active|completed|blocked)/[^`\s]+\.md)`", index_text)))


def validate_docs() -> Tuple[List[str], List[str], List[str]]:
    errors: List[str] = []
    warnings: List[str] = []
    checked_files: List[str] = []
    text_by_name: Dict[str, str] = {}

    for name, path in CANONICAL_FILES.items():
        if not path.exists():
            errors.append(f"Missing canonical file: {repo_rel(path)}")
            continue
        checked_files.append(repo_rel(path))
        text_by_name[name] = read_text(path)

    if errors:
        return errors, warnings, checked_files

    path_case_checked_documents = set(text_by_name) - {"lessons_learned.md"}
    for document_name in path_case_checked_documents:
        content = text_by_name[document_name]
        if "Pipeline_shared" in content:
            errors.append(
                f"{document_name} uses obsolete path casing Pipeline_shared; use pipeline_shared for Linux compatibility"
            )

    require_contains(
        text_by_name,
        "AGENTS.md",
        [
            "guidance_index.md",
            ".agent/plans/PLANS.md",
            ".agent/plans/INDEX.md",
            "validate_guidance_docs.py",
            "exec_plan_path",
            "source_inventory_rules.md",
            "全球分区国家清单_整合版.md",
        ],
        errors,
    )
    require_contains(
        text_by_name,
        "guidance_index.md",
        [
            "Authority and Conflict Order",
            "Required Read Order",
            "Task-to-Document Map",
            "AGENTS.md",
            "PLANS.md",
            "lessons_learned.md",
            "geospatial_asset_rules.md",
            "source_inventory_rules.md",
            "validate_guidance_docs.py",
        ],
        errors,
    )
    require_contains(
        text_by_name,
        "PLANS.md",
        [
            "When a Plan Is Required",
            "Lifecycle and Location",
            "INDEX.md",
            "template_country_pipeline.md",
            "template_batch_pipeline.md",
            "completed/",
            "blocked/",
        ],
        errors,
    )
    require_contains(
        text_by_name,
        "pipeline_workflow.md",
        [
            "guidance_index.md",
            "Planning, Scope, and Documentation Gate",
            "Final-analysis containment rule",
            "scenario-specific packaging",
            "legacy median/max maps",
        ],
        errors,
    )
    require_contains(
        text_by_name,
        "standardized_schemas.md",
        ["guidance_index.md", "ADM0", "scenario-specific delivery", "ExecPlan"],
        errors,
    )
    require_contains(
        text_by_name,
        "progress_json_schema.md",
        ["exec_plan_path", "adm0_origin_filter", "time_by_region_rebuilt.csv"],
        errors,
    )
    require_contains(
        text_by_name,
        "route_api_rules.md",
        ["guidance_index.md", "active ExecPlan", "dry run"],
        errors,
    )
    require_contains(
        text_by_name,
        "visualization_rules.md",
        ["guidance_index.md", "Legacy", "non-canonical", "ADM1"],
        errors,
    )
    require_contains(
        text_by_name,
        "encoding_rules.md",
        ["guidance_index.md", "ExecPlan"],
        errors,
    )
    require_contains(
        text_by_name,
        "lessons_learned.md",
        ["### 19.", "### 20.", "### 21.", "### 24.", "### 25.", "### 43.", "### 44.", "### 45.", "### 46.", "### 47.", "guidance_index.md"],
        errors,
    )
    require_contains(
        text_by_name,
        "geospatial_asset_rules.md",
        ["Country Boundary Structure", "Station Location Structure", "Visual Delivery Structure", "Regional Inventory and Audit", "controlled filename token"],
        errors,
    )
    require_contains(
        text_by_name,
        "source_inventory_rules.md",
        [
            "Positive-Evidence Rule",
            "Credential and Required-Source Gate",
            "Global Master Synchronization",
            "source_inventory_audit.csv",
            "MISSING_AND_EXCLUDED.md",
            "package",
            "browseable directory",
        ],
        errors,
    )
    require_contains(
        text_by_name,
        "全球分区国家清单_整合版.md",
        [
            "Latin_America/Sources/位置信息及来源1.md",
            "Open Charge Map",
            "Overture Maps",
            "建议 ISO3",
        ],
        errors,
    )
    require_contains(
        text_by_name,
        "template_country_pipeline.md",
        ["ADM0", "source audit", "exec_plan_path", "region_map_mean_drive_time.png", "geospatial_asset_rules.md", "source_inventory_rules.md"],
        errors,
    )
    require_contains(
        text_by_name,
        "template_batch_pipeline.md",
        ["Task key", "ADM0", "source audits", "INDEX.md", "geospatial_asset_rules.md", "source_inventory_rules.md"],
        errors,
    )

    country_template = text_by_name["template_country_pipeline.md"]
    for obsolete_required_output in ("region_map_median_drive_time.png", "region_map_max_drive_time.png"):
        if obsolete_required_output in country_template:
            errors.append(
                "template_country_pipeline.md still lists a legacy median/max map as a required canonical output: "
                f"{obsolete_required_output}"
            )

    index_text = text_by_name["INDEX.md"]
    indexed_plans = collect_indexed_plans(index_text)
    if not indexed_plans:
        errors.append(".agent/plans/INDEX.md does not register any plan artifacts")
    for relative_plan in indexed_plans:
        plan_path = REPO_ROOT / ".agent" / "plans" / relative_plan
        if not plan_path.exists():
            errors.append(f"Plan index points to a missing plan: .agent/plans/{relative_plan}")
            continue
        checked_files.append(repo_rel(plan_path))
        plan_text = read_text(plan_path)
        for token in ("## Metadata", "## Progress", "## Validation"):
            if token not in plan_text:
                errors.append(f"Indexed plan lacks required section {token}: .agent/plans/{relative_plan}")
        declared_status = re.search(r"^- `status`: `([^`]+)`", plan_text, flags=re.MULTILINE)
        expected_status = Path(relative_plan).parts[0]
        if declared_status is None:
            errors.append(f"Indexed plan does not declare metadata status: .agent/plans/{relative_plan}")
        elif declared_status.group(1) != expected_status:
            errors.append(
                f"Indexed plan status does not match its lifecycle folder: .agent/plans/{relative_plan} "
                f"declares {declared_status.group(1)!r}, expected {expected_status!r}"
            )

    indexed_plan_set = set(indexed_plans)
    for folder in ("active", "completed", "blocked"):
        folder_path = REPO_ROOT / ".agent" / "plans" / folder
        if not folder_path.exists():
            warnings.append(f"Plan lifecycle folder does not exist yet: .agent/plans/{folder}/")
            continue
        for plan_path in sorted(folder_path.glob("*.md")):
            relative_plan = plan_path.relative_to(REPO_ROOT / ".agent" / "plans").as_posix()
            if relative_plan not in indexed_plan_set:
                errors.append(f"Plan file is not registered in .agent/plans/INDEX.md: .agent/plans/{relative_plan}")

    return errors, warnings, checked_files


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate AAACDEIM canonical guidance and ExecPlan documentation links.")
    parser.add_argument("--log-dir", type=Path, default=DEFAULT_LOG_DIR)
    parser.add_argument(
        "--exec-plan-path",
        default="",
        help="Optional repository-relative ExecPlan path to record in progress and QA JSON.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    progress_path = args.log_dir / "guidance_docs_validation.progress.json"
    qa_path = args.log_dir / "guidance_docs_validation.qa.json"
    started_at = __import__("datetime").datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
    progress: Dict[str, object] = {
        "schema_version": "1.0",
        "task_id": "guidance_docs_validation",
        "stage": "documentation_validation",
        "country_code": "",
        "region_group": "repository-wide",
        "station_type": "",
        "status": "running",
        "started_at_utc": started_at,
        "updated_at_utc": started_at,
        "input_files": [repo_rel(path) for path in CANONICAL_FILES.values()],
        "output_files": [repo_rel(qa_path)],
        "total_items": len(CANONICAL_FILES),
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
        "message": "Starting canonical guidance documentation validation.",
    }
    if args.exec_plan_path:
        progress["exec_plan_path"] = str(args.exec_plan_path).replace("\\", "/")
    write_json(progress_path, progress)

    errors, warnings, checked_files = validate_docs()
    completed_at = __import__("datetime").datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
    status = "completed" if not errors else "failed"
    qa_payload: Dict[str, object] = {
        "schema_version": "1.0",
        "task_id": "guidance_docs_validation",
        "stage": "documentation_validation",
        "country_code": "",
        "region_group": "repository-wide",
        "station_type": "",
        "created_at_utc": completed_at,
        "input_files": [repo_rel(path) for path in CANONICAL_FILES.values()],
        "output_files": [repo_rel(qa_path)],
        "input_row_count": len(CANONICAL_FILES),
        "output_row_count": len(checked_files),
        "required_columns_present": True,
        "missing_required_columns": [],
        "invalid_coordinate_count": 0,
        "duplicate_count": 0,
        "warning_count": len(warnings),
        "error_count": len(errors),
        "notes": [
            "This audit validates canonical documentation references and plan lifecycle links only; it does not validate generated data outputs.",
            "Canonical rule precedence is documented in pipeline_shared/docs/guidance_index.md.",
        ],
        "checked_files": checked_files,
        "warnings": warnings,
        "errors": errors,
    }
    if args.exec_plan_path:
        qa_payload["exec_plan_path"] = str(args.exec_plan_path).replace("\\", "/")
    qa_written_path = write_json(qa_path, qa_payload)
    if qa_written_path != qa_path:
        qa_payload["output_files"] = [repo_rel(qa_written_path)]
        qa_written_path = write_json(qa_written_path, qa_payload)
    progress.update(
        {
            "status": status,
            "updated_at_utc": completed_at,
            "processed_items": len(CANONICAL_FILES),
            "success_count": len(CANONICAL_FILES) - len(errors),
            "failure_count": len(errors),
            "errors_tail": errors[-10:],
            "message": "Documentation validation completed." if not errors else "Documentation validation found errors.",
            "output_files": [repo_rel(qa_written_path)],
            "checkpoint_files": [repo_rel(qa_written_path)],
        }
    )
    write_json(progress_path, progress)
    if errors:
        for error in errors:
            print(f"ERROR: {error}")
        return 1
    for warning in warnings:
        print(f"WARNING: {warning}")
    print(f"Validated {len(checked_files)} canonical guidance and plan files.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
