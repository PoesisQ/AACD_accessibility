from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

import typer

from .config import load_config, validate_config
from .audit import audit_run
from .runner import AcquisitionRunner
from .reconcile import reconcile_all


app = typer.Typer(
    add_completion=False,
    help="Acquire and audit configured regional station-location source data.",
)


def _default_run_id(prefix: str = "latam_station_acquisition") -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return "{}_{}".format(prefix, stamp)


@app.command("validate-config")
def validate_config_command(
    config_dir: Path = typer.Option(
        Path("Latin_America/StationAcquisition/config"),
        "--config-dir",
        help="Directory containing countries.yaml, sources.yaml, yello_seeds.yaml and task_manifest.csv.",
    )
) -> None:
    """Validate the explicit configured country/type scope and source safety rules."""
    config = load_config(config_dir)
    errors = validate_config(config)
    payload = {
        "valid": not errors,
        "country_count": len(config.countries),
        "task_count": len(config.tasks),
        "source_count": len(config.sources),
        "enabled_source_count": sum(source.enabled for source in config.sources),
        "errors": errors,
        "exec_plan_path": config.exec_plan_path,
    }
    typer.echo(json.dumps(payload, ensure_ascii=False, indent=2))
    if errors:
        raise typer.Exit(code=1)


@app.command("run")
def run_command(
    config_dir: Path = typer.Option(
        Path("Latin_America/StationAcquisition/config"),
        "--config-dir",
    ),
    run_id: Optional[str] = typer.Option(None, "--run-id"),
    dry_run: bool = typer.Option(False, "--dry-run", help="Validate and write planned source results without network calls."),
    overwrite: bool = typer.Option(
        False,
        "--overwrite",
        help="Allow replacement of existing generated source-specific tables; raw run evidence remains immutable.",
    ),
    source: List[str] = typer.Option([], "--source", help="Limit to one or more exact source IDs."),
    country: List[str] = typer.Option([], "--country", help="Limit to one or more ISO3 codes."),
    include_disabled: bool = typer.Option(
        False,
        "--include-disabled",
        help=(
            "Run only explicitly named --source IDs even when disabled in the "
            "default regional configuration."
        ),
    ),
) -> None:
    """Run configured sources; one source failure never stops the remaining sources."""
    config = load_config(config_dir)
    errors = validate_config(config)
    if errors:
        typer.echo(json.dumps({"valid": False, "errors": errors}, ensure_ascii=False, indent=2))
        raise typer.Exit(code=1)
    prefix = config.region_group.lower().replace("-", "_")
    effective_run_id = run_id or _default_run_id(
        "{}_station_dry_run".format(prefix)
        if dry_run
        else "{}_station_acquisition".format(prefix)
    )
    runner = AcquisitionRunner(
        config,
        effective_run_id,
        dry_run=dry_run,
        overwrite=overwrite,
        source_filter=source,
        country_filter=country,
        include_disabled=include_disabled,
    )
    results = runner.run()
    summary = {
        "run_id": effective_run_id,
        "run_dir": str(runner.run_dir),
        "result_count": len(results),
        "completed_or_partial": sum(result.status in {"completed", "partial"} for result in results),
        "blocked_or_skipped": sum(result.status in {"blocked", "skipped"} for result in results),
        "failed": sum(result.status == "failed" for result in results),
        "accepted_coordinate_rows": sum(result.accepted_coordinate_rows for result in results),
        "address_only_rows": sum(result.address_only_rows for result in results),
    }
    typer.echo(json.dumps(summary, ensure_ascii=False, indent=2))
    if summary["completed_or_partial"] == 0 and not dry_run:
        raise typer.Exit(code=2)


@app.command("reconcile")
def reconcile_command(
    config_dir: Path = typer.Option(
        Path("Latin_America/StationAcquisition/config"),
        "--config-dir",
    ),
    overwrite: bool = typer.Option(False, "--overwrite"),
    allow_large_drop: bool = typer.Option(
        False,
        "--allow-large-drop",
        help="Allow a >30% merged-row drop only after an ExecPlan records the exact scope and snapshot.",
    ),
    progress_json: Path = typer.Option(
        Path("Latin_America/StationAcquisition/reconcile.progress.json"),
        "--progress-json",
    ),
    qa_json: Path = typer.Option(
        Path("Latin_America/StationAcquisition/reconcile.qa.json"),
        "--qa-json",
    ),
    country: List[str] = typer.Option([], "--country", help="Limit reconciliation to explicit ISO3 codes."),
    facility_type: List[str] = typer.Option(
        [],
        "--facility-type",
        help="Limit reconciliation to explicit station types, for example EV.",
    ),
) -> None:
    """Merge acquired coordinate sources at physical-station granularity and write manifests."""
    config = load_config(config_dir)
    errors = validate_config(config)
    if errors:
        typer.echo(json.dumps({"valid": False, "errors": errors}, ensure_ascii=False, indent=2))
        raise typer.Exit(code=1)
    results = reconcile_all(
        config,
        overwrite=overwrite,
        allow_large_drop=allow_large_drop,
        progress_path=progress_json.resolve(),
        qa_path=qa_json.resolve(),
        country_filter=country,
        facility_type_filter=facility_type,
    )
    payload = {
        "completed": sum(result["status"] == "completed" for result in results),
        "no_coordinate_source": sum(result["status"] == "no_coordinate_source" for result in results),
        "failed": sum(result["status"] == "failed" for result in results),
        "source_rows": sum(int(result.get("source_row_count", 0)) for result in results),
        "merged_rows": sum(int(result.get("merged_row_count", 0)) for result in results),
    }
    typer.echo(json.dumps(payload, ensure_ascii=False, indent=2))
    if payload["failed"]:
        raise typer.Exit(code=1)


@app.command("audit-run")
def audit_run_command(
    config_dir: Path = typer.Option(
        Path("Latin_America/StationAcquisition/config"),
        "--config-dir",
    ),
    run_id: str = typer.Option(..., "--run-id"),
    repair_shared_hashes: bool = typer.Option(
        False,
        "--repair-shared-hashes",
        help="Recompute missing/mismatched hashes for already-declared raw paths and refresh QA input_files.",
    ),
) -> None:
    """Verify every declared raw hash and parsed-table count for one immutable run."""
    config = load_config(config_dir)
    run_dir = config.run_root / run_id
    if not run_dir.is_dir():
        raise typer.BadParameter("Run does not exist: {}".format(run_dir))
    payload = audit_run(
        config.repo_root,
        run_dir,
        repair_shared_hashes=repair_shared_hashes,
    )
    typer.echo(
        json.dumps(
            {
                "run_id": run_id,
                "manifest_count": payload["manifest_count"],
                "repaired_manifest_count": payload["repaired_manifest_count"],
                "error_count": payload["error_count"],
                "audit_path": str(run_dir / "manifest_audit.json"),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    if payload["error_count"]:
        raise typer.Exit(code=1)


if __name__ == "__main__":
    app()
