from __future__ import annotations

import csv
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

import yaml

from .models import FacilityType


FORBIDDEN_SOURCE_TOKENS = {"plugshare", "electromaps"}
LICENSE_BLOCKED_SOURCE_TOKENS = {"cybo", "todosbiz", "worldplaces"}


@dataclass(frozen=True)
class CountryConfig:
    iso3: str
    iso2: str
    name: str
    boundary_path: Path


@dataclass(frozen=True)
class SourceConfig:
    source_id: str
    adapter: str
    countries: Tuple[str, ...]
    facility_types: Tuple[str, ...]
    enabled: bool
    auth_mode: str
    entry_url: str = ""
    options: Mapping[str, Any] = field(default_factory=dict)

    def supports(self, iso3: str, facility_type: str) -> bool:
        return (iso3 in self.countries or "*" in self.countries) and facility_type in self.facility_types


@dataclass
class AcquisitionConfig:
    config_dir: Path
    repo_root: Path
    region_group: str
    region_root: Path
    run_root: Path
    expected_country_count: int
    exec_plan_path: str
    countries: Dict[str, CountryConfig]
    sources: List[SourceConfig]
    tasks: List[Dict[str, str]]
    yello_seeds: Dict[str, List[str]]


def _read_yaml(path: Path) -> Any:
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def _as_tuple(value: Any) -> Tuple[str, ...]:
    if value is None:
        return tuple()
    if isinstance(value, str):
        return (value,)
    return tuple(str(item) for item in value)


def find_repo_root(start: Path) -> Path:
    current = start.resolve()
    for candidate in [current] + list(current.parents):
        if (candidate / "AGENTS.md").exists() and (candidate / "pyproject.toml").exists():
            return candidate
    raise FileNotFoundError("Could not find repository root from {}".format(start))


def load_config(config_dir: Path) -> AcquisitionConfig:
    config_dir = config_dir.resolve()
    repo_root = find_repo_root(config_dir)
    countries_payload = _read_yaml(config_dir / "countries.yaml")
    sources_payload = _read_yaml(config_dir / "sources.yaml")
    yello_payload = _read_yaml(config_dir / "yello_seeds.yaml")

    region_root = (repo_root / str(countries_payload["region_root"])).resolve()
    run_root = (repo_root / str(countries_payload["run_root"])).resolve()
    region_group = str(countries_payload.get("region_group") or countries_payload["region_root"])
    expected_country_count = int(
        countries_payload.get("expected_country_count", len(countries_payload.get("countries", [])))
    )
    countries: Dict[str, CountryConfig] = {}
    for item in countries_payload.get("countries", []):
        iso3 = str(item["iso3"]).upper()
        countries[iso3] = CountryConfig(
            iso3=iso3,
            iso2=str(item["iso2"]).upper(),
            name=str(item["name"]),
            boundary_path=(repo_root / str(item["boundary_path"])).resolve(),
        )

    sources = []
    for item in sources_payload.get("sources", []):
        sources.append(
            SourceConfig(
                source_id=str(item["source_id"]),
                adapter=str(item["adapter"]),
                countries=_as_tuple(item.get("countries")),
                facility_types=tuple(str(value).upper() for value in _as_tuple(item.get("facility_types"))),
                enabled=bool(item.get("enabled", True)),
                auth_mode=str(item.get("auth_mode", "none")),
                entry_url=str(item.get("entry_url", "")),
                options=dict(item.get("options", {})),
            )
        )

    tasks = []
    with (config_dir / "task_manifest.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        tasks = [dict(row) for row in csv.DictReader(handle)]

    seeds = {
        str(iso3).upper(): [str(url) for url in urls]
        for iso3, urls in dict(yello_payload.get("seeds", {})).items()
    }
    return AcquisitionConfig(
        config_dir=config_dir,
        repo_root=repo_root,
        region_group=region_group,
        region_root=region_root,
        run_root=run_root,
        expected_country_count=expected_country_count,
        exec_plan_path=str(countries_payload["exec_plan_path"]),
        countries=countries,
        sources=sources,
        tasks=tasks,
        yello_seeds=seeds,
    )


def validate_config(config: AcquisitionConfig) -> List[str]:
    errors: List[str] = []
    expected_iso3 = set(config.countries)
    if len(expected_iso3) != config.expected_country_count:
        errors.append(
            "Expected {} countries, found {}".format(
                config.expected_country_count, len(expected_iso3)
            )
        )

    expected_tasks = {(iso3, facility.value) for iso3 in expected_iso3 for facility in FacilityType}
    actual_tasks: Set[Tuple[str, str]] = set()
    for index, task in enumerate(config.tasks, start=2):
        iso3 = task.get("country_iso3", "").upper()
        facility_type = task.get("facility_type", "").upper()
        pair = (iso3, facility_type)
        if pair in actual_tasks:
            errors.append("Duplicate task at row {}: {} {}".format(index, iso3, facility_type))
        actual_tasks.add(pair)
        if iso3 not in expected_iso3:
            errors.append("Unknown ISO3 at row {}: {}".format(index, iso3))
        if facility_type not in {value.value for value in FacilityType}:
            errors.append("Unknown facility type at row {}: {}".format(index, facility_type))
    if actual_tasks != expected_tasks:
        missing = sorted(expected_tasks - actual_tasks)
        extra = sorted(actual_tasks - expected_tasks)
        if missing:
            errors.append("Missing task pairs: {}".format(missing))
        if extra:
            errors.append("Unexpected task pairs: {}".format(extra))

    source_ids: Set[str] = set()
    supported_adapters = {
        "anp_api",
        "arcgis",
        "ckan",
        "cne",
        "direct_file",
        "fsq_os",
        "fsq_api",
        "h2stations",
        "local_excel",
        "lta_ev_batch",
        "openchargemap",
        "overture",
        "paraguay_mic",
        "socrata",
        "static_html",
        "uruguay_ute",
        "yello",
    }
    for source in config.sources:
        lowered = source.source_id.lower()
        if source.source_id in source_ids:
            errors.append("Duplicate source_id: {}".format(source.source_id))
        source_ids.add(source.source_id)
        if source.adapter not in supported_adapters:
            errors.append("Unsupported adapter {} for {}".format(source.adapter, source.source_id))
        if source.enabled and any(token in lowered for token in FORBIDDEN_SOURCE_TOKENS):
            errors.append("Forbidden source cannot be enabled: {}".format(source.source_id))
        if source.enabled and any(token in lowered for token in LICENSE_BLOCKED_SOURCE_TOKENS):
            errors.append("Unlicensed source cannot be enabled: {}".format(source.source_id))
        unknown_countries = set(source.countries) - expected_iso3 - {"*"}
        if unknown_countries:
            errors.append("Unknown source countries for {}: {}".format(source.source_id, sorted(unknown_countries)))
        unknown_types = set(source.facility_types) - {value.value for value in FacilityType}
        if unknown_types:
            errors.append("Unknown source facility types for {}: {}".format(source.source_id, sorted(unknown_types)))

    for iso3, country in config.countries.items():
        if not (config.region_root / iso3).is_dir():
            errors.append("Missing country directory: {}".format(config.region_root / iso3))
        if not country.boundary_path.is_file():
            errors.append("Missing ADM0 boundary: {}".format(country.boundary_path))

    for iso3 in config.yello_seeds:
        if iso3 not in expected_iso3:
            errors.append("Yello seeds reference unknown country: {}".format(iso3))

    normalized_plan = config.exec_plan_path.replace("\\", "/")
    if not re.match(r"^\.agent/plans/(active|completed|blocked)/[^/]+\.md$", normalized_plan):
        errors.append("Unexpected exec_plan_path: {}".format(config.exec_plan_path))
    if not (config.repo_root / config.exec_plan_path).is_file():
        errors.append("ExecPlan file does not exist: {}".format(config.exec_plan_path))
    return errors


def iter_enabled_source_tasks(config: AcquisitionConfig) -> Iterable[Tuple[CountryConfig, str, SourceConfig]]:
    for task in config.tasks:
        iso3 = task["country_iso3"].upper()
        facility_type = task["facility_type"].upper()
        country = config.countries[iso3]
        for source in config.sources:
            if source.enabled and source.supports(iso3, facility_type):
                yield country, facility_type, source
