# AGENTS.md

## Project Goal

This repository builds a reproducible accessibility-analysis pipeline for energy and fuel stations across many countries and regions. The pipeline standardizes station-location tables, generates road-length-based simulated origin points, selects nearest candidate stations, queries realistic driving time, and produces comparable national and regional accessibility summaries.

The main station types are:

- `PTR`: petroleum / gasoline stations
- `EV`: electric vehicle charging stations
- `CNG`: compressed natural gas stations
- `HYD`: hydrogen stations

## Repository Layout

Use repository-relative paths and forward slashes in documentation. In code, use `pathlib.Path` to construct paths so the same scripts work on Windows and Linux servers.

Canonical task layout:

- `AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/`
- `AAACDEIM/<REGION_GROUP>/<ISO3>/Shared_SimPoints/`
- `AAACDEIM/<REGION_GROUP>/<ISO3>/MapData/Basemap/`
- `AAACDEIM/<REGION_GROUP>/<ISO3>/MapData/DistrictEdge/`
- `AAACDEIM/Pipeline_shared/`

`<REGION_GROUP>` is the regional grouping folder that contains one or more country folders. At the start of each task, the user or task ExecPlan must specify which `<REGION_GROUP>` contains the target country or countries. Do not guess the group silently when it affects file paths.

Allowed `<REGION_GROUP>` folder names are:

- `Southwest_Pacific`
- `Korea_Japan`
- `Southeast_Asia`
- `South_Asia`
- `Sub-Saharan`
- `MiddleEast_NorthAfrica`
- `Latin_America`
- `Non_EU_European_countries`
- `USSR_Mongolia`
- `EU`
- `USA_Canada`


`<ISO3>` should be an ISO 3166-1 alpha-3 country code whenever practical, such as `USA`, `JPN`, `KOR`, `DEU`, `FRA`, or `CHN`. If older project files use legacy names such as `Results_Korea` or `Results_Japan`, preserve them only for compatibility and document the mapping. New standardized outputs should prefer `Results_<ISO3>`.

Reusable pipeline code belongs under `AAACDEIM/Pipeline_shared`. Country-specific or station-type-specific wrapper scripts may stay under `AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>` when needed, but shared logic should not be duplicated across many countries.

## Reference Implementation Rules

Before creating new pipeline code, inspect existing reusable scripts under `AAACDEIM/Pipeline_shared`.

Existing scripts that were used for Japan or Korea may be used as implementation references, but they must not be copied blindly. When adapting existing code, always check and update:

- region group folder, country folder name, and ISO3 country code
- station type code: `PTR`, `EV`, `CNG`, `HYD`
- input and output filenames
- column names, column language, and text encoding
- coordinate column order
- route API provider
- map boundary paths and region identifier fields
- standardized output fields
- progress JSON and QA JSON filenames

When porting code from one country or station type to another, explicitly document the assumptions that changed.

## Environment and uv Rules

This project uses Python for data processing, station standardization, simulated point generation, nearest-station matching, route-time calculation, and visualization.

Use `uv` as the default Python environment and dependency manager. Use Python 3.9 unless the user explicitly changes the target version.

Required uv-managed files at the repository root:

- `pyproject.toml`: project metadata, Python version requirement, and dependencies
- `.python-version`: default Python version, expected to contain `3.9`
- `uv.lock`: exact resolved dependency versions; keep it in sync with `pyproject.toml`
- `.venv/`: local uv virtual environment; do not commit this folder

Rules:

- Set `requires-python = ">=3.9,<3.10"` in `pyproject.toml` when the project must remain strictly on Python 3.9.
- Verify the interpreter with `uv run python --version` before running project scripts.
- Prefer `uv run python <script.py> ...` over bare `python <script.py> ...`.
- Do not use bare `pip install` for project dependencies.
- Add dependencies with `uv add <package>` and remove them with `uv remove <package>`.
- After dependency changes, ensure both `pyproject.toml` and `uv.lock` are updated.
- Do not manually edit `uv.lock`.
- For server deployment or reproducible runs, prefer `uv sync --locked`.

Prefer reusable scripts over notebook-only workflows.

## Secret and Git Ignore Rules

The following files or folders should not be committed:

- `.venv/`
- `__pycache__/`
- `*.pyc`
- `.env`
- `.env.*`
- `API.md`
- temporary API response dumps containing request URLs or keys

API keys must never appear in committed code, logs, progress JSON, QA JSON, screenshots, or summaries.

API keys should be loaded from environment variables first. A local private `API.md` may be used as a fallback only if it exists. When multiple keys are configured, scripts may rotate keys by alias or index, but must never print or log raw key values.

## Data Safety Rules

Never overwrite, delete, or manually edit raw source data.

All cleaning, deduplication, coordinate validation, schema harmonization, and result generation must produce new standardized output files. If a generated file already exists, create a backup or require explicit confirmation before overwriting unless the script has a documented `--overwrite` flag.

Standardized station and result tables must follow `AAACDEIM/Pipeline_shared/docs/standardized_schemas.md`.

Generated-file loss prevention rules:

- Do not allow a subset run to touch non-target countries or station types. Subset scope must be computed from explicit on-disk manifests such as requested package keys, ISO3 lists, or task tables, not from conversational memory.
- Before overwriting any generated standardized table, snapshot the existing row count. If an existing non-empty generated file would become empty or drop unexpectedly, the script must stop with a hard failure unless the run uses an explicit documented override such as `--allow-empty-overwrite`.
- When a stage writes both a counts manifest and per-country output tables, validate that the manifest row counts match the actual written files before marking the stage completed.
- If a downstream merge depends on upstream source-specific canonical tables such as `stations_<iso3>_<type>_osm_standardized.csv`, the downstream stage must validate those inputs against their latest source manifest before merging. If the manifest says a source should exist but the file is empty or missing, fail fast.
- If a coordinate-bearing source contributed accepted rows to a merged country/type table, that source must remain traceable in the merged standardized output through `source_name` and/or `source_station_table`. Silent source disappearance is a hard failure.

Context-independence rule:

- Never rely on conversational memory, prior turns, or model context length to preserve pipeline invariants. Critical scope, counts, source manifests, overwrite guards, and validation decisions must come from files, code, and machine-checkable QA outputs inside the repository.

Lessons-learned rule:

- Keep `AAACDEIM/Pipeline_shared/docs/lessons_learned.md` as the cumulative record of project-specific failures and safeguards.
- Whenever a new avoidable error is discovered, add a lesson entry before closing the task, then update the relevant guidance files, including `AGENTS.md` when the top-level rule changes.
- A lesson entry is not enough by itself. Convert the lesson into an operational rule in the matching workflow, schema, progress, route API, visualization, or validation document so future runs do not depend on memory.
- After any rerun that changes generated station, matching, route, analysis, visualization, or delivery outputs, refresh the associated progress JSON, QA JSON, manifests, merged summaries, delivery inventories, and missing/excluded notes before reporting completion.
- Treat generated summaries as stale if they are older than any file they summarize. Stale summaries must be regenerated or explicitly labeled stale.

## Coordinate and Encoding Rules

Always store longitude before latitude in standardized tables: `*_lon`, then `*_lat`.

Validate latitude is between `-90` and `90`, and longitude is between `-180` and `180`. For every country, reject or flag rows whose coordinates fall outside plausible country-specific bounding boxes. Prefer bounding boxes derived from `AAACDEIM/<REGION_GROUP>/<ISO3>/MapData/` or a maintained country metadata table.

For longitude/latitude inputs, use Haversine or another great-circle distance method for straight-line candidate selection. Use ordinary Euclidean distance only after converting coordinates into a documented projected coordinate reference system.

CSV and text encoding rules are defined in `AAACDEIM/Pipeline_shared/docs/encoding_rules.md`.

## Long-running Task Rules

Any long-running script must write progress JSON before processing starts and update it repeatedly during execution. Console output is not enough.

Progress JSON and QA JSON requirements are defined in `AAACDEIM/Pipeline_shared/docs/progress_json_schema.md`.

At minimum, long-running stages must support:

- progress updates at least every 30 seconds or every 100 processed records, whichever comes first
- `running`, `completed`, and `failed` status reporting
- checkpoint or partial output files when practical
- resumable behavior for API-heavy or large-batch jobs
- concise failure details without exposing secrets

Multi-country audits and validation scripts are also long-running tasks when they may scan many files, rows, or geometries. They must follow the same progress/QA rules and should use prepared geometries, sampling, or explicit skip flags for expensive spatial checks.

## Canonical Pipeline Summary

The canonical per-country, per-station-type pipeline has five stages:

1. Standardize station tables at physical-station granularity.
2. Generate or reuse country-level simulated origin points.
3. Select the two nearest candidate stations for every origin using Haversine / great-circle distance.
4. Query route time for candidate origin-station pairs, then keep one final fastest successful station per origin.
5. Generate summary tables, probability-density curves, and regional maps.

## Final Delivery Packaging

After all route-time and visualization work for a region group is complete, prepare a region-level delivery bundle under:

- `AAACDEIM/<REGION_GROUP>/Results/`

This delivery bundle must include:

- one copied country directory per completed country: `AAACDEIM/<REGION_GROUP>/Results/Results_<ISO3>/<TYPE>/`
- the canonical per-country result files for each completed station type:
  - `stations_<iso3_lower>_<type_lower>_standardized.csv`
  - `point_times_standardized.csv`
  - `overall_summary_standardized.csv`
  - `regional_summary_standardized.csv`
  - `distribution_pdf_curve.png`
  - `region_map_mean_drive_time.png`
- country-level station-count maps by type when boundary data exists:
  - `AAACDEIM/<REGION_GROUP>/Results/Results_<ISO3>/station_count_distribution_<type_lower>.png`
- merged regional delivery tables at `AAACDEIM/<REGION_GROUP>/Results/`, at minimum:
  - `stations_standardized_merged.csv`
  - `point_times_standardized_merged.csv`
  - `overall_summary_standardized_merged.csv`
  - `regional_summary_standardized_merged.csv`
  - a delivery manifest such as `results_delivery_manifest.csv`
  - batch-level success/failure or count summaries when produced by the pipeline
- regional combined visual outputs under `AAACDEIM/<REGION_GROUP>/Results/Visuals/Regional/`, when the required boundary data exists:
  - `AdminStationCount/regional_admin_station_count_<type_lower>.png`
  - `AdminMeanDriveTime/regional_admin_mean_drive_time_<type_lower>.png`
  - `CountryStationCount/regional_country_station_count_<type_lower>.png`
  - `CountryStationDensity/regional_country_station_density_<type_lower>.png`
  - `CountryMeanDriveTime/regional_country_mean_drive_time_<type_lower>.png`

If a structured browsing copy of country visuals is created, prefer `AAACDEIM/<REGION_GROUP>/Results/Visuals/Countries/<ISO3>/...` while preserving canonical files in `Results_<ISO3>/`.

Multi-country regional maps must label countries with small black text, preferably compact ISO3 labels when full country names would overlap. Labels must be placed to minimize overlap and must not obscure dense point clouds, administrative boundaries, or country borders.

User-facing visual titles should prefer plain language such as `Administrative Region` rather than raw labels like `ADM1`. Regional visual outputs should be organized under figure-family subdirectories within `Results/Visuals/Regional/`, and map legends should use pointed upper extensions with documented robust normalization so density and time scales remain interpretable.

Legacy median and maximum drive-time maps may be retained for backward compatibility, but they are no longer canonical required outputs unless a task explicitly requests them.

The region-level `Results/` folder is the final handoff package. Do not assume that keeping files only inside each country folder is sufficient.

Detailed step-by-step workflow is defined in `AAACDEIM/Pipeline_shared/docs/pipeline_workflow.md`.

Route API rules are defined in `AAACDEIM/Pipeline_shared/docs/route_api_rules.md`.

Visualization rules are defined in `AAACDEIM/Pipeline_shared/docs/visualization_rules.md`.

Current visualization requirements must be maintained directly inside those canonical pipeline docs. Do not keep a separate external plotting-note file as the authoritative source once its requirements have been integrated.

For Google API usage, use service-specific key pools instead of one shared catch-all pool:

- distance-routing jobs should prefer `API.md` section `1.3.distance` or `GOOGLE_DISTANCE_*`
- geocoding jobs should prefer `1.2.geocoding` or `GOOGLE_GEOCODING_*`, with documented fallback to `1.1.general` only when needed
- overnight route services should keep a server-side active pool plus reserve pool and exclude retired keys from the active env file
- route QA should record key-pool source, active/reserve counts, and whether fallback to the full pool or reserve pool occurred

## Validation Rules

Before considering a task complete, run the smallest relevant validation:

- For station standardization, verify required columns exist, coordinates are plausible, raw row counts are recorded, and deduplication results are auditable.
- For source-specific standardized tables such as OSM outputs, verify that source count manifests match the actual per-country files and that subset reruns did not alter non-target countries.
- For merged station tables, verify that any accepted coordinate-bearing source still appears in the merged output and that no expected source disappeared silently.
- For simulated points, verify the point count follows the road-length rule and that point coordinates fall inside the intended country or valid sampling domain.
- For nearest-station selection, verify each origin has at most two candidate stations before route-time comparison.
- For final time output, verify each origin has exactly one selected final station unless all candidates failed.
- For summaries, verify statistics match the point-level final table.
- For maps and plots, verify output image files are created and non-empty; current canonical maps are the distribution curve, mean drive-time map with simulation-point overlay, per-type country station-count maps, and region-wide administrative- and country-level combined maps when boundary data exists.
- For API tasks, verify dry-run output before any large paid or rate-limited request batch.

## Detailed Reference Documents

Read these files before implementing related changes:

- `AAACDEIM/Pipeline_shared/docs/pipeline_workflow.md`
- `AAACDEIM/Pipeline_shared/docs/standardized_schemas.md`
- `AAACDEIM/Pipeline_shared/docs/progress_json_schema.md`
- `AAACDEIM/Pipeline_shared/docs/route_api_rules.md`
- `AAACDEIM/Pipeline_shared/docs/visualization_rules.md`
- `AAACDEIM/Pipeline_shared/docs/encoding_rules.md`
- `AAACDEIM/Pipeline_shared/docs/lessons_learned.md`

For MENA station-source integrity work, also use:

- `AAACDEIM/Pipeline_shared/validate_mena_station_integrity.py`

For complex multi-hour implementation tasks, do not write a long custom ExecPlan from scratch for every country and station type. For a single country/type run, use `.agent/plans/template_country_pipeline.md` and fill in only the parameters that differ, such as region group, country code, station type, route provider, source station file, and map boundary file.

For many countries or station types, create one batch ExecPlan that lists the region group, country/type rows, and applies the same template to each row.

Detailed pipeline rules live in `AAACDEIM/Pipeline_shared/docs/`. The task plan should reference those documents instead of copying their full contents.
