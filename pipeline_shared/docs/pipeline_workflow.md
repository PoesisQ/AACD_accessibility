# AAACDEIM Pipeline Workflow

This document defines the detailed per-country, per-station-type workflow. `AGENTS.md` contains the short long-term rules; this file contains the operational details.

Use repository-relative paths with forward slashes. In code, use `pathlib.Path`.

Canonical task directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/

`<REGION_GROUP>` is the regional grouping folder that contains the country folder. The user or task ExecPlan must specify it at the start of a run.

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

At the start of each task, the user or the task ExecPlan must specify which `<REGION_GROUP>` contains the target countries. Do not guess the group silently when it affects file paths.

`<ISO3>` is preferably an ISO 3166-1 alpha-3 country code such as `USA`, `JPN`, or `KOR`.

`<TYPE>` is one of:

- `PTR`: petroleum / gasoline stations
- `EV`: electric vehicle charging stations
- `CNG`: compressed natural gas stations
- `HYD`: hydrogen stations

## Stage 0: Station Location Standardization

Raw station CSV files are stored under the relevant station-type directory, normally inside `Stations`.

Source files may use different languages, encodings, coordinate names, address formats, and station granularity. Some files may list plugs, chargers, nozzles, pumps, or crawl results rather than physical stations. Standardized station tables must use physical-station granularity.

Output standardized station table examples:

    AAACDEIM/日韩地区/KOR/<TYPE>/Stations/stations_kor_<type>_standardized.csv
    AAACDEIM/日韩地区/JPN/<TYPE>/Stations/stations_jpn_<type>_standardized.csv
    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Stations/stations_<iso3_lower>_<type_lower>_standardized.csv

Required fields are defined in `standardized_schemas.md`.

Deduplication rules:

- Prefer stable source station IDs when available.
- If no stable station ID exists, use normalized station name, normalized address, and coordinate tolerance to detect likely duplicates.
- Avoid treating plugs, charging ports, nozzles, pumps, or repeated crawl rows as separate stations.
- Sort standardized station tables by `station_name`, `station_lon`, `station_lat`, and `station_id`.
- Output `stations_dedup_audit.csv` with at least:
  - `before_merging`
  - `after_merging`
  - `deleted_or_merged`
  - `suspected_repetition_merged`
- Before marking Stage 0 complete, validate source integrity:
  - any source-specific counts manifest must match the actual written source-specific standardized tables
  - subset reruns must not overwrite non-target countries or station types
  - accepted coordinate-bearing sources must remain traceable in the merged standardized output through `source_name` and/or `source_station_table`
- If a generated source-specific table was previously non-empty, do not silently overwrite it with zero rows. Fail hard unless an explicit documented override flag is used.
- After any station-table rerun, refresh source count manifests, deduplication audit tables, merged station counts, and downstream freshness checks before reporting completion.

Region fields:

- `region_level_1`, `region_level_2`, and `region_level_3` should prefer existing structured source columns.
- If missing, parse from address strings using country-specific rules and document the assumption in QA JSON.

## Stage 1: Simulated Origin Points

Generate one country-level simulated point set per country. The same point set should be reused across station types so `PTR`, `EV`, `CNG`, and `HYD` remain comparable.

Canonical output directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/Shared_SimPoints/

Older Japan/Korea scripts may use a `Shared` directory. Treat that as legacy and document mapping when adapting code.

Point count rule:

- Read road kilometers from `AAACDEIM/road-network-size-by-country-2026.csv`.
- Calculate `road_km / 500`.
- Floor to the nearest thousand.
- Example: `6,645,582 / 500 = 13,291`, floored to nearest thousand gives `13,000`.
- If flooring to the nearest thousand would produce `0`, use a documented minimum sample size such as `1000`, unless the user specifies otherwise.

Required live progress and QA files are defined in `progress_json_schema.md`.

## Stage 2: Nearest Candidate Station Matching

For every simulated origin point, select the two nearest candidate stations for the current country and station type.

Use Haversine / great-circle distance for longitude/latitude inputs. Use ordinary Euclidean distance only after converting coordinates to a documented projected coordinate reference system.

Canonical output directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Matching/

Canonical outputs:

    nearest_<iso3_lower>_<type_lower>_two.csv
    nearest_<iso3_lower>_<type_lower>_two.progress.json
    nearest_<iso3_lower>_<type_lower>_two.qa.json

The candidate table should contain one row per origin-candidate pair. Normally each origin has two rows unless fewer than two valid stations exist.

If the standardized station table changes, nearest-candidate matching must be regenerated or explicitly validated as newer than the station table. Matching outputs that predate their station table are stale and must not be used for route-time calculation.

If legacy files use the column name `euclidean_distance_km`, keep it only for compatibility. For new code, prefer `straight_line_distance_km`. If the legacy column is retained, document that it stores Haversine straight-line distance in kilometers for lon/lat inputs, not raw Euclidean distance on degree coordinates.

## Stage 3: Route-Time Calculation and Fastest Candidate Selection

Route-time scripts query realistic driving time from each simulated origin to the two nearest candidate stations.

Canonical output directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/

Candidate route-time output:

    <iso3_lower>_<type_lower>_with_time_all.csv

Final fastest-time output:

    <iso3_lower>_<type_lower>_best_time.csv

Each origin should normally have two candidate route rows before final selection. The final table should keep one row per origin, selecting the candidate with the shortest successful driving time. Do not discard failed candidate rows before calculating success/failure statistics.

Country-specific route providers are defined in `route_api_rules.md`.

Before large route batches, run a dry run of 5 to 20 origin-candidate rows and inspect the output files, progress JSON, and QA JSON.

If the matching file changes, route-time outputs and route scheduler manifests must be regenerated or explicitly marked stale. Existing completed route outputs must not block a required rerun when upstream matching is newer.

## Stage 4: Time Analysis and Visualization

Create a `TimeAnalysis` folder under the route calculation directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/TimeAnalysis/

Required analysis outputs:

- summary tables for mean, median, maximum, standard deviation, percentiles, and success rate
- probability density function curve of final driving time
- region-level mean driving-time map for the country/type
- simulation-point overlay on the mean driving-time map when valid point coordinates exist
- QA JSON documenting map data, projection method, missing regions, color normalization, and non-empty output checks

Median and maximum drive-time maps are legacy optional outputs. They are no longer canonical required outputs unless a task explicitly requests them.

Detailed visualization rules are defined in `visualization_rules.md`.

## Stage 5: Canonical Standardized Results

Canonical standardized result directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/Results_<ISO3>/<TYPE>/

If older folders such as `Results_Korea` or `Results_Japan` already exist, preserve them only for compatibility. New standardized outputs should prefer `Results_<ISO3>`.

Required standardized outputs:

- `stations_<iso3_lower>_<type_lower>_standardized.csv`
- `point_times_standardized.csv`
- `overall_summary_standardized.csv`
- `regional_summary_standardized.csv`
- `distribution_pdf_curve.png`
- `region_map_mean_drive_time.png`

Country-level cross-type visualization output:

- `AAACDEIM/<REGION_GROUP>/<ISO3>/Results_<ISO3>/station_count_distribution_<type_lower>.png` for each station type with boundary data

For each country, the current visualization standard is four station-count maps and up to four mean drive-time maps, one map per station type. Do not collapse the four station types into one required 2 by 2 map unless a task explicitly asks for a compact overview.

If a scenario-specific run is not the standard scenario, keep its outputs under a separate scenario path such as:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<SCENARIO>/Results_<ISO3>_<SCENARIO>/

Scenario outputs must carry an explicit scenario label in manifests and delivery paths. Do not mix non-standard scenarios into the main `Results/` bundle unless the user explicitly requests it.

Standardized fields are defined in `standardized_schemas.md`.

## Stage 6: Regional Delivery Bundle

After all target countries in the region group finish Stage 5, assemble a delivery bundle under:

    AAACDEIM/<REGION_GROUP>/Results/

Required delivery structure:

- copy each completed country/type result folder into:

      AAACDEIM/<REGION_GROUP>/Results/Results_<ISO3>/<TYPE>/

- keep the canonical result filenames unchanged inside the copied folder
- also write merged region-level delivery tables at the root of `AAACDEIM/<REGION_GROUP>/Results/`

Required minimum merged delivery outputs:

- `stations_standardized_merged.csv`
- `point_times_standardized_merged.csv`
- `overall_summary_standardized_merged.csv`
- `regional_summary_standardized_merged.csv`
- `results_delivery_manifest.csv`
- `Visuals/Regional/AdminStationCount/regional_admin_station_count_<type_lower>.png` for each station type when boundary data exists
- `Visuals/Regional/AdminMeanDriveTime/regional_admin_mean_drive_time_<type_lower>.png` for each completed station type when boundary data exists
- `Visuals/Regional/CountryStationCount/regional_country_station_count_<type_lower>.png` for each station type when boundary data exists
- `Visuals/Regional/CountryStationDensity/regional_country_station_density_<type_lower>.png` for each station type when boundary data exists
- `Visuals/Regional/CountryMeanDriveTime/regional_country_mean_drive_time_<type_lower>.png` for each completed station type when boundary data exists

Regional visualization directories should be organized by figure family so `Results/` does not become a flat mix of tables and PNG files. Colorbars for station-count, station-density, and drive-time maps should all use a pointed upper extension, and user-facing titles should say `Administrative Region` rather than `ADM1`.

Regional maps must be drawn directly from regional boundary, station, and simulated-point data, not by stitching country PNG files together. If a region group is geographically split into far-apart subregions, create separate regional overview maps for those subregions instead of shrinking all areas into one unreadable frame.

Multi-country regional maps must include small black country labels. Use compact labels, collision-aware placement, and subtle text outlines or offsets so labels do not cover dense simulated points, internal district boundaries, or country borders.

If a country-level visual copy layer is generated for easier browsing, prefer a structured subtree such as `AAACDEIM/<REGION_GROUP>/Results/Visuals/Countries/<ISO3>/...` while preserving the canonical files in `Results_<ISO3>/`.

Recommended additional delivery outputs:

- task-level success/failure summaries
- country-directory inventory files
- warnings or issue summaries explaining any missing plots, missing boundaries, or failed route tasks
- a current missing/excluded note, such as `MISSING_AND_EXCLUDED.md`, regenerated after every rerun that changes scope

Do not treat the region-group delivery step as optional. The `AAACDEIM/<REGION_GROUP>/Results/` folder is the final package intended for transfer or upload.

Current delivery scope must come from the latest delivery manifest. Extra generated country/type folders that are not in the manifest must be flagged in the directory inventory or moved to an explicit stale/archive location. Do not delete them without user approval.

## Route-Key Operations For Overnight Runs

Before an overnight Google route batch, refresh the distance-key operating plan from files rather than memory:

- use `1.3.distance` or `GOOGLE_DISTANCE_*` as the canonical distance-key source
- keep a server-side active pool and reserve pool instead of placing every key in the same worker rotation
- probe the current active pool before the large batch
- remove retired or denied keys from the active server env file before restarting the scheduler
- preserve at least one reserve key outside the normal worker shard allocation

After any rerun triggered by key exhaustion, denial, or server-env changes, refresh the scheduler manifest, progress JSON, QA JSON, and delivery notes so stale status files do not hide the real state of the overnight batch.

## Minimum Validation

A task is not complete until the smallest relevant validation passes:

- station standardized table has required columns
- coordinate values are plausible
- raw and standardized row counts are recorded
- source-specific manifests such as OSM count files match the actual source-specific standardized tables
- subset reruns did not alter non-target country outputs
- merged standardized outputs still retain traceable source provenance for every accepted coordinate-bearing source
- simulated points are inside the intended sampling domain
- every origin has at most two nearest candidates before route comparison
- every origin has exactly one final selected row unless all candidates failed
- summary statistics match the final point-level table
- required PNG files exist and are non-empty
- progress JSON reports `completed` or a clear `failed` status
- progress JSON, QA JSON, manifests, merged summaries, delivery inventories, and missing/excluded notes are newer than the generated files they summarize or are explicitly labeled stale
