# Lessons Learned and Required Safeguards

This file records project-specific failures and the safeguards that must be kept in the workflow. When a new avoidable error is found, add it here and update the relevant guidance files, including `AGENTS.md`, before closing the task.

## How To Use This File

- Add a new lesson whenever an error exposes a missing invariant, stale status, weak QA check, unsafe overwrite, or ambiguous output rule.
- For each lesson, record the incident, root cause, required prevention, and affected scripts or docs.
- After adding a lesson, update the matching workflow, schema, progress, route, visualization, or validation document so the lesson becomes an operational rule.
- Do not rely on chat history or model context to preserve these safeguards. Store every critical scope, count, manifest, and validation result in repository files.

## Lessons

### 1. OSM subset reruns can silently empty non-target outputs

- Incident: An OSM subset run rewrote source-specific standardized tables for countries outside the intended subset, leaving empty station tables.
- Root cause: The script scope was inferred from transient context instead of an explicit on-disk package/country/type manifest.
- Required prevention: Subset runs must compute scope only from explicit manifests. Any non-target output touched by the run is a hard failure. Any overwrite that changes a previously non-empty generated table to zero rows requires an explicit override such as `--allow-empty-overwrite`.
- Affected docs/scripts: `AGENTS.md`, `pipeline_workflow.md`, station standardization scripts, OSM source manifests.

### 2. Rerun status and summary tables can become stale

- Incident: After reruns, old manifests, count summaries, delivery notes, and success/failure tables were still used during checks.
- Root cause: Downstream checks read stale generated status files instead of regenerating them from the latest completed manifest and actual output files.
- Required prevention: Every rerun that changes station, matching, route, analysis, or delivery outputs must also refresh progress JSON, QA JSON, task manifests, merged count summaries, delivery manifests, and missing/excluded notes. A task is not complete if any status file predates the files it summarizes.
- Affected docs/scripts: `AGENTS.md`, `pipeline_workflow.md`, `progress_json_schema.md`, delivery standardization scripts.

### 3. Empty or missing upstream source tables can disappear during merges

- Incident: Coordinate-bearing source data accepted earlier could be absent from a later merged station table without an immediate failure.
- Root cause: Merge stages did not always validate source-specific tables against their latest source count manifests.
- Required prevention: Merges must validate every expected coordinate-bearing source before merging. If a manifest says a source contributed accepted rows, the source must appear in the merged standardized output through `source_name` and/or `source_station_table`.
- Affected docs/scripts: `AGENTS.md`, `standardized_schemas.md`, station merge scripts, `validate_mena_station_integrity.py`.

### 4. Matching files can stay stale after station tables are rebuilt

- Incident: Station tables were corrected, but nearest-station matching and route inputs could still reflect old station counts.
- Root cause: Stage dependencies were not always represented as file-based freshness checks.
- Required prevention: If a station table changes, matching must be regenerated or explicitly validated as newer than the station table. If matching changes, route-time outputs and downstream analysis must be regenerated or marked stale.
- Affected docs/scripts: `pipeline_workflow.md`, matching scripts, route scheduler manifests.

### 5. Route schedulers can skip work when old completed outputs remain

- Incident: Some tasks were not rerun because existing route outputs looked complete even after upstream inputs changed.
- Root cause: Completion state was based on output existence rather than dependency freshness and explicit rerun scope.
- Required prevention: Route schedulers must compare route outputs with source matching files and rerun when matching is newer or when the manifest requests recalculation. Old completed outputs must not block required reruns.
- Affected docs/scripts: `route_api_rules.md`, route scheduler scripts.

### 6. API key sharding can falsely fail even when other keys are valid

- Incident: A worker-specific Google key subset was exhausted or invalid, while other configured keys were still usable.
- Root cause: The route worker treated its assigned key subset as the only available pool.
- Required prevention: If a worker key subset is exhausted, route scripts should safely fall back to the full configured key pool unless the run explicitly forbids fallback. Logs may record aliases or indices, never raw keys.
- Affected docs/scripts: `route_api_rules.md`, route-time scripts.

### 7. Scenario outputs can mix with standard outputs

- Incident: The Saudi 5000-point scenario risked being copied into the main standard `Results/` bundle.
- Root cause: Scenario identifiers were not always carried through manifests and delivery paths.
- Required prevention: Scenario-specific runs must carry `scenario_subdir` or another explicit scenario label through matching, route, analysis, and delivery. Non-standard scenarios must use separate result roots unless the user explicitly asks to merge them.
- Affected docs/scripts: `pipeline_workflow.md`, delivery standardization scripts.

### 8. Existing route outputs are not enough when map boundaries are missing

- Incident: Route-time outputs existed for Western Sahara, but analysis maps failed because ADM1 boundaries were missing.
- Root cause: Completion checks focused on route tables and did not treat required visualization map data as a stage dependency.
- Required prevention: Analysis and delivery manifests must record missing boundary data separately from route failures. Maps cannot be marked complete when required boundary files are absent.
- Affected docs/scripts: `visualization_rules.md`, `pipeline_workflow.md`, time-analysis scripts.

### 9. Old generated folders can mislead delivery checks

- Incident: Physical `Results_<ISO>/<TYPE>` folders from older runs remained on disk even when the current manifest excluded them.
- Root cause: Directory inventories and delivery manifests were not always treated as the authoritative current scope.
- Required prevention: Current delivery scope must come from the latest delivery manifest. Extra generated folders not in the manifest must be flagged in a directory inventory or moved to an explicit stale/archive location with user-approved deletion only.
- Affected docs/scripts: delivery standardization scripts, `pipeline_workflow.md`.

### 10. Partial remote pullback can make local analysis incomplete

- Incident: Local analysis was run before all server-completed tasks were pulled back.
- Root cause: The local completed manifest was not refreshed from the remote scheduler manifest before analysis.
- Required prevention: Before local analysis after a server run, sync the latest scheduler manifest, progress JSON, QA JSON, and all completed route output files. Then regenerate local completed-task manifests from the synced files.
- Affected docs/scripts: `pipeline_workflow.md`, remote sync scripts.

### 11. Visualization requirements can change and leave old outputs canonical

- Incident: Old median and maximum maps remained in the expected-output list after the user changed requirements to mean maps plus station-count maps and regional combined maps.
- Root cause: Visualization scripts and delivery docs were not updated together.
- Required prevention: When visualization requirements change, update `visualization_rules.md`, `pipeline_workflow.md`, `standardized_schemas.md`, relevant QA schema fields, and delivery scripts in the same change set.
- Affected docs/scripts: `visualization_rules.md`, `standardized_schemas.md`, time-analysis scripts, delivery standardization scripts.

### 12. Region-wide outputs need explicit map-data and QA rules

- Incident: Country-level maps were produced, but region-wide combined maps required additional boundary and projection assumptions.
- Root cause: The original workflow only specified per-country plots.
- Required prevention: Region-wide maps must declare input boundary files, projected plotting method, missing-boundary countries, station-type color mapping, drive-time normalization, and non-empty output checks in QA JSON.
- Affected docs/scripts: `visualization_rules.md`, `progress_json_schema.md`, regional plotting scripts.

### 13. Audit scripts can become long-running tasks too

- Incident: A legacy MENA station-data audit ran for more than 30 minutes without refreshing progress outputs and had to be stopped.
- Root cause: The audit performed expensive geometry containment checks without live progress JSON or a bounded/optimized validation mode.
- Required prevention: Multi-country audits must follow the same long-running task rules as route and plotting jobs. They must write progress JSON, update it during execution, and use prepared geometries, sampling, explicit skip flags, or staged checks for expensive spatial validation.
- Affected docs/scripts: `AGENTS.md`, `progress_json_schema.md`, audit scripts.

### 14. Requirement source files must be versioned explicitly

- Incident: Visualization guidance was first implemented from an incorrect file, then replaced by `AAACDEIM/画图更新要求与指导（改正后）.md`.
- Root cause: Project docs referenced a generic guidance filename instead of the current corrected source file.
- Required prevention: When a user supplies a corrected requirements document, merge the corrected requirements into the canonical pipeline docs and QA notes in the same change set. Do not keep a stale external requirements file as the authoritative reference after integration.
- Affected docs/scripts: `visualization_rules.md`, `AGENTS.md`, visualization scripts and QA JSON.

### 15. Overnight route batches can waste a whole window if key pools are not partitioned

- Incident: A Google route batch lost an overnight window because the assigned keys were exhausted or stale and the server had no clean active/reserve split.
- Root cause: Distance keys were not managed as an operational pool with health checks, spare keys, and server-side cleanup of denied or expired keys.
- Required prevention: Dedicated distance jobs must prefer `1.3.distance`, keep active and reserve pools separate on the server, probe active keys before large batches, and remove retired keys from the active env file before restart. Route QA must record whether full-pool or reserve fallback was used.
- Affected docs/scripts: `route_api_rules.md`, `pipeline_workflow.md`, Google route scripts, server service templates.

### 16. Final regional summaries can collapse to `UNSPECIFIED` even when real region data exists

- Incident: All packaged `regional_summary_standardized.csv` files showed only one `UNSPECIFIED` row although `TimeAnalysis/time_by_region.csv` had valid ADM1 summaries.
- Root cause: Stage 5 packaging reused route `best_time.csv` rows with blank `origin_region_*` fields instead of rebuilding or verifying those fields against ADM1 boundaries and TimeAnalysis outputs.
- Required prevention: Results standardization must rebuild or verify origin-region fields when ADM1 boundaries exist, cross-check packaged regional summaries against `TimeAnalysis/time_by_region.csv`, and emit a delivery source audit so stale or blank-region packaging is caught automatically.
- Affected docs/scripts: `AGENTS.md`, `pipeline_workflow.md`, `standardized_schemas.md`, `mena_route_results_standardize.py`.

### 17. Bbox-only simulated-point QA can hide severe out-of-country sampling

- Incident: Simulated-point QA reported zero outside points because it checked only against maintained country bboxes, while real ADM0 containment audits showed severe out-of-country sampling for some countries.
- Root cause: Stage 1 sampling and QA treated bbox filtering as the effective truth source even when real ADM0 boundaries were available locally.
- Required prevention: Simulated-point sampling and QA must prefer ADM0 country polygons from `MapData/Basemap/`, fall back to bbox only when no ADM0 boundary exists, and hard-fail when too many sampled points lie outside the preferred domain.
- Affected docs/scripts: `AGENTS.md`, `pipeline_workflow.md`, `progress_json_schema.md`, `mena_prepare_stage2_stage3.py`.

### 18. Fixed lower bounds can make time heatmaps visually collapse into one color band

- Incident: After a previous nonlinear color adjustment, many drive-time maps shifted almost entirely into red/yellow with little meaningful green differentiation.
- Root cause: The normalization still forced an overly broad lower bound near zero even when the observed travel-time distribution for a figure did not approach zero.
- Required prevention: Time heatmaps should use a documented robust lower and upper clip derived from each figure's successful-point distribution so red, yellow, and green remain informative across station types and countries. Density maps should likewise use a robust positive-data range rather than a generic `0 to 1` scale.
- Affected docs/scripts: `visualization_rules.md`, `analyze_routecal_time.py`, `plot_mena_updated_visuals.py`.

### 19. Final time outputs can stay contaminated by outside-country origins unless Stage 4 and Stage 5 re-filter them

- Incident: A Saudi Arabia 5000-point rerun still produced misleading summary and map values because many simulated origins were outside the real country boundary, and earlier fixes only tightened sampling QA rather than the final analysis and packaging stages.
- Root cause: Stage 4 and Stage 5 trusted upstream simulated points instead of re-checking final origin containment against the preferred ADM0 boundary before computing summaries, maps, and packaged point tables.
- Required prevention: When a local ADM0 Basemap boundary exists, both time analysis and delivery standardization must exclude outside-country origins before generating summaries, maps, and packaged point-level results. QA JSON and source audits must record the number of removed origins and rows.
- Affected docs/scripts: `AGENTS.md`, `pipeline_workflow.md`, `analyze_routecal_time.py`, `mena_route_results_standardize.py`.

### 20. Locked canonical analysis CSVs can silently preserve stale outputs unless reruns have a fallback path

- Incident: A rerun could refresh in-memory summaries and maps but fail when replacing `time_by_region.csv` because another process had the old canonical file open.
- Root cause: Analysis scripts wrote only to canonical filenames and had no fallback path for locked files, while downstream packaging assumed those canonical filenames were always replaceable.
- Required prevention: Analysis reruns must be allowed to write sibling fallback files such as `*_rebuilt.csv` when canonical analysis CSVs are locked, and downstream packaging must prefer the newest non-stale analysis file rather than silently reusing an older locked file.
- Affected docs/scripts: `AGENTS.md`, `pipeline_workflow.md`, `analyze_routecal_time.py`, `mena_route_results_standardize.py`.

### 21. Good rules are ineffective when task planning and document loading are optional

- Incident: The repository had `PLANS.md` and detailed safeguards, but work often proceeded without an active plan, an on-disk scope record, or a clear list of documents that had to be loaded.
- Root cause: `PLANS.md` specified plan contents but not a plan lifecycle, registry, creation threshold, or linkage to progress/QA artifacts; `AGENTS.md` listed reference documents without a task-to-document loading map.
- Required prevention: Use `guidance_index.md` as the canonical document-loading map; require an active ExecPlan for non-trivial, multi-stage, paid, long-running, shared-code, schema, delivery, visualization, or substantive rerun work; register it in `.agent/plans/INDEX.md`; and link newly created or materially revised long-running progress/QA JSON to `exec_plan_path`.
- Affected docs/scripts: `AGENTS.md`, `guidance_index.md`, `.agent/plans/PLANS.md`, plan templates, `progress_json_schema.md`, all newly revised long-running scripts.

### 22. Windows path case-insensitivity can hide Linux deployment failures

- Incident: Canonical guidance referenced `Pipeline_shared/` while the actual shared directory and Python package are named `pipeline_shared/`. The mismatch works on Windows but can break documentation-driven commands and file paths on case-sensitive Linux servers.
- Root cause: Documentation path examples were not validated against the actual repository casing, and the earlier documentation audit only checked that paths existed on the local case-insensitive filesystem.
- Required prevention: Use the repository's exact lower-case `pipeline_shared/` path in all canonical guidance, templates, commands, and new scripts. Documentation validation must reject the obsolete `Pipeline_shared` spelling and verify indexed plan files and their declared lifecycle state.
- Affected docs/scripts: `AGENTS.md`, `guidance_index.md`, `.agent/plans/*`, `validate_guidance_docs.py`, all future documentation audits.

### 23. A locked progress or QA JSON can hide a completed validation result

- Incident: A documentation audit completed its checks but failed while atomically replacing an existing QA JSON that another process had locked, leaving the execution without a current completion artifact.
- Root cause: The fallback rule covered analysis CSVs but not generated progress and QA JSON files, even though these files can be opened by editors, watchers, or other processes on Windows.
- Required prevention: Generated JSON writers must use bounded atomic-replace retries and then write a sibling `*_rebuilt.json` fallback when necessary. The actual JSON path must be written into completion metadata and referenced by the active ExecPlan or downstream audit.
- Affected docs/scripts: `AGENTS.md`, `progress_json_schema.md`, `pipeline_workflow.md`, `validate_guidance_docs.py`, all revised long-running JSON writers.

### 24. Geospatial source, boundary, and visual assets can become correct but untraceable when stored as a flat collection

- Incident: MENA country folders contained usable standardized station tables and boundaries, but raw/provider files, source-specific tables, pending-geocode rows, canonical maps, and legacy maps were inconsistently mixed across directories. This made it difficult to tell a missing map boundary from a missing station source or an obsolete image.
- Root cause: Earlier documentation defined individual output files but not the full relationship between raw station evidence, source-standardized locations, merged locations, ADM0/ADM1 assets, and current versus legacy visual copies.
- Required prevention: Maintain explicit geospatial asset layers, map/station manifests, and a region-level asset inventory. Keep raw source evidence immutable, isolate pending-geocode rows, use selected ADM0/ADM1 metadata, and separate canonical visuals from legacy artifacts without deleting historical files automatically.
- Affected docs/scripts: `AGENTS.md`, `geospatial_asset_rules.md`, `pipeline_workflow.md`, `standardized_schemas.md`, `visualization_rules.md`, MENA geospatial asset audit scripts.

### 25. Blank source labels in legacy source tables can split one provider into false manifest sources

- Incident: MENA OSM source-standardized tables had blank `source_name` values while the merged tables correctly identified `OSM`. The first location-manifest migration would therefore have recorded both `OSM` and `UNSPECIFIED` for one source.
- Root cause: Historical source-specific tables did not always carry the normalized provider label, and a manifest builder trusted that blank field without reconciling it to the controlled filename and merged provenance.
- Required prevention: For a blank legacy source label, derive a provider only from the controlled source-table filename token, validate it against merged provenance, and raise a QA warning for unmatched or ambiguous tokens. Never silently retain an identifiable provider as `UNSPECIFIED` in a new manifest.
- Affected docs/scripts: `geospatial_asset_rules.md`, `pipeline_workflow.md`, region-scoped station-location manifest builders, station-location manifest QA.

### 26. Competing coordinate fields can turn valid coordinates into missing data

- Incident: The first Brazil ANP API run selected localized `*_ANP4C` DMS text such as `-40:34:43,433` instead of the numeric decimal-degree `longitude` and `latitude` fields. Valid station coordinates were therefore rejected before the run was stopped and rerun.
- Root cause: The normalizer selected a coordinate column by broad name matching without an explicit precedence rule or a fixture containing both representations.
- Required prevention: For sources with multiple coordinate representations, declare the chosen source columns and format, prefer documented numeric decimal degrees, validate parsing before standardization, and keep a regression fixture containing every competing coordinate field. If the chosen pair is non-numeric while an alternate pair exists, fail with a schema/field-selection error.
- Affected docs/scripts: `pipeline_workflow.md`, station-source adapters and normalizers, source QA manifests.

### 27. One blocking cloud query can violate progress guarantees

- Incident: An Overture regional DuckDB scan remained healthy but did not update progress JSON for several minutes because the library call blocked the main thread.
- Root cause: Progress writes occurred only before and after the query, even though the query duration exceeded the 30-second heartbeat requirement.
- Required prevention: Execute long remote database queries, cloud-object scans, and blocking subprocesses through a monitorable worker and emit atomic heartbeat updates at least every 30 seconds until completion. Checkpoint release/schema/partition discovery before starting the blocking operation so a failed run remains diagnosable.
- Affected docs/scripts: `progress_json_schema.md`, Overture and other cloud-query acquisition adapters.

### 28. Shared raw downloads can be referenced without being hashed

- Incident: A Brazil ANP run correctly stored ten immutable API pages in a run-level shared directory, but the per-type source manifests hashed only source-local raw files and therefore left `raw_sha256` empty.
- Root cause: Manifest finalization treated `raw_files` and `shared_raw_paths` as different provenance classes and included only the former in hash and QA-input generation.
- Required prevention: Manifest finalization must union source-local and shared raw paths, de-duplicate them, verify they exist, hash every file, and list the same union in QA `input_files`. Self-audit must require one hash per declared raw file.
- Affected docs/scripts: `geospatial_asset_rules.md`, station acquisition manifest writers and source-manifest audits.

### 29. One region-wide cloud scan can turn a transient connection failure into a total regional failure

- Incident: A 33-country Overture Places query scanned four remote Parquet partitions (about 2.8 GB total) for 38 minutes, then one failed HTTP read caused all 33 countries to fail together.
- Root cause: The acquisition unit was the whole regional bbox, so raw checkpoints, query success, and failure state were shared across every country.
- Required prevention: For remote columnar POI sources, query the explicit country/partition scope separately, derive each bbox from the local ADM0 boundary, enable bounded HTTP retries, and keep independent raw/query checkpoints per country. A failed country shard must not invalidate completed shards. A small-country end-to-end probe should pass before the full batch.
- Affected docs/scripts: `pipeline_workflow.md`, Overture/cloud-columnar acquisition adapters and batch runners.

### 30. A subset or zero-request pass can silently shrink a paid-request cache

- Incident: A materialization/cleanup pass selected only a subset of geocoding requests and replaced the region-wide cache with that subset; a later zero-request regression pass could therefore have lost reusable paid-response evidence.
- Root cause: The cache writer treated the current run manifest as the full cache universe instead of treating immutable response files and prior compatible manifests as cumulative evidence.
- Required prevention: Region-wide route and geocoding caches must be monotonic across subset, cleanup, and zero-request passes. Rebuild from current cache plus immutable response evidence and compatible manifests, de-duplicate by deterministic request ID, and hard-fail on unexplained shrinkage. Final QA must reconcile cache rows, response files, hashes, statuses, and manifest identities.
- Affected docs/scripts: `route_api_rules.md`, `pipeline_workflow.md`, paid geocoding and route-cache writers/auditors.

### 31. Prepared geospatial objects are not safe shared state for network worker threads

- Incident: Concurrent Google geocoding requests succeeded, but worker-thread ADM0 validation crashed when the threads shared Shapely prepared country geometries created in the main thread.
- Root cause: Network concurrency and native geospatial validation were combined in one worker function, implicitly treating prepared geometries as thread-safe shared objects.
- Required prevention: Keep network concurrency and spatial validation in separate phases. Perform ADM0 checks in the geometry-creating thread/process, or create an independent geometry context per worker. Add a concurrent-response regression fixture that performs spatial validation after the futures return.
- Affected docs/scripts: `route_api_rules.md`, `pipeline_workflow.md`, geocoding and other concurrent coordinate-validation scripts.

### 32. A moving download URL can defeat otherwise valid large-file resume logic

- Incident: A multi-gigabyte Geofabrik `*-latest.osm.pbf` request passed `HEAD` but a proxy failed the redirected full-body `GET`, while byte-range requests to the resolved dated object succeeded.
- Root cause: The downloader reused the moving alias for the data stream and depended on one long response, so redirects and proxy read failures invalidated the transfer and resume state.
- Required prevention: Resolve the publisher alias first, record the final immutable URL and expected size, download the resolved object in bounded byte ranges with retries and resumable `.part` state, then verify the publisher checksum before promotion. Progress JSON must name both the alias and active checkpoint.
- Affected docs/scripts: `pipeline_workflow.md`, regional OSM/PBF downloaders and simulated-point preparation scripts.

### 33. An implicit file-backed OSM index can fill the wrong Windows drive

- Incident: South America simulated-point sampling completed, but the Central America pass failed while resizing pyosmium's `sparse_file_array` with the Windows message `The printer is out of paper`, despite ample free space on the repository drive.
- Root cause: The index type was supplied without an explicit filename. Libosmium therefore created its multi-gigabyte temporary index on the smaller system/temp drive rather than beside the PBF. The batch also lacked a strict package-level resume gate, so an uncorrected retry would have rescanned the completed 4 GB South America package.
- Required prevention: Give every file-backed OSM location index a unique explicit path on a preflighted volume, validate the resolved path, and remove only the exact generated index. On Windows, bounded cleanup retries and post-handler stale cleanup must tolerate a briefly locked memory map without turning a successful scan into a batch failure. Two-pass regional sampling must resume only from country outputs whose CSV, progress, and QA artifacts agree on schema, completed status, expected count, and zero ADM0 violations; the final manifest must combine reused and newly generated rows.
- Affected docs/scripts: `pipeline_workflow.md`, regional OSM simulated-point generators, simulated-point QA/audit scripts.

### 34. A locally configured route key pool can be partly unusable from the server

- Incident: Three of seven dedicated Google Distance Matrix keys returned `REQUEST_DENIED` from the production route server, although all seven were present in the configured distance section. Starting four workers with that unprobed ordering would have assigned three workers unusable keys and left no verified reserve strategy.
- Root cause: Key inventory and partitioning were treated as proof of server usability. The pool had not been tested alias-by-alias from the actual server egress IP before service enablement.
- Required prevention: Keep the route service disabled until every active and reserve alias is probed from the production server. Exclude permanently denied aliases, require one verified key per normal worker plus at least one verified reserve, and re-probe the final filtered env. If dedicated keys are insufficient, use `1.1.general` only as a documented, individually probed fallback; record dedicated/fallback counts and aliases only. A small real-task probe must also pass before systemd enablement.
- Affected docs/scripts: `route_api_rules.md`, route deployment helpers, key-pool probe scripts, scheduler service startup workflow.

### 35. A source probe can make the following full run fail only at generated-table promotion

- Incident: A one-country OCM authentication probe successfully wrote the Barbados source-standardized table; the subsequent 33-country run downloaded a valid Barbados response but refused to replace that generated table without `--overwrite`.
- Root cause: Probe evidence and full-run evidence were isolated, but their generated promotion target was shared.
- Required prevention: Keep probe and full runs immutable, recover only the affected country with an explicit overwrite, then build the regional audit from each country's newest successful source manifest. Do not treat a failed promotion manifest as a failed API response, and do not rerun already successful countries.
- Affected docs/scripts: station acquisition runners, OCM guidance, source-manifest audits, EV reconciliation.

### 36. Matching auditors must handle numeric IDs and equal-distance ties

- Incident: Correct nearest-station outputs were reported as mismatches because OCM numeric station IDs appeared as `123` in one table and `123.0` in another, and two stations at identical coordinates could exchange rank within an exact-distance tie.
- Root cause: The auditor compared display strings and one deterministic ID ordering instead of the mathematical nearest-distance invariant.
- Required prevention: Normalize exactly integral numeric IDs for comparison. Independently verify that each selected ID exists, its stored distance matches a fresh Haversine calculation, selected IDs are distinct, and no selected distance exceeds the k-th smallest distance plus a numerical tolerance. Do not require one arbitrary ID order inside an exact tie.
- Affected docs/scripts: `standardized_schemas.md`, nearest-two matching auditors and fixtures.

### 37. A refreshed station universe must not reuse old route progress paths

- Incident: Rebuilding EV matching after an OCM refresh left old EV route progress and QA at the canonical paths; a scheduler correctly classified them as stale outputs and blocked paid launch.
- Root cause: The new task manifest changed matching hashes but reused route output, progress, QA, and scheduler-state filenames from the earlier station universe.
- Required prevention: Every materially refreshed station universe must use an explicit route-run label beneath `RouteCal/` plus a distinct task manifest, scheduler progress, scheduler QA, and state CSV. The service unit must point to those exact paths, and deployment QA must verify them before enablement.
- Affected docs/scripts: `route_api_rules.md`, matching manifest builders, route deployment helpers, scheduler service generation.

### 38. Enabling a scheduler near the end of a local window can create avoidable partial runs

- Incident: An EV scheduler was enabled while four UTC-6 countries had only minutes left in their current 01:00–05:00 window, so three tasks began and immediately required checkpointed pause.
- Root cause: Window eligibility was checked correctly, but deployment did not distinguish a full new window from a tail fragment remaining on the deployment date.
- Required prevention: Before service enablement, inspect all selected tasks at the actual server time. If any eligible window has insufficient remaining time for the intended start policy, keep the service stopped, verify partial checkpoints if any launch occurred, and schedule a one-shot systemd start shortly before the next complete earliest window. Record UTC and user-timezone start timestamps in QA.
- Affected docs/scripts: `route_api_rules.md`, route deployment helpers, server staging audits, active ExecPlans.

### 39. A finite completed scheduler must not restart forever or leave batch QA running

- Incident: The refreshed Latin America EV scheduler completed all 18 strict tasks, but its systemd unit used `Restart=always`. The successful process restarted roughly every 15 seconds more than 1,600 times, and each short-lived process rewrote the batch QA to `running` before exiting.
- Root cause: The service policy treated successful finite completion like a daemon failure, while the scheduler updated final progress but did not rewrite batch QA after its final completion check.
- Required prevention: Finite manifest schedulers must use failure-only restart behavior, write both final progress and final QA as completed before returning success, and be stopped/disabled after the intended one-shot batch when no future manifest is queued. Completion audits must compare task-level hashes/counts and batch metadata rather than trusting service activity.
- Affected docs/scripts: `route_api_rules.md`, `latin_america_google_route_scheduler.py`, route service templates, deployment helpers, server completion audits.

### 40. Scenario analysis must validate the same directory it generated

- Incident: All 18 refreshed OCM EV analyses generated valid outputs beneath `RouteCal/OCM_20260724/TimeAnalysis`, but the batch wrapper checked the hard-coded standard `RouteCal/TimeAnalysis` directory and reported 0/18 success.
- Root cause: The child analysis command derived its output from the manifest's scenario-specific route path, while the parent validation and batch manifest independently reconstructed a standard path.
- Required prevention: Analysis and packaging wrappers must derive scenario output directories from the exact route paths in the explicit task manifest and reuse that one resolved path for execution, validation, QA, and downstream source audits.
- Affected docs/scripts: `pipeline_workflow.md`, `mena_time_analysis_batch.py`, scenario-aware analysis and delivery wrappers.

### 41. Regional plotting must not repeat the same spatial assignment and projection for every map

- Incident: The current Latin America visual rebuild assigned 144,615 stations to 937 ADM1 polygons a second time after already computing the same per-country assignments, then reprojected and dissolved the same complex regional boundary collection independently for every regional map. Progress stopped updating during these expensive phases.
- Root cause: Per-country and regional plotting paths did not share intermediate counts, projection results, or dissolve results, and phase-level heartbeat messages were absent.
- Required prevention: Accumulate regional counts from the already validated country assignments, cache identical projection/dissolve results within a run, and write progress messages during table loading, boundary loading, assignment, projection, and rendering. Resume may reuse only images newer than current input tables.
- Affected docs/scripts: `visualization_rules.md`, `progress_json_schema.md`, `plot_mena_updated_visuals.py`.

### 42. Broad station-type loops can leave zero maps that look like completed data

- Incident: A prior non-EV plotting pass created CNG country maps for all 33 countries although only three had completed CNG tasks. Ninety local, delivery-root, and structured copies survived into the combined delivery until the current-scope retrospective caught them.
- Root cause: The country plotting loop used every selected station type for every country with any completed task, and the structured-copy stage globbed every station map without checking the current country/type manifest.
- Required prevention: Generate and copy country station maps only for explicit current country/type pairs. Quarantine older out-of-scope maps to recoverable `Legacy` paths with an audit manifest; do not delete historical images or leave them in canonical browsing roots.
- Affected docs/scripts: `visualization_rules.md`, `plot_mena_updated_visuals.py`, delivery validators and stale-visual inventory tools.

### 43. An omitted source credential can invalidate the entire downstream station universe

- Incident: Open Charge Map was a known material Latin America EV source, but its API credential was not initially available to or recognized by the acquisition run. Work continued with the older EV station universe, so matching, paid route calculations, analysis, and packaging substantially understated EV coverage and all had to be rebuilt after OCM was recovered.
- Root cause: Source readiness lived partly in conversation and private-file assumptions. There was no on-disk matrix proving that every guided credentialed source was ready, attempted, blocked, or explicitly excluded before downstream hashes were frozen.
- Required prevention: Build a source/credential readiness matrix before acquisition and route-scope freeze. A missing, overlooked, denied, or unrecognized credential is a provisional coverage gap, never zero-station evidence. Do not call the station universe final until every material guided source is successfully attempted or explicitly excluded. A later credential recovery must trigger source reconciliation, source-table/global-master updates, matching-hash invalidation, isolated route reruns, analysis refresh, and repackaging.
- Affected docs/scripts: `AGENTS.md`, `source_inventory_rules.md`, `pipeline_workflow.md`, `route_api_rules.md`, regional crawling guides, source readiness/config validators.

### 44. A successful source request is not the same as a valid positive location source

- Incident: The first corrected Latin America source table cited OCM in all 33 EV cells because all 33 country requests had successful evidence. Fifteen countries nevertheless contributed zero accepted in-country OCM coordinates to the current merged station tables.
- Root cause: The table mixed “source was attempted successfully” with “source supplied valid correct station locations.” HTTP success, raw POIs, and zero-result evidence were treated as positive attribution.
- Required prevention: Populate positive source cells only when the provider contributes at least one coordinate-bearing physical-station row that passes country validation and survives the current canonical merge. Keep successful-zero, raw-only, address-only, rejected, credential-blocked, and candidate states in QA and `MISSING_AND_EXCLUDED.md`. Validate table links against normalized merged `source_name` provenance.
- Affected docs/scripts: `source_inventory_rules.md`, `geospatial_asset_rules.md`, `standardized_schemas.md`, regional source tables, `validate_region_source_inventory.py`.

### 45. Regional source tables, the global master, and delivery archives can drift independently

- Incident: Latin America had a corrected regional source Markdown file, while the global `全球分区国家清单_整合版.md` remained blank and the final ZIP preserved an earlier 33-OCM-link interpretation. The files looked plausible independently but represented different evidence states.
- Root cause: No canonical hierarchy or machine gate connected regional source provenance, the global roll-up, and the archive member.
- Required prevention: Treat the regional table as the evidence-backed regional authority and the global table as its validated roll-up. After source reconciliation, require exact country/type cell synchronization, generate `source_inventory_audit.csv`, and compare the packaged table bytes or SHA-256 with the current regional file. Package QA must derive link counts from source-inventory QA rather than hard-coded provider counts.
- Affected docs/scripts: `AGENTS.md`, `source_inventory_rules.md`, `pipeline_workflow.md`, `progress_json_schema.md`, delivery validators and packagers.

### 46. Archive-only delivery makes review harder and is not the user's default

- Incident: The Latin America handoff was repeatedly rebuilt as a large ZIP even though the user wanted to inspect files directly and preferred to perform any final compression personally.
- Root cause: “Package” was interpreted as “compress” rather than “assemble a validated handoff directory,” and the packager made the ZIP the primary artifact.
- Required prevention: Build a browseable delivery directory with `Results/`, `Sources/`, and `DeliveryInventory/` as the default. Verify every copied file against the explicit SHA-256 inventory. Create a compressed archive only when the user explicitly requests one; CRC checks then supplement, rather than replace, folder hash validation.
- Affected docs/scripts: `AGENTS.md`, `source_inventory_rules.md`, `pipeline_workflow.md`, regional delivery builders and QA.

### 47. Native coordinates, final contribution, and station-type attribution are different questions

- Incident: Brazil ANP CSV was described as lacking a valid CNG contribution, which could be read as a download/API failure or as no useful contribution at all. In fact the CSV download completed with 45,765 address-only PTR rows, and validated geocoding left 7,326 final PTR stations carrying `br_anp_csv` provenance. It was correctly absent from CNG because the CSV adapter is PTR-only and the CNG classification comes from the API `produtos` list.
- Root cause: Reporting emphasized the acquisition-time native-coordinate count (zero) and final source cells without explaining the geocoding promotion or the per-type classification boundary.
- Required prevention: Report source status at three separate layers: acquisition success/raw and native-coordinate counts; geocoding/reconciliation contribution; and country/type-specific final provenance. An address-only source can become a valid contributor after geocoding, while identity overlap must not make it a contributor to a station type it cannot classify.
- Affected docs/scripts: `source_inventory_rules.md`, `pipeline_workflow.md`, source readiness and inventory audits, regional acquisition reports.

### 48. Pre-creating station type directories for every country creates clutter

- Incident: The Southwest Pacific region initialization created EV/PTR/CNG/HYD subdirectories for all 14 countries, but many small island countries have no CNG or HYD source data at all. These empty directories had to be removed.
- Root cause: The directory creation script used a uniform template (all four station types) instead of checking the actual data-source availability per country/type.
- Required prevention: Region initialization should create only country-level skeleton directories: `MapData/Basemap/`, `MapData/DistrictEdge/`, `Shared_SimPoints/`, and `Results_<ISO3>/`. Station type subdirectories (`EV/`, `PTR/`, `CNG/`, `HYD/`) with their `Stations/`, `Matching/`, `RouteCal/`, `Spots/` children should be created only when a confirmed data source exists for that specific country/type pair. This keeps the directory tree clean and immediately shows which country/type combinations have actual data.
- Affected docs/scripts: `pipeline_workflow.md`, `AGENTS.md`, region initialization scripts.

### 49. geoBoundaries GitHub raw URLs on main branch return Git LFS pointers

- Incident: Downloading geoBoundaries GeoJSON files from `raw.githubusercontent.com/wmgeolab/geoBoundaries/main/...` returned small (~130 byte) Git LFS pointer files instead of actual GeoJSON data. The same files at commit-specific URLs (`raw/9469f09/...`) returned valid GeoJSON. Additionally, each country can use a different commit hash (AUS used `bdfb316`, NZL used `41af8f1`, small countries used `9469f09`).
- Root cause: The geoBoundaries repository stores large GeoJSON files via Git LFS. GitHub's raw endpoint on the `main` branch returns LFS pointer metadata. Commit-pinned raw URLs resolve the actual LFS-stored content.
- Required prevention: Always query the geoBoundaries API first (`https://www.geoboundaries.org/api/current/gbOpen/<ISO3>/ADM0|ADM1/`) to get the correct `gjDownloadURL` which includes the pinned commit hash. Save the full API response as the metadata JSON file. Use the download URL from the API response directly — do not construct URLs manually from a guessed commit hash. For small island countries with complex multi-polygon coastlines, prefer the `simplifiedGeometryGeoJSON` URL from the API response to avoid download timeouts.
- Affected docs/scripts: `geospatial_asset_rules.md`, map data download scripts, region initialization tooling.

### 50. Too many parallel GitHub raw downloads trigger connection resets

- Incident: When downloading geoBoundaries data for 12 small countries simultaneously, GitHub began resetting TCP connections after ~19 seconds of idle request sending. Sequential downloads with 5-second delays and the `--retry 3 --retry-delay 15` curl flags succeeded reliably.
- Root cause: GitHub's raw content CDN throttles or resets connections when too many concurrent requests arrive from the same IP.
- Required prevention: Download geoBoundaries data sequentially with a minimum 5-second delay between requests. Use `curl --retry 3 --retry-delay 15` for resilience. For a large batch of countries, split into groups of 4–6 with longer pauses between groups. The API metadata fetch (lightweight JSON, ~2KB each) can run in parallel, but the actual GeoJSON downloads must be serialized.
- Affected docs/scripts: `geospatial_asset_rules.md`, map data download scripts.

### 51. ADM0 containment alone does not make a geocode a station coordinate

- Incident: Southwest Pacific address geocoding returned in-country coordinates for broad localities, entire roads, a country centroid, a school, and a church. Those rows initially entered coordinate-bearing source tables even though they did not locate the named station.
- Root cause: Promotion checked API success and ADM0 containment but did not validate Google result types, spatial resolution, or obvious semantic category conflicts.
- Required prevention: Preserve result types and location type in the cumulative cache. Reject country/locality/neighborhood centroids, route-only midpoints, and incompatible categories such as schools, churches, or natural features. Keep rejected rows in the pending/manual queue. After changing the quality gate, rematerialize all historical cache/fanout evidence, including tasks with zero accepted rows, so stale source tables cannot survive. Explicit source exclusions must filter both current and historical fanout and must remove excluded rows from rematerialized pending tables while preserving immutable responses and the cumulative cache.
- Affected docs/scripts: `pipeline_workflow.md`, `geospatial_asset_rules.md`, paid geocoding scripts and QA.

### 52. Antimeridian-spanning boundaries must not become nearly global query boxes

- Incident: Fiji and New Zealand ADM0 multipolygons span both negative and positive longitudes. A naive `.bounds` query produced `-180..180` or `-176.9..178.6`, causing Overture to scan near-global Places partitions.
- Root cause: The acquisition adapter treated every WGS84 boundary as a single non-wrapping bbox.
- Required prevention: When an ADM0 bbox is wider than 180 degrees, derive separate west/east component bboxes, persist them in raw query metadata, select partitions intersecting either window, and use an OR predicate. Add a regression test proving no emitted query bbox exceeds 180 degrees.
- Affected docs/scripts: `pipeline_workflow.md`, Overture/STAC adapters, regional acquisition tests.

### 53. An outer command timeout may leave the real child process running

- Incident: A long OSM/official acquisition command outlived the shell tool timeout because the `uv` and Python child process tree continued in the background. A recovery launch with the same scope risked duplicate work and conflicting writes.
- Root cause: The wrapper timeout controlled the outer process interaction, not a verified termination of every descendant.
- Required prevention: Before recovery, inspect the exact process tree and progress heartbeat, stop only processes whose command lines match the intended run, verify they are gone, and use a new immutable recovery run ID. Background launches must inherit `PYTHONPATH`, redirect logs, and start hidden.
- Affected docs/scripts: `progress_json_schema.md`, long-running acquisition and recovery procedures.

### 54. Current and planned facilities can coexist in one official table

- Incident: The current NSW EV CSV contained 1,860 non-upcoming coordinate rows and 98 rows explicitly labelled `Charger_Type=Upcoming`.
- Root cause: Treating an official current download as an all-operational station table would have promoted planned facilities.
- Required prevention: Inspect status/type fields before standardization, preserve excluded planned rows in QA, and include only operational/current records in the accessibility station universe unless a scenario explicitly requests future infrastructure.
- Affected docs/scripts: `source_inventory_rules.md`, regional official-source adapters and exclusion QA.

### 55. An optional address-enrichment page must not invalidate a valid primary register

- Incident: The CSIRO HyResource XLSX downloaded and parsed successfully, but a later run marked the whole source job failed because Toyota's supplemental address page returned HTTP 403 to the scripted client.
- Root cause: A best-effort location-enrichment fetch shared the primary source's fatal error path even though the primary register, status classification, and other address evidence remained valid.
- Required prevention: Distinguish primary-source retrieval from optional enrichment. Preserve enrichment fetch failures in raw/QA metadata, continue processing the valid primary register, and leave only the affected address rows unresolved when no precise alternative exists. Never downgrade an otherwise valid source-wide acquisition because one optional per-record enrichment page is blocked.
- Affected docs/scripts: `source_inventory_rules.md`, official-source adapters, geocoding preparation and acquisition QA.

### 56. Coarse remote Parquet partitions require an exact pushed-down category filter

- Incident: An antimeridian-safe Fiji Overture query correctly selected only two spatial partitions, but each partition covered a large fraction of the globe. Applying three regular expressions to nested category fields made the atomic country query consume hours of CPU even though final normalization accepted only six exact category values.
- Root cause: The remote scan used a broader discovery predicate than the downstream allowlist. Spatial bboxes could not prevent decompression and per-row regular-expression work inside coarse publisher partitions, and country-level progress could not advance until the atomic query returned.
- Required prevention: Push the same explicit station-category allowlist used by normalization into the remote SQL with case-normalized exact membership tests. Keep country/partition shards, antimeridian split bboxes, query checkpoints, and heartbeat progress. Treat a long-running heartbeat as active work rather than zero results, and record partition IDs and elapsed time in source QA.
- Affected docs/scripts: `pipeline_workflow.md`, Overture/STAC adapters, remote-columnar acquisition QA and regression tests.

### 57. Shared scope readers must recognize the canonical acquisition field aliases

- Incident: The Southwest Pacific 56-row acquisition task manifest passed acquisition validation with `country_iso3,facility_type`, but the shared station-location manifest builder rejected it because it accepted only `country_code,station_type`.
- Root cause: Two canonical modules represented the same task key with different documented field names, while the shared reader treated only one representation as valid.
- Required prevention: Scope readers used across pipeline stages must accept the two explicit pairs `country_code/station_type` and `country_iso3/facility_type`, normalize either pair to `country_code/station_type` internally, and continue to reject blanks, mixed/incomplete pairs, and duplicates. Add a regression fixture using the acquisition form.
- Affected docs/scripts: `geospatial_asset_rules.md`, shared scope readers, station-location manifest builders and geospatial asset auditors.

### 58. A full acquisition matrix includes explicit gaps that cannot have location manifests

- Incident: The station-location manifest builder successfully wrote all 21 Southwest Pacific country/type manifests with data, then marked the batch failed because the same explicit 56-row acquisition matrix also contained 35 `no_coordinate_source` tasks with no merged station table.
- Root cause: The builder assumed every scoped task represented a completed positive station universe, while the acquisition manifest intentionally represented positive tasks and auditable coverage gaps together.
- Required prevention: Keep the full matrix as the scope authority. When explicitly requested, count a missing merged table as a skipped coverage gap, not an error, while continuing to fail on schema, parsing, or write errors. QA must report successful, skipped-gap, and failed counts separately; no skipped row may be interpreted as proof of zero facilities.
- Affected docs/scripts: `geospatial_asset_rules.md`, station-location manifest builders, acquisition coverage QA.

### 59. Source-inventory validation must accept the global master's legacy and canonical ISO3 headers

- Incident: Southwest Pacific regional/global source tables were synchronized correctly, but validation failed to locate the global table because the generated section used `ISO3` while the validator required the legacy header `建议 ISO3`.
- Root cause: The validator coupled table discovery to one presentation label even though both labels represent the same governed ISO3 key and the global master legitimately contains both styles across regions.
- Required prevention: Locate source tables by `English`, `中文`, and an ISO3 header that may be either `ISO3` or a label ending in ` ISO3`. Resolve PTR/EV/CNG/HYD indices from the actual header, supporting both canonical labelled columns and the legacy `油/电/气/氢` labels instead of assuming a fixed order. Retain strict seven-cell, country-count, ISO3-scope, per-type cell, and evidence checks; do not relax provider or provenance validation.
- Affected docs/scripts: `source_inventory_rules.md`, regional/global source-inventory validators and fixtures.

### 60. Staleness alone must not turn usable station data into research-only evidence

- Incident: Northern Territory MyFuel supplied a public November 2024 XLSX with station-level coordinates, and NSW FuelCheck supplied public monthly station/address histories, but the Southwest Pacific audit left them unpromoted because they were not live API snapshots.
- Root cause: Freshness was treated as a binary admission gate instead of a limitation to preserve in provenance. This confused “not current” with “not usable” and unnecessarily reduced the working station universe.
- Required prevention: Ingest the newest lawful station-level snapshot available even when stale, record its vintage and provisional status, and replace or enrich it when newer validated data arrives. A newer source must not blindly delete unmatched older stations without closure/decommissioning evidence. Continue to exclude license-blocked, aggregate-only, category-incompatible, invalid-location, planned, or known-closed records.
- Affected docs/scripts: `AGENTS.md`, `source_inventory_rules.md`, `pipeline_workflow.md`, regional acquisition guides, readiness matrices, and source-specific adapters.

### 61. Official infrastructure layers can contain more planned rows than operational rows

- Incident: Malaysia MEVnet returned 4,457 in-country EV coordinates, but 3,092 were `Newly Proposed`; only 1,365 were `Existing` with a positive existing-charger count.
- Root cause: The first ArcGIS export treated every coordinate-bearing feature as an operational station and did not push the status predicate into the service query.
- Required prevention: Inspect status and existing-capacity fields before promotion, persist the exact ArcGIS `where` clause, retain the unfiltered run as evidence, and deliberately replace only the generated source table with the operational subset. Planned rows remain in exclusion QA.
- Affected docs/scripts: `source_inventory_rules.md`, `pipeline_workflow.md`, ArcGIS adapters, regional guides and QA.

### 62. A shared pending-geocode filename can be stale after sequential source runs

- Incident: A corrective Malaysia source run produced zero address-only rows, while an older generic country/type pending CSV from the previous run remained on disk. Sequential source-only runs can also overwrite that shared filename with only the latest source subset.
- Root cause: Pending evidence was source-specific inside run directories but was materialized to one shared country/type filename without an aggregate membership manifest or stale-file invalidation.
- Required prevention: Build paid lookup manifests from immutable source-run pending files, or from a manifest-validated aggregate. Treat generic pending files as non-authoritative unless their source/run membership and freshness are validated. A zero-pending rerun must not leave an older generic file looking current.
- Affected docs/scripts: `source_inventory_rules.md`, `pipeline_workflow.md`, acquisition pending writers, geocoding/Places manifest builders.

### 63. Places Text Search has two valid but different coordinate-enrichment roles

- Incident: Strict station-category matching correctly rejected three Gas South CNG rows because Google labelled the named sites as a street address, bus station, and university. The official Gas South table, however, already established the three vehicle-refuelling facilities; Google was only locating those stated sites.
- Root cause: One acceptance gate conflated independent station discovery with coordinate resolution for a vetted upstream facility identity.
- Required prevention: Record either `station_identity_match` or `trusted_source_address_resolution`. The trusted mode requires an official/operator station row, an in-country named-site/address match, preserved Google types and scores, and original-source attribution. Google remains enrichment, never the human-readable station source.
- Affected docs/scripts: `source_inventory_rules.md`, `pipeline_workflow.md`, Google Places recovery and QA.

### 64. A live heartbeat does not justify an unbounded remote-columnar probe

- Incident: The Brunei Overture probe updated its heartbeat for 2,182.89 seconds but produced no candidate table for the smallest-country scope.
- Root cause: The single-worker future had repeated 20-second heartbeat waits but no bounded wall-clock termination policy; its remote Parquet scan could not be cancelled safely inside the thread.
- Required prevention: Establish a smallest-scope time bound before a regional launch. On expiry, terminate only the verified process tree, preserve query/STAC checkpoints, write failed QA with `TECHNICAL_TIMEOUT`, and use independent sources. Never interpret the timeout as zero facilities.
- Affected docs/scripts: `pipeline_workflow.md`, progress/QA procedures, Overture adapters.

### 65. An empty initial locator page may hide a complete first-party JSON directory

- Incident: The Lao State Fuel branch page appeared to contain only empty province and district selectors, so it was initially classified as a static page without usable station rows. Its own change handler called `/branch/filter/province/{id}`; the 18 province IDs published in the HTML returned 96 station records with IDs, coordinates, and administrative fields, of which 95 passed LAO ADM0.
- Root cause: The first audit examined rendered/static content but did not inspect the page's first-party event handlers and JSON requests.
- Required prevention: For an official locator with an empty map or selector, inspect its first-party JavaScript and network calls before excluding it. Enumerate only IDs published by the page, preserve raw JSON and response hashes, deduplicate on publisher IDs, and apply the standard ADM0/vintage gates. Do not infer zero facilities from an empty initial DOM.
- Affected docs/scripts: `pipeline_workflow.md`, official-locator adapters, regional source-readiness matrices and acquisition QA.

### 66. Successful pagination can still omit records when the sort key is unstable

- Incident: The Petrolimex locator reported 3,028 published stations, while its 61 default 50-row pages produced only 2,857 unique IDs because the API sorted many tied records only by `Created`.
- Root cause: HTTP success, page count, and final-page completion were mistaken for snapshot completeness; duplicate IDs across drifting pages hid missing records.
- Required prevention: Compare reported totals, raw rows, and unique publisher IDs. Prefer a single bounded response larger than the reported total when the first-party API explicitly supports it, or require a stable ID tie-breaker/overlap strategy. Fail hard on any count mismatch and retain the prior usable table. The corrected single-snapshot request returned exactly 3,028 unique IDs.
- Affected docs/scripts: `pipeline_workflow.md`, official-locator adapters, acquisition QA and pagination regression tests.

### 67. Successful address resolution must rematerialize the residual pending table

- Incident: Google Places accepted 2,357 of 2,385 NSW FuelCheck station addresses, but the acquisition-time pending CSV still contained all 2,385 rows, so the regenerated missing/excluded report materially overstated unresolved work. A Singapore OneMap run had the same stale-pending pattern after resolving all 38 SPC addresses.
- Root cause: The enrichment scripts wrote accepted coordinate tables and audit CSVs but treated the pending input as immutable output state, leaving downstream reports to read a stale pre-resolution count.
- Required prevention: After each completed address-resolution run, rematerialize a source-specific pending table containing only rejected or failed rows; write a header-only table when all rows resolve. Record the residual count in QA and regression-test both partial and complete resolution. Keep immutable acquisition evidence in the source run directory rather than using a stale canonical pending file as history.
- Affected docs/scripts: `pipeline_workflow.md`, Google Places and OneMap recovery scripts, pending-table tests, missing/excluded generators and readiness matrices.

### 68. A trusted address source can still match the right facility type in the wrong city

- Incident: The historical first Afghanistan CNG station was stated to be in Sheberghan, but Places selected an unrelated operational gas station in Mazar-i-Sharif because both were inside Afghanistan and the returned type was `gas_station`.
- Root cause: Trusted-source mode treated a modest fuzzy address score plus the expected category as sufficient, without enforcing the distinctive source locality.
- Required prevention: Carry source-curated city/island/street/terminal tokens into Places QA and require them in the returned name/address. Country containment and type compatibility never substitute for the named locality. A failed locality match returns to residual pending.
- Affected docs/scripts: `source_inventory_rules.md`, `pipeline_workflow.md`, Google Places recovery, regional address-resolution manifests and tests.

### 69. Places reruns need a single-writer lock and provenance-preserving rematerialization

- Incident: A timed-out Padma Places command remained alive while a recovery process started with the same run ID. The two processes raced on a shared cache temp file, and sequential source-specific runs could replace accepted rows belonging to an earlier source.
- Root cause: Run directories had no atomic ownership lock, cache temp names were shared, and output materialization rebuilt a whole country/type table from only the current batch.
- Required prevention: Acquire an atomic per-run lock before cache/progress/output work. Reject duplicate processes, use ownership tokens, and replace only attempted source provenance while retaining unattempted rows. Corrected zero-accepted batches must write header-only outputs under an explicit empty-overwrite gate.
- Affected docs/scripts: `pipeline_workflow.md`, `progress_json_schema.md`, Google Places recovery and regression tests.

### 70. Request throttles must apply to successful first attempts

- Incident: A configured `min_pause_sec` slowed only retries, so a successful multi-page official crawl could send normal requests back-to-back despite its declared pacing policy.
- Root cause: The pause call lived in the retry branch instead of the common pre-request path.
- Required prevention: Apply source pacing before every network attempt, including the first successful request, while keeping retry backoff separate. Test elapsed/request sequencing without logging secrets.
- Affected docs/scripts: `pipeline_workflow.md`, acquisition HTTP clients and timing tests.

### 71. Regional Overture must not rescan the same coarse partitions once per country

- Incident: The first South Asia Overture run spent more than an hour on Afghanistan and the dispatcher would have repeated the same roughly 0.6 GB coarse partitions for each of eight countries.
- Root cause: `run()` called an already regionalized method separately for each country group instead of passing the full explicit batch.
- Required prevention: Perform one bounded regional scan over the union of explicit country bboxes, preserve every bbox and selected partition checkpoint, then split accepted records by ADM0. Use a terminable subprocess and record `TECHNICAL_TIMEOUT` rather than zero facilities when the bound expires.
- Affected docs/scripts: `pipeline_workflow.md`, Overture acquisition runner, progress/QA and adapter tests.

### 72. Publisher PDF heading totals can disagree with their own station serials

- Incident: RPGCL's 34-page operated-CNG directory printed district counts summing to 601, while its physical tables contained 652 traceable station rows; several headings understated the table, and Tangail's visible sequence began at 02 because serial 01 was absent. A parser that used each heading count as the section-transition condition stalled and first returned only 249 rows.
- Root cause: A presentation-layer summary was treated as the authoritative table boundary and exact truth, while continuation tables, multiple same-page headings, variable extracted columns, and publisher corrections were ignored.
- Required prevention: Assign PDF tables to headings by page geometry, parse actual table serials independently, retain printed-versus-parsed counts by section, and use a separate conservative minimum-row gate plus rendered-page samples to detect truncation. A documented publisher mismatch is not a reason to discard traceable rows. Strip proprietor/contact fields from parsed outputs and exclude privacy-sensitive raw PDFs from delivery.
- Affected docs/scripts: `pipeline_workflow.md`, PDF directory adapters, source QA, privacy audits, and regional acquisition guides.

### 73. Paid enrichment must preflight every final materialization target

- Incident: The RPGCL Places run completed all 652 paid/cached searches and wrote 427 accepted rows plus a 225-row source residual, then failed at the last step because the acquisition-created generic BGD/CNG pending table already existed. Progress remained at `running` until a cache-only overwrite recovery, even though the paid work had finished.
- Root cause: Overwrite guards were checked piecemeal during final materialization rather than as a complete pre-request target set. Earlier outputs could be written before a later target rejected the batch.
- Required prevention: Before the first paid request, enumerate the accepted table, every source-specific residual table, and every generic country/type residual table. If any exists without explicit authorized overwrite, fail immediately with failed progress and issue zero paid requests. Record target counts and hashes in the ExecPlan, then use immutable response caches for the scoped recovery.
- Affected docs/scripts: `pipeline_workflow.md`, Google Places recovery, progress handling, paid-run dry runs, and regression tests.

### 74. A positive source table does not show how much each source contributes after deduplication

- Incident: Several regions had valid source URLs and merged provenance, but no
  consistent answer to how many final physical stations came exclusively from
  each source or were corroborated by multiple sources. An earlier
  Southwest-Pacific count file reported only inclusive tokens, which could be
  misread as additive and overstate the physical universe.
- Root cause: Source-inventory validation answered whether a source contributed
  at least one row, but the closing workflow did not require a source-overlap
  audit derived from the final deduplicated table.
- Required prevention: After every regional reconciliation, emit inclusive,
  exclusive, shared, and exact source-combination counts. Require combination
  totals to equal the final physical-station denominator; exclude geocoders as
  station-identity sources; label inclusive counts non-additive; and refresh a
  human-readable regional report whenever the merged table changes.
- Affected docs/scripts: `source_inventory_rules.md`, `pipeline_workflow.md`,
  regional acquisition guides, delivery inventories, and
  `audit_station_source_contributions.py`.

### 75. Provider abbreviations and run names are not source-coverage evidence

- Incident: A South Asia OCM coverage audit searched run names and
  `*ocm*standardized.csv`, concluded that no formal OCM run existed, and started
  eight duplicate requests. The authoritative run was named
  `south_asia_global_20260727T01`, while its canonical outputs used the full
  `openchargemap` token. Four existing non-empty tables were discovered only
  when the writer's overwrite guard rejected replacement.
- Root cause: Source coverage and overwrite preflight were inferred from
  provider abbreviations in paths instead of exact `source_id`, country, and
  station-type values in source manifests and writer-derived target paths.
- Required prevention: Audit prior coverage from manifests, not directory
  names. Before a live recovery, resolve every target with the same naming
  convention as the writer and snapshot its existence, row count, hash, and
  authoritative manifest. Treat a failed duplicate attempt as evidence, never
  as a replacement for the earlier audited run.
- Affected docs/scripts: `pipeline_workflow.md`,
  `source_inventory_rules.md`, regional readiness builders, source-coverage
  audits, and acquisition preflight tooling.

### 76. Successful zero-result tasks need explicit source manifests

- Incident: Historical OSM runs wrote manifests only for station types with
  accepted rows, leaving 137 successful zero-result scans indistinguishable
  from work that had never run.
- Root cause: The writer treated the source-specific station CSV as the only
  completion artifact and skipped zero-result materialization entirely.
- Required prevention: Write a source manifest for every attempted
  source/country/type task, including explicit zero-result status and retained
  raw/query hashes. Reconstruct old zero manifests only from hash-verified raw
  evidence and reproducible parser counts.
- Affected docs/scripts: `pipeline_workflow.md`,
  `source_inventory_rules.md`, open-source coverage audits and OSM writers.

### 77. Large PBF sparse indexes can turn a linear scan into terabytes of I/O

- Incident: A Non-EU OSM run spent about 4.8 hours and 1.817 TB of random reads
  while processing Great Britain through a file-backed sparse node index.
- Root cause: The index optimized memory use but caused pathological random
  access on a multi-gigabyte extract and small server disk.
- Required prevention: Default station extraction to a sequential two-pass
  scan, keep the indexed reader as an explicit diagnostic option, and compare
  IDs/counts/coordinates on a small-country fixture before promotion. For
  overlapping extracts, deduplicate OSM object IDs before ADM0 clipping.
- Affected docs/scripts: `pipeline_workflow.md`, OSM acquisition adapters,
  server runbooks and regression tests.

### 78. Launcher PID assumptions cannot decide whether a long run completed

- Incident: A Foursquare recovery was started after the launcher appeared to
  lose the original child PID, but the original run had actually completed in
  the background. The competing run reached the first overwrite guard before
  writing.
- Root cause: Process bookkeeping was treated as authoritative instead of the
  final progress, QA, manifest, count and file evidence.
- Required prevention: Before any recovery, inspect the exact process tree and
  the complete artifact set. Promote only from final QA/count/hash evidence;
  never start a competing writer based solely on a missing or changed PID.
- Affected docs/scripts: `progress_json_schema.md`, long-run recovery
  procedures, source coverage audits and single-writer locks.

### 79. Cache-only paid rematerialization needs a complete-seed hard gate

- Incident: A source-specific Google Places scoring correction was intended to
  use only immutable cached responses. Without an explicit completeness gate,
  one missing response could silently turn the scoring pass into a new paid
  request.
- Root cause: Cache seeding was best-effort and the network fallback remained
  available during materialization.
- Required prevention: Before any output write, require one compatible cached
  response for every current request-manifest ID; fail on any gap and issue
  zero requests. Record complete-seed and cache-hit counts in QA.
- Affected docs/scripts: `pipeline_workflow.md`, Google Places recovery,
  progress/QA and cache-only regression tests.

### 80. Per-record redirect work must checkpoint after every successful link

- Incident: A North Macedonia EV map-link run failed on the thirteenth link
  because one valid Google Maps redirect form was not recognized; earlier
  successful resolutions would have been lost without a partial checkpoint.
- Root cause: The first implementation accumulated redirect results in memory
  and expected the full batch to finish atomically.
- Required prevention: Persist each completed link ID and resolved
  URL/coordinate immediately, recognize publisher-used explicit coordinate
  forms with tests, and resume only unresolved IDs after transient or parser
  failure.
- Affected docs/scripts: `pipeline_workflow.md`, redirect resolvers,
  progress/QA and official locator adapters.

### 81. Current publisher topology must be validated instead of inferred from a country name

- Incident: A Non-EU Geofabrik recovery used an obsolete Asia path for Georgia
  and an invented country-level San Marino path. Both returned HTML rather than
  PBF data; San Marino is currently obtained from the enclosing Italy
  `nord-est` extract and clipped to its ADM0 boundary.
- Root cause: Extract URLs were carried forward from an older guide or derived
  from country names without checking the publisher's current index and
  container-extract structure.
- Required prevention: Preflight every configured PBF URL with a bounded range
  request and verify OSM PBF header bytes. Recheck the current publisher index
  before a recovery, support enclosing or multi-extract mappings explicitly,
  and require ADM0 clipping plus OSM object-ID deduplication for container or
  overlapping extracts. An HTML response is a failed acquisition, never a
  zero-station result.
- Affected docs/scripts: `pipeline_workflow.md`, Geofabrik configuration,
  URL-preflight audits and OSM regression tests.

### 82. Official raw snapshots need a writer-enforced run-local destination

- Incident: A correct Federation BiH PDF was downloaded to the repository root
  because a bare output filename was accepted even though its entry page,
  headers, manifest and QA lived under the acquisition run.
- Root cause: The snapshot writer validated repository containment but did not
  require new raw data files to live under the run's `raw/` directory.
- Required prevention: For new downloads, reject output paths outside the exact
  `<run-dir>/raw/` directory before issuing a request. Preserve already captured
  immutable raw files in place and record their exact path and hash; do not move
  them merely to repair layout. Cache-only metadata repair may describe such a
  legacy artifact but must not refetch or alter it. During server-to-local
  transfer, treat a pre-existing canonical `.part` as protected recovery
  evidence: write the incoming complete snapshot to a versioned path and remap
  generated provenance only after its size and hash pass.
- Affected docs/scripts: official-file snapshot utilities, raw-evidence
  acquisition runbooks and file-manifest QA.

### 83. A missing batch tail does not erase completed country evidence

- Incident: A controlled Non-EU OSM interruption left six completed countries
  with 19 positive per-type manifests but no batch counts or QA file. The first
  zero-result repair pass read only completed batch count files and therefore
  omitted five missing zero-type manifests from those six countries.
- Root cause: The repair utility treated the batch-final count table as the
  only reproducible country-scan record even though each completed positive
  manifest retained the same raw paths/hashes and candidate/rejected counts.
- Required prevention: Prefer batch-final counts when present. When they are
  absent after interruption, reconstruct country-level evidence only from
  per-type manifests that agree exactly on run, country, raw paths/hashes, and
  candidate/rejected counts, and whose positive tables still match. Create
  missing zero manifests only after raw hash verification; inconsistent or
  partially started countries remain gaps and must not be inferred as zero.
- Affected docs/scripts: `pipeline_workflow.md`,
  `repair_osm_zero_manifests.py`, OSM interruption/recovery QA and regression
  tests.

### 84. Runtime configuration must not point to a closed ExecPlan

- Incident: The first Southeast Asia Overture dry-run stopped before runner
  initialization because `countries.yaml` still referenced the prior combined
  Southeast/South Asia plan under `active/` after that plan had been closed.
- Root cause: Closing the earlier plan updated the plan registry but did not
  refresh the plan path embedded in the regional runtime configuration.
- Required prevention: Before every substantive rerun, resolve and validate
  every configured `exec_plan_path` against the current active plan and index.
  A stale path must fail before network access, be recorded as
  `NOT_ATTEMPTED`, and be corrected only under the current plan with a new run
  ID.
- Affected docs/scripts: `pipeline_workflow.md`, regional acquisition
  configuration validators, ExecPlan closure and rerun preflight.

### 85. A repeated brand name is not a physical-station identity

- Incident: Reviewing the shared reconciler before adding several continental
  POI baselines showed that any two records within 75 metres could merge on an
  exact name, including distinct records emitted by the same source and
  repeated brand-only labels such as a chain name. This could collapse
  opposite motorway facilities or adjacent same-brand sites.
- Root cause: The first deduplication implementation treated name equality as
  station-specific evidence without checking source independence or whether
  the name recurred within that source.
- Required prevention: Spatial identity edges are cross-source only; same-source
  rows require an exact stable record ID. When a name recurs within either
  source, it cannot support a proximity merge by itself and needs an exact
  nonblank address or stronger explicit identity evidence. Preserve the
  component audit and regression-test both false-merge guards and valid
  address-backed merges.
- Affected docs/scripts: `pipeline_workflow.md`,
  `station_acquisition/reconcile.py`, deduplication component QA and regression
  tests.

### 86. A credential file line number is not a stable secret identifier

- Incident: The first Austria E-Control probe read one fixed line from a private
  Markdown file and returned 401, leaving open whether it had selected the
  intended key or retained Markdown wrappers. A repaired parser found the
  provider section, safely validated the 36-character UUID and registered
  domain, and tested the four exact Referer forms; all still returned the same
  401 body, correctly narrowing the state to
  `AUTH_REJECTED_UNRESOLVED`.
- Root cause: Credential selection depended on document layout instead of a
  provider-labelled section and did not independently validate the registered
  domain binding.
- Required prevention: Parse private Markdown credentials by provider labels
  or a tightly scoped legacy section, normalize BOM/wrappers/invisible
  characters, fail closed on different valid candidates, and emit only length,
  format, alias and short hash fingerprint. Dry-run and bound any
  Referer/domain matrix, never persist raw request headers, and never interpret
  401/403 as zero facilities.
- Affected docs/scripts: `pipeline_workflow.md`,
  `econtrol_public_probe.py`, regional credential readiness and authentication
  probe tests.

### 87. A completed dry run can still have skipped the requested source

- Incident: The first Sub-Saharan Overture server dry command named the
  default-disabled source but omitted `--include-disabled`. The command exited
  successfully and progress said `completed`, yet it processed zero countries
  and created zero task manifests instead of the expected 49 countries and 98
  PTR/EV planning manifests.
- Root cause: Dry-run acceptance checked process exit and terminal status but
  did not reconcile processed items and manifest count to the exact requested
  scope.
- Required prevention: For any explicitly selected default-disabled source,
  require both the exact source filter and include-disabled gate. Accept a dry
  run only when progress, QA, count rows, and on-disk manifests equal the
  expected country/type scope. Preserve a zero-processed successful command as
  `NOT_ATTEMPTED`, use a new immutable run ID, and never authorize live work
  from it.
- Affected docs/scripts: `pipeline_workflow.md`, regional acquisition
  preflights, progress/QA acceptance and Overture runbooks.

### 88. Validate background log destinations before launch

- Incident: The first Sub-Saharan Overture live launcher returned a background
  PID, but its shell immediately failed stdout redirection because the remote
  `pipeline_shared/logs/` directory did not exist. No run directory or progress
  file was created, and a clean relaunch was possible only after confirming
  that the application had never started.
- Root cause: The launcher validated the data run directory and process scope
  but assumed the log parent already existed.
- Required prevention: Create and verify stdout/stderr parent directories
  before background launch, then require both the expected process command and
  a current progress JSON heartbeat. A returned shell PID alone is not launch
  evidence; if no application artifacts exist, preserve the launcher error and
  relaunch only after checking that no child process survived.
- Affected docs/scripts: `progress_json_schema.md`, remote launch runbooks and
  long-running process monitors.

### 89. A response-boundary exception can leave a complete `.part`

- Incident: The EU OSM recovery downloaded the France PBF to exactly
  5,050,830,162 bytes but recorded a blank exception before promoting the
  checkpoint. A bounded publisher check showed that the `.part` length equaled
  the current `Content-Length`, its PBF header was valid, and its MD5 exactly
  matched Geofabrik's sidecar checksum.
- Root cause: The downloader treated any response-iteration exception as an
  incomplete transfer and the country failure serializer stored only
  `str(exception)`, which can be empty.
- Required prevention: Before resuming or discarding a large `.part`, compare
  publisher length, file signature, and an official sidecar checksum. Promote
  a three-way match through a new recovery run without redownload and record
  the validation metadata. Persist exception class plus a nonblank
  `str`/`repr` fallback for every country failure.
- Affected docs/scripts: `pipeline_workflow.md`,
  `osm_geofabrik_station_extract.py`, OSM recovery QA and checkpoint tests.

### 90. A fresh heartbeat must not carry stale elapsed-time metrics

- Incident: During the France Geofabrik recovery, the independent scan
  heartbeat refreshed `updated_at_utc` and the blocking-operation message every
  20 seconds, but retained the `elapsed_sec`, rate, and ETA values written
  before the native PBF scan began. The worker remained healthy, yet the
  progress artifact misleadingly appeared to have run for only 71.9 seconds.
- Root cause: The separate heartbeat process copied the last JSON payload and
  changed only its timestamp and message instead of recomputing all
  time-derived fields.
- Required prevention: Every heartbeat write must keep timestamp, elapsed time,
  throughput, and ETA internally coherent. Recompute them from
  `started_at_utc` and current counters, or emit explicit nulls when a value is
  not estimable. Regression-test the heartbeat payload independently from the
  native blocking worker.
- Affected docs/scripts: `progress_json_schema.md`,
  `osm_geofabrik_station_extract.py`, long-running scan monitors and regression
  tests.

### 91. A `latest` URL may advance after a transport inventory is pinned

- Incident: A direct local recovery of the server-acquired EU OSM raw files
  reproduced France, Latvia, and Malta, but the Netherlands response was
  91,052 bytes larger than the inventory-pinned raw. A fresh bounded probe
  confirmed that Netherlands and Poland had advanced while the remaining 23
  unique PBF URLs still matched their pinned lengths.
- Root cause: The transport inventory correctly pinned byte lengths and hashes,
  but the direct downloader did not compare the response-declared total with
  that pin before streaming. A mutable Geofabrik `latest` URL changed between
  server acquisition and local recovery.
- Required prevention: Compare `Content-Length` or the `Content-Range` total
  with the inventory before writing response bytes. Fail closed on a mismatch,
  preserve any completed newer response at a versioned diagnostic path, and
  either transfer the pinned raw or start a new immutable acquisition. Support
  exact inventory-path filtering so unchanged snapshots can continue without
  redownloading or touching changed sources.
- Affected docs/scripts: `pipeline_workflow.md`,
  `overture_transport.py`, raw-transfer QA and regression tests.

### 92. Generated deduplication audits can exceed Python's default CSV field limit

- Incident: The exact 2,720-target reconciliation snapshot failed at
  `Southeast_Asia/IDN/PTR/stations_dedup_components.csv` after 1,098 targets
  because a legitimate component-ID audit field exceeded the standard
  library's 131,072-byte default.
- Root cause: The snapshot row counter used `csv.DictReader` without raising a
  bounded field limit even though generated component audits intentionally
  preserve all contributing source IDs.
- Required prevention: Trusted generated-audit readers must set an explicit
  bounded field limit of at least 64 MiB before iteration. Preserve the full
  audit field; do not truncate it or call the table corrupt. Keep source-facing
  parser limits separately configurable. A failed snapshot remains immutable
  evidence and a corrected run uses a new output ID.
- Affected docs/scripts: `encoding_rules.md`,
  `snapshot_station_reconcile_targets.py`, snapshot regression tests.

### 93. Source-table finalization must apply the provider-map enricher exclusion

- Incident: Southwest Pacific source-table generation rejected
  `google_geocode` as an unmapped AUS/HYD source even though the provider map
  already declared it under `non_station_coordinate_enrichers`. The
  contribution audit excluded it correctly, but the final source-table builder
  did not read that list.
- Root cause: Two consumers implemented provider-token parsing independently;
  only one applied the canonical enricher exclusion.
- Required prevention: All positive source tables, inventory audits, and source
  contribution reports must use the provider map's explicit non-station
  enricher list. Keep enrichers in merged provenance for technical
  traceability, but never render them as station-source provider links. Any
  other unmapped accepted token remains a hard failure.
- Affected docs/scripts: `source_inventory_rules.md`,
  `finalize_station_source_evidence.py`,
  `audit_station_source_contributions.py`, provider-map regression tests.

### 94. A region selector must also select every regional default path

- Incident: A South Asia source-inventory validation was launched with the
  correct region group and global heading, but the validator silently retained
  Latin America defaults for the regional table, provider map, and station CSV.
  It failed with 33 Latin American rows and dozens of false cell mismatches.
- Root cause: `--region-group` changed only labels while argparse path defaults
  remained hard-coded to the validator's original Latin America use case.
- Required prevention: Resolve every omitted regional input/output path after
  parsing the selected region, record those paths in progress/QA, and derive
  the expected country count from the on-disk task manifest. Add regression
  coverage proving that changing the region cannot read another region's
  files.
- Affected docs/scripts: `source_inventory_rules.md`,
  `validate_region_source_inventory.py`, source-inventory regression tests.

### 95. Global source-table synchronization must resolve column order by header

- Incident: Southwest Pacific's global-master section had already migrated to
  canonical `PTR, EV, CNG, HYD` order, but the synchronization writer still
  unconditionally emitted the legacy `EV, PTR, CNG, HYD` mapping. All 14 PTR
  and EV cells were exchanged even though the regional table itself was
  correct.
- Root cause: The validator was header-aware, but the writer carried a
  hard-coded legacy-order assumption. This let the mutation create a mismatch
  that only the subsequent three-way audit detected.
- Required prevention: Both synchronization writers and validators must map
  station types from each actual header. After every sync, compare all regional
  and global cells before continuing. Retain the pre-sync backup and add tests
  for both legacy and canonical global headers.
- Affected docs/scripts: `source_inventory_rules.md`,
  `finalize_station_source_evidence.py`, source-table regression tests.

### 96. Nested source attributes can carry upstream credential-like query values

- Incident: Final delivery scanning found a 32-character `key=` value inside
  `source_attributes_json` for a German OSM EV record. It came from an upstream
  public OSM tag pointing to `api.goingelectric.de`, not from the project's
  private API file, but it was still unsuitable for canonical or delivered
  data. The first broad scanner also falsely matched harmless `mapkey=`
  attributes, and the first redaction verification re-matched its own
  `REDACTED` placeholder.
- Root cause: Station standardization preserved arbitrary nested source tags
  without applying the same secret-query rule used for top-level source URLs.
  The delivery regex lacked a query-parameter boundary and placeholder
  semantics.
- Required prevention: Sanitize every string inside nested source attributes
  before standardized output. Stream-scan all delivery files, including large
  CSVs, with exact query-parameter boundaries; allow the literal redaction
  marker and do not match suffixes such as `mapkey`. For security remediation,
  record only path/count/size and before/after hashes and do not duplicate the
  unredacted generated artifact. Rebuild affected reconciliation, regional
  evidence, contribution, inventory, readiness, and delivery outputs.
- Affected docs/scripts: `standardized_schemas.md`,
  `osm_geofabrik_station_extract.py`,
  `redact_secret_query_params.py`,
  `prepare_station_acquisition_delivery.py`, security regression tests.

### 97. A bounded header probe must not materialize a multi-gigabyte file

- Incident: Canada's 6.4 GB Geofabrik PBF finished downloading on a 3.4 GiB
  server, then the acquisition failed with `MemoryError` before scanning even
  though the intended validation needed only the first 256 bytes.
- Root cause: The normal-download branch used
  `path.read_bytes()[:256]`. Slicing happened only after Python attempted to
  allocate the entire PBF; the completed-checkpoint branch already used a
  bounded stream correctly.
- Required prevention: Every file signature or header probe must open the file
  in binary mode and read only the required prefix. Never use `read_bytes()`,
  `read_text()`, or an equivalent whole-file helper on a potentially large
  PBF, archive, Parquet file, or raw response merely to inspect a prefix.
  Preserve the completed `.part`, verify publisher size/hash, and resume under
  a new run ID without redownloading.
- Affected docs/scripts: `pipeline_workflow.md`,
  `osm_geofabrik_station_extract.py`, OSM download regression tests.

### 98. Provider-local numeric station IDs must be namespaced

- Incident: Twelve unrelated Poland EV records from EIPA and Open Charge Map
  shared the same provider-local integers. The stations were physically
  distant, but the regional QA correctly reported duplicate canonical IDs.
- Root cause: One adapter promoted a provider-local integer directly to
  `station_id`, implicitly treating it as globally unique across sources.
- Required prevention: Preserve the native value in `source_record_id`, but
  construct generated station IDs with a stable provider namespace such as
  `pol_eipa_<native_id>`. Never merge or discard cross-provider records solely
  because their local integers match.
- Affected docs/scripts: `standardized_schemas.md`, source adapters,
  reconciliation QA, and adapter regression tests.

### 99. Country code and ADM0 containment do not override contradictory locality text

- Incident: Foursquare OS returned one nominal PRK petrol record whose name was
  `HP Petrol Pump` and whose locality was Pune, Maharashtra, India, even though
  its country code and coordinates placed it inside North Korea.
- Root cause: The extractor trusted the provider country code plus ADM0
  containment without checking obvious address/locality contradictions.
- Required prevention: Reject a row when strong country-specific address,
  locality, or region text contradicts the scoped country, even if the
  coordinate passes ADM0. Preserve the candidate and rejection reason.
- Affected docs/scripts: `pipeline_workflow.md`,
  `foursquare_iceberg_station_extract.py`, semantic-rejection QA and tests.

### 100. Regional OSM extracts require strict country clipping and source-specific exceptions

- Incident: MENA's canonical audit found 4,127 rows outside the selected ADM0.
  Many were gross cross-border spillover from regional OSM extracts, while a
  smaller set of non-OSM UAE island/coast records reflected an old boundary.
- Root cause: Earlier regional ingestion treated the extract envelope as a
  country filter and later applied one generic boundary tolerance.
- Required prevention: Clip every accepted row to the target ADM0 after source
  extraction. OSM receives no outside-boundary exception. Other sources may
  use only a documented, bounded, source/country-specific near-coast exception
  with machine-readable reason and observed distance.
- Affected docs/scripts: `geospatial_asset_rules.md`,
  `pipeline_workflow.md`, `clean_mena_station_adm0.py`, source evidence QA.

### 101. Auxiliary API endpoints need the same timeout and retry bounds as data endpoints

- Incident: An Open Charge Map attempt stalled while loading reference data
  before the country query. The main endpoint had operational limits, but the
  reference endpoint did not honor the configured timeout and retry count.
- Root cause: Timeout/retry options were applied only to the primary request.
- Required prevention: Apply bounded timeout and retry policy to every network
  call in an adapter, including reference/schema/auth endpoints. A
  hash-verified compatible reference snapshot may be reused and recorded to
  isolate the country query. A timeout is technical failure evidence, not a
  zero-station result.
- Affected docs/scripts: `pipeline_workflow.md`, station acquisition runner,
  OCM progress/QA and tests.

### 102. A regional source task can be an explicit subset of a global section

- Incident: Canada was the only authorized country under the combined
  USA/Canada global section. Exact-scope finalization would either fail or
  require adding the out-of-scope United States to the acquisition config.
- Root cause: Synchronization and validation assumed every regional execution
  must cover every row in its presentation section.
- Required prevention: Partial-section synchronization is allowed only through
  an explicit subset flag and an on-disk configured country scope. The
  regional ISO3 set must be a non-empty subset, only those rows may change, and
  every unconfigured global row must remain unchanged. Record both regional
  and global country counts in QA.
- Affected docs/scripts: `source_inventory_rules.md`,
  `finalize_station_source_evidence.py`,
  `validate_region_source_inventory.py`, subset regression tests.

### 103. Inclusive provenance percentages need a separate unique-owner statistic

- Incident: Source contribution tables correctly counted a station for every
  retained provider, but those inclusive shares could not answer the mutually
  exclusive question “what percentage belongs to each source.”
- Root cause: Overlap analysis and unique attribution were treated as the same
  statistic.
- Required prevention: Keep inclusive/exclusive/combination reports, and also
  assign every final physical station to exactly one source using the stable
  priority `OSM > OCM > Foursquare > Overture > other lexical source`.
  Coordinate enrichers never own stations. Per-task assigned counts must sum
  exactly to the physical-station denominator, and regional delivery folders
  must include the unique-attribution CSV.
- Affected docs/scripts: `source_inventory_rules.md`,
  `audit_station_source_priority_attribution.py`,
  `prepare_station_acquisition_delivery.py`.

### 104. Explicit country removal must propagate to every downstream scope

- Incident: North Korea probes had produced immutable OSM/OCM/FSQ evidence
  when the user explicitly removed PRK from the required project scope.
- Root cause: Acquisition attempts, canonical completion scope, attribution,
  and future route scope were represented by different manifests.
- Required prevention: Preserve completed probe evidence, but record the
  country exclusion in the active ExecPlan and apply it to reconciliation,
  source-completion claims, unique attribution, matching, route queues,
  analysis, and delivery. An excluded country must not block closure or
  re-enter through repository-wide folder discovery.
- Affected docs/scripts: `pipeline_workflow.md`, ExecPlans, scope manifests,
  global attribution and downstream queue builders.

### 105. Stable IDs shared by one provider's products must deduplicate before matching

- Incident: Paid-route preflight found the same Australian 7-Eleven station
  twice in the canonical PTR table. Foursquare OS Iceberg and Foursquare
  Places API supplied the same global place ID, name, and coordinates, but the
  merged table retained both rows.
- Root cause: Exact ID deduplication used `(source_name, source_record_id)`.
  Cross-source spatial deduplication correctly distrusted a recurrent brand
  name, but it did not know that the two Foursquare product labels share one
  stable ID namespace. Regional finalization also reported duplicate
  `station_id` values as warnings instead of stopping.
- Follow-up audit: After the first repair, Timor-Leste still emitted one ANP
  licence twice because current and 2017 snapshots had separate source labels,
  while two unrelated Tajik operators both used local IDs `1` through `7`.
  The former is one authority-controlled ID namespace and must merge even when
  vintages disagree on coordinates; the latter are separate facilities whose
  output IDs must be deterministically namespaced rather than merged.
- Required prevention: Normalize product labels to a documented provider
  family for exact stable-ID matching while keeping unrelated publisher-local
  IDs namespaced separately. When separate output components would still emit
  an equal provider-local `station_id`, deterministically derive distinct
  canonical IDs from the provider-family/component signature without changing
  the preserved `source_record_id`. Require nonblank unique `station_id`
  within every canonical country/type table, and hard-fail reconciliation,
  route-scope freezing, and regional finalization if duplicates remain. After
  a repair, independently scan every affected canonical table, then rebuild
  counts, source attribution, inventories, staleness evidence, and deliveries
  before matching.
- Affected docs/scripts: `standardized_schemas.md`,
  `pipeline_workflow.md`, station reconciliation, regional finalization,
  route-scope preflight, and reconciliation regression tests.

### 106. Remote route commands and services must set the repository import root

- Incident: The first multi-region server deployment extracted the validated
  bundle and completed `uv sync`, but its zero-request window audit failed on
  `ModuleNotFoundError: pipeline_shared`. Local runs inherited the repository
  import root; the SSH command did not. The failure occurred before key probes,
  paid requests, or service enablement.
- Root cause: A script invoked by file path imported `pipeline_shared` before
  adding its repository root to `sys.path`, and the generated SSH/systemd
  runtime did not explicitly set `PYTHONPATH`.
- Required prevention: Every remotely invoked repository script must
  self-bootstrap its repository root before package imports. Deployment SSH
  commands must export the extracted root as `PYTHONPATH`, and generated
  scheduler/watchdog units must set the same environment. Run an import and
  zero-request window/scheduler preflight before any key probe or paid dry run;
  an import failure is a safe deployment failure, never a reason to bypass the
  preflight.
- Affected docs/scripts: `route_api_rules.md`, server bundle/deployment
  builders, window audits, watchdogs, systemd units, and deployment regression
  checks.

### 107. An all-failed route task must not stop regional postprocessing

- Incident: Pre-analysis review found that the shared Stage 4 script raised on
  an empty successful-route set, while SciPy KDE would also fail for one
  successful value or a zero-variance time set. A valid country/type route
  outcome dominated by explicit `ZERO_RESULTS` could therefore stop every
  later task in a multi-region batch.
- Root cause: Required figures were implemented only for a continuous,
  non-degenerate successful-time distribution; route-completion semantics
  correctly retained all-failed origins, but visualization did not.
- Required prevention: Treat zero success as a valid completed failure
  outcome. Write an annotated no-success distribution figure, render all
  Administrative Regions in neutral missing-data gray without a misleading
  colorbar, and preserve final-failure counts. Use a point/line fallback for
  one-value or constant-time sets. Cover all three cases with regression tests.
- Affected docs/scripts: `visualization_rules.md`, `pipeline_workflow.md`,
  `analyze_routecal_time.py`, `plot_mena_updated_visuals.py`, route-analysis
  regression tests.

### 108. A watchdog must not inherit the no-launch scheduler's terminal state

- Incident: The first watchdog check at paid-service startup recorded
  `completed_success_count_mismatch`. It saw the terminal 409-row state written
  by the preceding zero-request `--once --no-launch` preflight while the new
  scheduler process was starting. Process count and state scope were correct,
  no restart was eligible, and every later check was healthy, but the stale
  mutable paths created an avoidable startup race.
- Root cause: Deployment started the scheduler and persistent watchdog timer
  immediately after the no-launch preflight without separating preflight
  evidence from live service progress.
- Required prevention: Copy the no-launch progress/QA/state triplet to a
  prelaunch-evidence directory, clear only those exact live runtime files,
  start the scheduler, and wait for a post-cutoff heartbeat plus the full state
  row count before starting the watchdog timer. Keep the append-only incident
  CSV across recovery and include it plus terminal systemd evidence in result
  return/audit.
- Affected docs/scripts: `route_api_rules.md`, server deployment, watchdog
  terminal evidence, result transport and independent route audit.

### 109. ADM0 containment does not prove road-derived simulated origins

- Incident: The multi-region paid batch reached 356/409 tasks before Canada
  exposed a systematic ~90.5% `ZERO_RESULTS` pattern. An independent method
  audit found 79 countries whose points were uniformly sampled from ADM0/bbox
  rather than roads. All 191,910 audited points were inside ADM0, so the prior
  containment gate had passed. Several fallback generators also emitted
  counts inconsistent with their own plan: France 1,999 versus 2,000, Spain
  4,913 versus 1,000, and Malta 999 versus 1,000.
- Root cause: ADM0 was treated both as the clipping domain and as an acceptable
  sampling fallback. Route scope validated CSV/QA row agreement but did not
  require agreement with `point_count_final`, positive road
  length/segments, or non-fallback road/source fields.
- Required prevention: Canonical origins must be road-derived. Polygon/bbox
  samples are diagnostic only and cannot enter matching, paid routing,
  analysis, or delivery. Freeze scope only after planned/CSV/QA counts agree
  exactly, every row has road/PBF evidence, QA records positive road length
  and segment counts, and ADM0 containment passes. If discovered mid-run,
  preserve paid evidence, isolate unstarted road-valid tasks in a new
  manifest, and rebuild rejected countries from origins onward.
- Affected docs/scripts: `AGENTS.md`, `pipeline_workflow.md`,
  `route_api_rules.md`, simulated-point audits/generators,
  `multi_region_route_scope.py`.

### 110. Backup generated artifacts before the first progress mutation

- Incident: The first Malta road-recovery probe safely failed before replacing
  its CSV, stats, or QA, but it had already changed the previous completed
  progress JSON to `running` and then `failed`.
- Root cause: Backup was deferred until the final data-table write, although a
  long-running job mutates progress before reading the source PBF.
- Required prevention: For a generated-output repair, snapshot CSV, stats,
  progress, and QA before the first progress heartbeat. Preserve repeated
  attempts under deterministic hash-suffixed names rather than overwriting the
  first backup. A progress file is part of the recoverable generated state.
- Affected docs/scripts: `pipeline_workflow.md`,
  `recover_multi_region_road_simpoints.py`, recovery ExecPlans.

### 111. A scheduler signal flag must wake the poll wait

- Incident: The paused 409-task scheduler had no live workers, but systemd
  still reached `TimeoutStopSec=40` and sent `SIGKILL`. Its handler set a stop
  flag while Python remained in a restartable 60-second sleep. A later
  continuation readiness shell also counted its own `pgrep` inspector and
  rejected an otherwise healthy single scheduler process.
- Root cause: Graceful-stop logic checked the flag only outside the blocking
  poll wait, and the shell process predicate was self-matching.
- Required prevention: Use an event-backed interruptible wait and write
  `paused` progress/state after stopping children. Probe a real systemd stop
  before watchdog enablement. Count exact scheduler commands with an
  implementation that excludes the inspector itself; fail closed but
  distinguish a gate-predicate defect from an unhealthy service.
- Affected docs/scripts: `route_api_rules.md`,
  `latin_america_google_route_scheduler.py`, deployment readiness checks and
  scheduler regression tests.

### 112. Road-segment endpoint containment is insufficient for multipart ADM0

- Incident: The first Maldives road recovery sampled one point outside ADM0
  even though the shared collector accepted only segments whose two endpoints
  passed the country boundary test.
- Root cause: A straight segment or interpolation between accepted endpoints
  can cross outside a concave polygon or between island components.
- Required prevention: Deterministically oversample the road-length
  distribution, validate every interpolated coordinate against the preferred
  ADM0, reject outside candidates, and select the exact planned count from the
  valid road samples. QA must report oversampled and rejected counts. Fail
  closed if too few valid road points remain.
- Affected docs/scripts: `pipeline_workflow.md`,
  `recover_multi_region_road_simpoints.py`, simulated-point QA and regression
  tests.

### 113. Freeze a defect scope before the repair makes its audit clean

- Incident: The simulated-origin method audit identified 79 invalid countries,
  but successful road recovery will change those same current CSV/QA inputs
  until a refreshed audit reports all countries valid. Without a separate
  frozen scope, the exact 198 matching/route tasks invalidated by the original
  defect would then depend on conversational memory or an obsolete report.
- Root cause: The audit was both current-state validation and the only
  machine-readable record of remediation membership.
- Required prevention: Before mutating audited artifacts, freeze failed
  country/task keys, input hashes, affected origin/candidate counts, and
  explicit exclusions. Downstream reruns must intersect this immutable repair
  scope with a fresh fully validated input manifest and require an isolated
  route label. Preserve the original audit and historical paid outputs as
  evidence, but never promote them as canonical after their inputs change.
- Affected docs/scripts: `pipeline_workflow.md`, remediation ExecPlans,
  defect-audit scripts, matching/route repair-scope builders.

### 114. A file-backed osmium index must never default to the system drive

- Incident: The first Sub-Saharan recovery completed 11 countries, then the
  Democratic Republic of the Congo failed while resizing a default temporary
  `sparse_file_array`. Windows surfaced the misleading message `The printer is
  out of paper`; the actual condition was insufficient free space on C:.
  Because the batch continued, the same infrastructure failure was copied to
  the remaining 38 country rows.
- Root cause: That process had started before explicit per-pass S-drive index
  paths were implemented. The error classifier treated a shared index-storage
  failure as independent country data failures.
- Required prevention: Resolve every file-backed index below an explicit
  repository-volume index root, record free space and the resolved path, and
  refuse system temporary directories. On resize/disk-space errors, stop the
  batch rather than cascading the same failure to later countries. Preserve
  completed countries and resume only the exact unresolved set.
- Affected docs/scripts: `pipeline_workflow.md`,
  `recover_multi_region_road_simpoints.py`, recovery launchers and batch error
  classification.

### 115. A recovery resume predicate needs a tested positive branch

- Incident: An ADM0-selection helper was inserted before the body of
  `source_is_road_valid`, leaving its validation code unreachable. The first
  retry therefore treated 11 completed road tables as pending and began
  rescanning Angola. It was stopped during pass one before any table
  replacement.
- Root cause: Tests covered road-scope rejection and ADM0 selection but did not
  directly assert that a completed road CSV/stats/QA set returns true from the
  resume predicate. The restart also lacked an asserted dry-run split.
- Required prevention: Regression-test both valid reuse and fallback
  rejection. Before every restart, require a zero-write dry run whose reused
  and replacement counts match the frozen remediation scope. If an aborted
  attempt changed only progress, back up that progress and rebuild it from
  independently valid unchanged CSV/stats/QA instead of regenerating data.
- Affected docs/scripts: `pipeline_workflow.md`,
  `recover_multi_region_road_simpoints.py`, simulated-point recovery tests.

### 116. Substantive reruns invalidate hard-coded batch row totals

- Incident: Route validation and postprocessing still required the first
  409-task run's exact totals of 492,642 task-origins and 955,285 candidates.
  Road recovery intentionally corrects count defects such as France 1,999
  versus 2,000 and Spain 4,913 versus 1,000, so a valid repaired composite
  manifest will have different row totals without changing its 409 task keys.
- Root cause: Initial-scope totals were embedded as permanent invariants rather
  than derived from the selected manifest.
- Required prevention: Freeze stable task membership and explicit repair
  membership, but compute origin/candidate totals from the current
  hash-validated manifest at every matching, routing, audit, analysis, and
  delivery stage. Preserve old totals only as historical evidence.
- Affected docs/scripts: `pipeline_workflow.md`,
  `validate_multi_region_route_results.py`,
  `postprocess_multi_region_route_results.py`, batch QA tests.

### 117. Windows file-backed osmium indexes may survive handler teardown

- Incident: The restarted EU and Sub-Saharan road-origin repairs placed their
  indexes on the intended S: volume, but one long-lived Python process retained
  completed countries' memory-mapped `.idx` files. After France completed,
  its two indexes still occupied about 16.8 GB; completed Sub-Saharan indexes
  were also accumulating. Continuing through Germany, Italy, and Poland would
  eventually have exhausted the repository volume even though every
  per-package preflight initially passed.
- Root cause: The batch assumed setting pyosmium handlers to `None`, running
  garbage collection, and bounded unlink retries would release Windows file
  mappings between countries. In practice, the mappings were released only
  when the parser process exited. The free-space gate considered the next PBF
  but not locked indexes retained from earlier packages.
- Required prevention: On Windows, use one country/package per parser child
  when a completed index cannot be removed after handler teardown. Give each
  sequential run an exclusive index directory; the supervisor must wait for
  child exit, remove only exact generated `.idx` children, verify the directory
  is empty, and then start the next child. The supervisor and child both need
  current progress evidence. Stop a legacy batch during a read-only pass before
  changing strategy, preserve completed outputs, and audit the exact temporary
  files and bytes removed.
- Affected docs/scripts: `pipeline_workflow.md`,
  `run_road_simpoint_recovery_sequential.py`,
  `cleanup_osmium_temp_indexes.py`, recovery ExecPlans.

### 118. Runtime state text must be recomputed with runtime status

- Incident: Newly launched route workers correctly appeared as `running` with
  live PIDs and made progress, but their `completion_detail` temporarily said
  no live child was registered. The status override used the current runtime
  registry while the diagnostic text remained from the preceding orphaned-
  progress inspection.
- Root cause: Scheduler state composition overrode `route_status` for a live
  child without overriding the related detail field.
- Required prevention: Derive status and its human-readable detail from the
  same final runtime state. A registered child must report its worker slot and
  PID; the orphaned-progress message is valid only when no child exists.
- Affected docs/scripts: `route_api_rules.md`,
  `latin_america_google_route_scheduler.py`, scheduler state tests.

### 119. Zero is a valid QA count, not a missing-value sentinel

- Incident: The independent validator rejected an otherwise complete
  22-task route return because the terminal scheduler had zero failures and
  one task had zero failed candidates/origins. Expressions using
  `value or -1` converted those legitimate integer zeros to `-1`.
- Root cause: Numeric QA fields used truthiness to distinguish missing data
  from present data. This conflated `0` with `None` and an empty string.
- Required prevention: Parse numeric QA and terminal-evidence fields with
  explicit missing-value checks. Only `None` or a blank value may select a
  missing sentinel; integer zero and string `"0"` must remain zero. Include
  regression tests for zero success, failure, warning, restart, and incident
  counts wherever those are valid terminal outcomes.
- Affected docs/scripts: `route_api_rules.md`,
  `validate_multi_region_route_results.py`, route validation tests.

### 120. A terminal transport subset needs subset-scoped control evidence

- Incident: The first return of 189 completed road-valid tasks copied the
  correct route files, but independent validation failed four control checks.
  The derived manifest/state had 189 rows while its reused selection progress
  still reported the 409-row source audit, lacked the verified 3+1 key-pool
  counts, and copied a benign watchdog startup incident whose state count
  correctly referred to the original 409-task scheduler.
- Root cause: Data-file scope was derived exactly, but scheduler progress and
  watchdog evidence were reused from different parent/selection scopes.
- Required prevention: A completed subset transport must create distinct
  terminal progress, QA, state, and watchdog files whose task counts and key
  sets equal the subset. Record source manifest/state hashes and parent task
  count so derivation remains auditable. Preserve parent incidents in their
  original evidence, but do not relabel them as subset incidents; the subset
  watchdog QA must record the source incident count/hash and emit only events
  belonging to the subset. Never rerun paid requests to repair a control-only
  scope mismatch.
- Affected docs/scripts: `route_api_rules.md`,
  `build_multi_region_route_base_completed.py`,
  `pull_multi_region_route_results.py`, route return tests.

### 121. Server-start freshness gates must use the selected manifest count

- Near miss: Pre-deployment review of the repaired 198-task route scenario
  found that the server service-start loop still required exactly 409 state
  rows. All earlier no-launch, key, and paid probes could have passed, but the
  correct 198-row scheduler heartbeat would then have been rejected before
  watchdog start.
- Root cause: The deployment wrapper parameterized task manifests and runtime
  paths but embedded the first full batch size in a remote inline readiness
  predicate and explanatory note.
- Required prevention: Pass the parsed selected-manifest row count into every
  remote freshness/readiness predicate. Test that the predicate consumes the
  runtime count and contains no fixed historical total. Keep stable membership
  constants only in scenario-specific reconciliation helpers where that exact
  membership is the intended invariant.
- Affected docs/scripts: `route_api_rules.md`,
  `deploy_latin_america_route_server.py`, deployment regression tests.

### 122. Terminal evidence must identify the selected systemd units

- Near miss: The route-return tool parameterized the repair manifest, remote
  root, scheduler files, and run tag, but its terminal-evidence builder still
  queried the original 409-task scheduler service and watchdog timer. The
  repair route files and hashes would have been correct, while restart and
  exit-status fields could silently describe an unrelated inactive unit.
- Root cause: Data-plane identities were made scenario-specific while the
  control-plane systemd identities remained embedded string literals.
- Required prevention: Any return or audit tool that accepts a custom route
  scenario must accept validated scheduler-service and watchdog-timer names,
  use them for all `systemctl` queries, and persist the selected names beside
  captured properties. The independent validator must require those exact
  identities. Reject unsafe unit names and add regression coverage proving the
  generated remote script contains the chosen units rather than the historical
  defaults and that mismatched terminal evidence fails validation.
- Affected docs/scripts: `route_api_rules.md`,
  `pull_multi_region_route_results.py`,
  `validate_multi_region_route_results.py`, route automation tests.

### 123. A multi-scenario route composite needs composite control evidence

- Near miss: The corrected 409-task result is intentionally assembled from
  189 original terminal tasks, 22 continuation tasks, and 198 repaired-origin
  tasks. Passing only the newest 198-task terminal JSON to the full validator
  would mismatch totals; editing it to say 409 would falsely imply one systemd
  service executed the whole canonical composite.
- Root cause: Composite data/state selection was implemented before an
  equivalent aggregation model existed for scheduler, watchdog, and
  independent-validation evidence.
- Required prevention: Build a separate canonical-composite evidence JSON from
  every unchanged component terminal JSON and validation QA. Pin their paths
  and SHA-256 hashes, require clean terminal counts of 189+22+198=409, merge
  incidents, retain historical identity limitations explicitly, and validate
  the aggregate in composite mode. Never rewrite component evidence or invent
  a single service identity for a multi-run result.
- Affected docs/scripts: `route_api_rules.md`,
  `build_multi_region_composite_route_control.py`,
  `validate_multi_region_route_results.py`, route automation tests.

### 124. Unicode delivery preflights must use exact configured paths

- Incident: An ad-hoc postprocessing preflight twice reported every regional
  contribution file and the global source master missing. The first check used
  a suffix glob that also selected timestamped backups; the second passed
  Chinese filename literals through a PowerShell pipeline whose code page
  replaced them with question marks. Station hashes and all 170 country
  boundaries were valid; the missing-file claims were diagnostic artifacts.
- Root cause: The probe rediscovered filenames from rendered shell text and
  loose globs instead of using the delivery configuration's exact Unicode
  paths.
- Required prevention: Static delivery readiness must load regional paths from
  the canonical job configuration, use the exact current contribution/global
  filenames, and open them as UTF-8/Unicode `Path` objects. Shell probes must
  use a UTF-8 script/resource or ASCII Unicode escapes. Exclude backups by
  exact membership rather than trying to choose one glob result.
- Affected docs/scripts: `encoding_rules.md`,
  `audit_multi_region_postprocess_readiness.py`, delivery preflight tests/QA.

### 125. Optional HTTP transports and wrapper shapes need pre-request gates

- Incident: The first GRIDSERVE acquisition attempt stopped before its first
  request because the adapter enabled HTTP/2 while the locked environment did
  not contain the optional `h2` extra. The corrected HTTP/1.1 run completed
  both authorized bulk calls, preserved their raw responses, and then stopped
  at the schema gate because the live endpoints returned top-level arrays
  rather than the object wrappers shown in the integration guide.
- Root cause: A non-required transport feature was treated as a harmless
  client option, while the response parser recognized only the documented
  wrapper and had no explicitly observed live-shape fixture.
- Required prevention: Construct the client in a zero-request dependency
  preflight; optional transport features require an import/runtime gate and
  must not be enabled when the provider does not require them. Preserve an
  unexpected response before failing closed. Add support only for exact,
  fingerprinted live shapes with regression tests; never recursively search
  arbitrary wrappers for plausible rows.
- Affected docs/scripts: `pipeline_workflow.md`,
  `gridserve_open_data_acquisition.py`, GRIDSERVE adapter tests and guide.

### 126. Systemd readiness gates must be tested programs, not nested inline code

- Incident: A completed one-task GRIDSERVE route scenario remained in
  `activating/start-post`. Shell quoting removed Python string quotes inside an
  inline `ExecStartPost` readiness parser, so the parser repeatedly raised a
  syntax error. `Restart=on-failure` then reconstructed the already terminal
  scheduler 760 times. Route rows were intact and the paid request ran only
  once, but the control plane produced 170,013 journal records before the
  service and timers were disabled.
- Root cause: A mixed systemd/shell/inline-Python command crossed multiple
  quoting layers and had no installed-unit execution test. The readiness
  failure was also allowed to restart a scheduler whose selected manifest was
  already terminal.
- Required prevention: Put readiness logic in a versioned argv-based helper
  with regression tests, pass expected manifest counts and paths as explicit
  arguments, run `systemd-analyze verify`, and exercise the installed unit
  before enabling timers. A successor service must detect an already terminal
  manifest and exit cleanly without scheduling a restart. Audit restart counts
  and journald syntax/readiness failures independently from paid-result QA.
- Affected docs/scripts: `route_api_rules.md`,
  `wait_for_scheduler_readiness.py`, successor deployment tests and control
  incident QA.

### 127. Noncanonical vector PDFs must not dominate a batch rerun

- Incident: Canada CNG and HYD mean-drive-time PDF copies each reached about
  119 MiB and took roughly a minute to render even though only PNG is required
  for canonical delivery.
- Root cause: The analysis CLI inherited a library default that rendered PDF
  duplicates for every task, including complex administrative geometry and
  point overlays.
- Required prevention: Canonical batch CLIs render required PNG files only.
  PDF is opt-in through an explicit flag or delivery requirement; existing
  legacy PDFs may remain but do not establish current freshness.
- Affected docs/scripts: `visualization_rules.md`,
  `analyze_routecal_time.py`, route-analysis tests.

### 128. Regional point-to-ADM1 assignment must reuse labels and spatial indexes

- Incident: The first regional visualization attempt spent several minutes
  and gigabytes assigning about 71,000 Canadian stations against a 618 MiB
  high-resolution ADM1 file before producing its first figure.
- Root cause: The visualizer ignored existing ADM1 codes/names, evaluated
  complex point-in-polygon predicates at station scale, and rendered raw
  coastline detail far below output-pixel resolution.
- Required prevention: Reuse unambiguous existing ADM1 codes, names, and ISO
  subdivision aliases first. Assign only unresolved coordinates through a
  vectorized spatial index, retain nearest-polygon fallback counts, and use a
  documented in-memory, topology-preserving cartographic simplification while
  leaving raw boundary assets unchanged. Generalize sub-pixel multipolygon
  fragments for rendering, and do not force a wide country into one UTM zone;
  repair or reject invalid projected geometry before dissolve. Add assignment
  and wide-country projection regression tests and persist the simplification
  tolerance and projection rule in visualization QA.
- Affected docs/scripts: `visualization_rules.md`,
  `plot_mena_updated_visuals.py`, visualization assignment tests.

### 129. Resume freshness must include implementation and upstream QA

- Near miss: The first postprocessing `--resume` gate compared completed phase
  evidence only with the regional route manifest. After fixing Stage 4
  projection and spatial assignment, Canada, Southwest Pacific, and Southeast
  Asia would therefore have been skipped even though their outputs predated
  the implementation that defined current correctness.
- Root cause: Freshness modeled data-input modification times but omitted the
  phase implementation and the immediately upstream analysis/standardization
  QA that downstream products summarize.
- Required prevention: A resumable orchestrator must list phase
  implementation files and upstream QA/manifests as freshness dependencies.
  A completed phase is reusable only when its progress and QA are newer than
  every dependency and still pass exact task-count/error gates. Add a
  regression test in which newer implementation code invalidates an otherwise
  clean completed phase.
- Affected docs/scripts: `pipeline_workflow.md`,
  `postprocess_multi_region_route_results.py`, postprocess resume tests.

### 130. Terminal route queues must retire their watchdog timers

- Near miss: A server audit after all 198 road-repair tasks and the GRIDSERVE
  replacement were terminal found the old repair watchdog timer still enabled
  and polling every three minutes. A historical successor-gate failure also
  remained visible in the live unit state, making a completed server look as
  though work or a fault was still pending.
- Root cause: Paid-task completion and result pullback were verified, but the
  shutdown checklist stopped the scheduler without retiring the separately
  enabled watchdog timer or clearing obsolete failed gate state.
- Required prevention: After terminal evidence is captured, explicitly stop
  and disable all project timers for the finite manifest, clear obsolete
  failed unit state without deleting its journal evidence, and verify that no
  project timer or route worker remains. Treat an empty-polling watchdog as a
  control-plane defect even when it cannot issue paid requests.
- Affected docs/scripts: `route_api_rules.md`, terminal server-state audit and
  deployment/cleanup checklists.

### 131. Delivery must refresh the Results exclusion-note copy

- Incident: All 27 regional postprocessing phases completed, but final delivery
  failed immediately because most regions kept the current
  `MISSING_AND_EXCLUDED.md` only under `Sources/`; the packager required a
  separate Results copy. Two regions had Results copies, but those copies were
  older than the canonical Sources notes.
- Root cause: Delivery validated the compatibility copy before synchronizing
  it from the canonical source-evidence note, so a harmless missing copy became
  a hard stop and a stale copy could have entered delivery.
- Required prevention: In explicit overwrite delivery mode, synchronize
  `Results/MISSING_AND_EXCLUDED.md` byte-for-byte from the current canonical
  `Sources/MISSING_AND_EXCLUDED.md` before collecting delivery inputs. Fail if
  the canonical Sources note is missing or empty, and retain both delivery
  locations with identical hashes.
- Affected docs/scripts: `source_inventory_rules.md`,
  `prepare_multi_region_results_delivery.py`, delivery QA.
