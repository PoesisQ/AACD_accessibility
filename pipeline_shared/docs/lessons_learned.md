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
