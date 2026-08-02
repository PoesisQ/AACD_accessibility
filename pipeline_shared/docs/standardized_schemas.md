# Standardized Schemas

This document defines canonical CSV schemas for AAACDEIM standardized outputs.

Read `AGENTS.md` and `guidance_index.md` before changing this document. Any schema evolution must have an active ExecPlan as defined in `.agent/plans/PLANS.md`.

Use UTF-8-compatible text output. For CSV files intended for Excel, use `utf-8-sig`.

Column names should be lowercase snake_case unless preserving a legacy file requires otherwise.

## Station Standardized Table

Canonical filename pattern:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Stations/stations_<iso3_lower>_<type_lower>_standardized.csv

Required fields:

- `task_id`
- `country_name`
- `country_code`
- `station_type`
- `station_id`
- `station_name`
- `station_lon`
- `station_lat`
- `station_address`
- `region_level_1`
- `region_level_2`
- `region_level_3`
- `source_station_table`

Rules:

- The table must use physical-station granularity.
- Longitude comes before latitude.
- Sort by `station_name`, `station_lon`, `station_lat`, and `station_id`.
- Keep original names and addresses. Add normalized, English, or romanized columns only as separate fields when needed.
- Treat provider-native identifiers as source-local. Preserve the native value
  in `source_record_id`; when it becomes a generated `station_id`, prefix or
  otherwise namespace it by the normalized source token. Equal numeric IDs
  from different providers are not evidence of a duplicate station.
- When one provider exposes the same stable record ID through several products
  or delivery channels—or an authority republishes it in several vintages—
  normalize those product/snapshot labels to one documented provider-family ID
  namespace during reconciliation. For example, Foursquare Iceberg and
  Foursquare Places API IDs are directly comparable, as are the same
  Timor-Leste ANP licence IDs in current and historical ANP snapshots. This
  rule must not collapse equal publisher-local IDs from unrelated providers.
- If unrelated provider-local records would still emit the same canonical
  `station_id`, retain both physical rows and replace only the colliding output
  IDs with deterministic provider-family/component-namespaced IDs. Preserve
  each native value in `source_record_id`.
- `station_id` must be nonblank and unique inside every canonical
  country/station-type table. A remaining duplicate is a hard failure before
  matching, regional finalization, source attribution, or delivery.
- Coordinate-bearing source rows, address-only pending-geocode rows, and merged canonical rows must follow the storage and manifest rules in `geospatial_asset_rules.md`.

## Station Deduplication Audit Table

Canonical filename:

    stations_dedup_audit.csv

Required minimum fields:

- `before_merging`
- `after_merging`
- `deleted_or_merged`
- `suspected_repetition_merged`

Recommended additional fields:

- `source_file`
- `dedup_method`
- `coordinate_tolerance_m`
- `id_based_merge_count`
- `name_address_based_merge_count`
- `invalid_coordinate_count`
- `notes`

Companion component-level filename:

    stations_dedup_components.csv

Required minimum fields:

- `merged_station_id`
- `component_count`
- `component_station_ids`
- `source_names`
- `dedup_method`

Spatial component matches must be cross-source. Distinct records from one
source require the same stable source record ID; a repeated brand/generic name
cannot support a cross-source proximity merge without exact nonblank address or
stronger explicit identity evidence.

Stable-ID matching may cross product labels only within a documented provider
family. The component audit must record the product-level `source_name` values
that contributed to the merged physical station.

## Station Location Manifest

Canonical filename:

    stations_location_manifest.csv

Required minimum fields:

- `country_code`
- `station_type`
- `source_name`
- `raw_source_path`
- `source_standardized_path`
- `source_row_count`
- `accepted_coordinate_rows`
- `rejected_coordinate_rows`
- `address_only_pending_rows`
- `dedup_audit_path`
- `merged_station_table_path`
- `geocode_status`
- `updated_at_utc`
- `notes`

The manifest is required for newly standardized or rerun country/type station data. Existing legacy source files may remain in place, but their paths must be recorded rather than inferred from memory.

## Candidate Matching Table

Canonical filename pattern:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Matching/nearest_<iso3_lower>_<type_lower>_two.csv

Required minimum fields:

- `task_id`
- `country_name`
- `country_code`
- `station_type`
- `origin_index`
- `origin_lon`
- `origin_lat`
- `origin_region_name`
- `origin_region_code`
- `origin_road_type`
- `candidate_rank`
- `candidate_station_id`
- `candidate_station_name`
- `candidate_station_lon`
- `candidate_station_lat`
- `candidate_station_address`
- `candidate_station_region_name`
- `candidate_station_region_code`
- `straight_line_distance_km`
- `source_points_table`
- `source_station_table`

Legacy compatibility:

- If old scripts output `euclidean_distance_km`, document that the value represents Haversine straight-line distance in kilometers for longitude/latitude inputs unless a projected CRS is explicitly documented.

## Candidate Route-Time Table

Canonical filename pattern:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/<iso3_lower>_<type_lower>_with_time_all.csv

Recommended fields:

- `task_id`
- `country_name`
- `country_code`
- `station_type`
- `route_provider`
- `origin_index`
- `origin_lon`
- `origin_lat`
- `candidate_rank`
- `candidate_station_id`
- `candidate_station_name`
- `candidate_station_lon`
- `candidate_station_lat`
- `straight_line_distance_km`
- `driving_time_sec`
- `driving_time_min`
- `driving_distance_m`
- `query_status`
- `provider_status`
- `error_message`
- `request_started_at_utc`
- `request_finished_at_utc`
- `source_candidate_table`

Do not store raw API keys, request URLs containing keys, or full sensitive response payloads.

Matching validation note:

- Station identifiers may be text or numeric-looking values. Auditors may normalize
  `123.0` to `123` only when the value is exactly integral; they must not otherwise
  coerce or round identifiers.
- Exact-distance ties are valid. An independent nearest-`k` audit should verify each
  selected station exists, recompute its Haversine distance, require distinct selected
  IDs, and require every selected distance to be no greater than the `k`-th smallest
  distance within numerical tolerance. It must not require one arbitrary ID ordering
  among tied stations.

## Final Point Times Standardized Table

Canonical filename:

    point_times_standardized.csv

Required fields:

- `task_id`
- `country_name`
- `country_code`
- `station_type`
- `route_provider`
- `origin_index`
- `origin_region_name`
- `origin_region_code`
- `origin_road_type`
- `origin_lon`
- `origin_lat`
- `selected_station_id`
- `selected_station_name`
- `selected_station_lon`
- `selected_station_lat`
- `selected_station_region_name`
- `selected_station_region_code`
- `selected_station_address`
- `selected_rank_after_time_compare`
- `straight_line_distance_km`
- `driving_time_sec`
- `driving_time_min`
- `query_status`
- `source_best_time_table`

Legacy compatibility:

- If a downstream script expects `euclidean_distance_km`, either provide a compatibility alias or document the rename. Prefer `straight_line_distance_km` for new outputs.

Containment rule:

- When a preferred ADM0 country boundary exists locally, `point_times_standardized.csv` must exclude any origin outside that boundary even if the raw route table still contains that origin.

## Overall Summary Standardized Table

Canonical filename:

    overall_summary_standardized.csv

Required fields:

- `task_id`
- `country_name`
- `country_code`
- `station_type`
- `route_provider`
- `region_level_label`
- `total_candidate_rows`
- `total_final_rows`
- `unique_origins`
- `candidate_success_rows`
- `candidate_failure_rows`
- `final_success_rows`
- `final_failure_rows`
- `final_success_rate`
- `min_drive_min`
- `mean_drive_min`
- `median_drive_min`
- `max_drive_min`
- `std_drive_min`
- `p10_drive_min`
- `p25_drive_min`
- `p75_drive_min`
- `p90_drive_min`
- `source_final_points_table`
- `source_all_candidates_table`

Containment rule:

- `unique_origins`, success/failure counts, and drive-time statistics must be computed after applying the same final ADM0 outside-origin exclusion used for `point_times_standardized.csv`.

## Regional Summary Standardized Table

Canonical filename:

    regional_summary_standardized.csv

Required fields:

- `task_id`
- `country_name`
- `country_code`
- `station_type`
- `region_level_label`
- `region_code`
- `region_name`
- `region_name_english`
- `sample_count`
- `mean_drive_min`
- `median_drive_min`
- `min_drive_min`
- `max_drive_min`
- `std_drive_min`
- `p90_drive_min`
- `source_region_summary_table`

Containment rule:

- `regional_summary_standardized.csv` must be based on the same final in-country origin set used by `point_times_standardized.csv` and must not reintroduce outside-country origins through stale analysis files or blank fallback rows.

## Regional Delivery Bundle Files

After copying completed country outputs into:

    AAACDEIM/<REGION_GROUP>/Results/Results_<ISO3>/<TYPE>/

the same canonical Stage 5 filenames should be preserved unchanged:

- `stations_<iso3_lower>_<type_lower>_standardized.csv`
- `point_times_standardized.csv`
- `overall_summary_standardized.csv`
- `regional_summary_standardized.csv`
- `distribution_pdf_curve.png`
- `region_map_mean_drive_time.png`

Legacy median and maximum map files may be retained, but they are no longer canonical required files unless requested by a task.

Each copied country directory should also include country-level station-count maps by station type when boundary data exists:

- `station_count_distribution_<type_lower>.png`

The region-level delivery root:

    AAACDEIM/<REGION_GROUP>/Results/

should also contain merged delivery tables. Recommended canonical merged filenames are:

- `stations_standardized_merged.csv`
- `point_times_standardized_merged.csv`
- `overall_summary_standardized_merged.csv`
- `regional_summary_standardized_merged.csv`
- `results_source_audit.csv`
- `results_delivery_manifest.csv`
- `Visuals/Regional/AdminStationCount/regional_admin_station_count_<type_lower>.png`
- `Visuals/Regional/AdminMeanDriveTime/regional_admin_mean_drive_time_<type_lower>.png` for each completed station type with boundary data
- `Visuals/Regional/CountryStationCount/regional_country_station_count_<type_lower>.png`
- `Visuals/Regional/CountryStationDensity/regional_country_station_density_<type_lower>.png`
- `Visuals/Regional/CountryMeanDriveTime/regional_country_mean_drive_time_<type_lower>.png` for each completed station type with boundary data

These regional visual outputs should live inside figure-family subdirectories under `Results/Visuals/Regional/` instead of a flat PNG list at the `Results/` root.

If structured country visual copies are written for browsing convenience, prefer:

- `Visuals/Countries/<ISO3>/StationCount/station_count_distribution_<type_lower>.png`
- `Visuals/Countries/<ISO3>/<TYPE>/distribution_pdf_curve.png`
- `Visuals/Countries/<ISO3>/<TYPE>/region_map_mean_drive_time.png`

User-facing visual titles should use `Administrative Region` language, and map legends should use a pointed upper extension with documented robust normalization.

Recommended integrity-audit filenames:

- `mena_source_integrity_audit.csv`
- `mena_station_integrity_summary.csv`
- `mena_station_integrity_issues.csv`

## Results Source Audit Table

Canonical filename:

    results_source_audit.csv

Recommended fields:

- `task_key`
- `country_code`
- `station_type`
- `scenario_subdir`
- `source_all_candidates_table`
- `source_best_time_table`
- `source_time_analysis_dir`
- `source_time_summary_overall_csv`
- `source_time_by_region_csv`
- `source_boundary_geojson`
- `analysis_overall_status`
- `analysis_regional_status`
- `source_freshness_status`
- `notes`

Rules:

- This table should record the exact route, analysis, and boundary sources used to package each final delivery task.
- If a packaged regional summary depends on rebuilt origin-region assignments, `source_boundary_geojson` should identify the ADM1 boundary used for that rebuild when available.
- Any stale or mismatched source status should block completion rather than being silently packaged as final output.
- For scenario-specific delivery, `task_key` and `scenario_subdir` must identify the scoped manifest used for packaging. A subset scenario bundle must not replace the region-wide merged tables unless the user explicitly requests a region-wide rebuild.

If a directory inventory file is written, prefer:

- `results_country_directory_inventory.csv`

If a missing/excluded note is written, prefer:

- `MISSING_AND_EXCLUDED.md`

## Station Source Inventory Audit

Canonical regional filename:

    AAACDEIM/<REGION_GROUP>/Results/source_inventory_audit.csv

This audit links the human-readable regional/global source tables to accepted
merged-station provenance. Rules for positive evidence, regional/global
synchronization, and archive membership are defined in
`source_inventory_rules.md`.

Required fields:

- `region_group`
- `country_code`
- `station_type`
- `provider_label`
- `provider_url`
- `source_name_tokens`
- `accepted_station_rows`
- `evidence_status`
- `regional_table_path`
- `global_master_path`
- `global_master_cell_match`
- `package_member_path`
- `package_table_match`

Rules:

- one row represents one provider link in one country/type source cell;
- `accepted_station_rows` must be greater than zero;
- `evidence_status` must be `validated_positive` for final delivery;
- every non-geocoder accepted `source_name` token in the current merged station
  table must resolve to at least one audit row;
- missing credentials, failed attempts, zero accepted rows, address-only
  sources, and license/endpoint blocks must not be represented as positive
  audit rows; record them in acquisition QA and `MISSING_AND_EXCLUDED.md`;
- URLs must not contain keys, tokens, signed credentials, or other secrets.
  Apply this rule to every string-bearing field, including nested
  `source_attributes_json` copied from OSM/operator tags; a provider's public
  upstream record can still contain a credential-like query value. Redact the
  value before writing standardized output while preserving the parameter name
  and audit only the affected path, replacement count, and before/after hashes.
  Security remediation must not create a second unredacted generated backup.
  Delivery scans should require real query-parameter boundaries so harmless
  names such as `mapkey` do not trigger, and must treat the literal
  `REDACTED` placeholder as safe.

## Source Readiness Matrix

Recommended regional filename:

    AAACDEIM/<REGION_GROUP>/StationAcquisition/source_readiness_matrix_<date>.csv

Required fields:

- `region_group`
- `source_id`
- `country_type_scope`
- `auth_mode`
- `readiness_state`
- `probe_or_run_status`
- `accepted_coordinate_scope`
- `latest_evidence_path`
- `notes`

Allowed `readiness_state` values should include `ready`, `missing`, `denied`,
`license_blocked`, `endpoint_blocked`, and `not_applicable`. Do not place raw
credentials, private file contents, signed URLs, or secrets in the matrix.

## Schema Evolution Rules

If a required field must be renamed, removed, or redefined, create or update an ExecPlan first. Record the reason, migration path, compatibility handling, affected output manifests, and validation evidence.

Prefer additive changes over breaking changes. If adding optional fields, document their meaning and allowed missing values.
