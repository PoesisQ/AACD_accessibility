# Standardized Schemas

This document defines canonical CSV schemas for AAACDEIM standardized outputs.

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

If a directory inventory file is written, prefer:

- `results_country_directory_inventory.csv`

If a missing/excluded note is written, prefer:

- `MISSING_AND_EXCLUDED.md`

## Schema Evolution Rules

If a required field must be renamed, removed, or redefined, create or update an ExecPlan first. Record the reason, migration path, and compatibility handling.

Prefer additive changes over breaking changes. If adding optional fields, document their meaning and allowed missing values.
