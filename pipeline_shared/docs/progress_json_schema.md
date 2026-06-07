# Progress JSON and QA JSON Schema

This document defines live progress and final QA JSON requirements for long-running AAACDEIM pipeline stages.

Console output is not enough. Any long-running script must write a progress JSON file before processing starts and update it repeatedly during execution.

Multi-country audit or validation scripts count as long-running scripts when they may scan many rows, files, or geometries. Spatial containment audits should record whether they used prepared geometry, sampling, or skip flags for expensive checks.

## Update Frequency

Progress JSON must be updated at least once every 30 seconds or every 100 processed records, whichever comes first.

Use atomic writes when practical: write to a temporary `.tmp` file first, then replace the target JSON file.

Do not wait until the end of the task to write progress JSON.

## Progress JSON vs QA JSON

Progress JSON describes live runtime status.

QA JSON describes final data quality after a stage completes.

Do not merge these two concepts into one file unless the task is very small.

## Required Progress JSON Fields

Every progress JSON must contain at least:

- `schema_version`
- `task_id`
- `stage`
- `country_code`
- `region_group`
- `station_type`
- `status`
- `started_at_utc`
- `updated_at_utc`
- `input_files`
- `output_files`
- `total_items`
- `processed_items`
- `success_count`
- `failure_count`
- `skipped_count`
- `last_processed_id`
- `last_origin_index`
- `last_station_id`
- `elapsed_sec`
- `rate_per_min`
- `estimated_remaining_sec`
- `checkpoint_files`
- `errors_tail`
- `message`

Allowed `status` values:

- `not_started`
- `running`
- `completed`
- `failed`
- `paused`

If a script fails, it must update the progress JSON with `status = "failed"` and include a short error message in `message` and the last few error records in `errors_tail`.

Never include API keys, secrets, or full request URLs containing credentials.

## Required QA JSON Fields

Every QA JSON should include fields relevant to the stage. Recommended common fields:

- `schema_version`
- `task_id`
- `stage`
- `country_code`
- `region_group`
- `station_type`
- `created_at_utc`
- `input_files`
- `output_files`
- `input_row_count`
- `output_row_count`
- `required_columns_present`
- `missing_required_columns`
- `invalid_coordinate_count`
- `duplicate_count`
- `warning_count`
- `error_count`
- `notes`

For station standardization, include:

- `raw_station_rows`
- `standardized_station_rows`
- `deleted_or_merged_rows`
- `suspected_repetition_merged`
- `encoding_used`
- `coordinate_validation_method`

For simulated points, include:

- `road_km`
- `point_count_raw`
- `point_count_final`
- `point_count_rule`
- `minimum_sample_size_used`
- `points_inside_boundary_count`
- `points_outside_boundary_count`

For nearest matching, include:

- `unique_origins`
- `candidate_rows`
- `origins_with_two_candidates`
- `origins_with_less_than_two_candidates`
- `distance_method`
- `max_candidate_rank`

For route-time calculation, include:

- `route_provider`
- `candidate_rows`
- `candidate_success_rows`
- `candidate_failure_rows`
- `final_success_rows`
- `final_failure_rows`
- `final_success_rate`
- `api_dry_run_completed`
- `request_pause_sec`
- `retry_max`
- `cache_hit_count`
- `cache_miss_count`
- `key_pool_source`
- `key_section`
- `configured_active_key_count`
- `configured_reserve_key_count`
- `worker_primary_key_count`
- `runtime_disabled_key_count`
- `runtime_disabled_key_aliases`
- `full_pool_fallback_used`
- `reserve_pool_fallback_used`

For visualization, include:

- `plot_files_created`
- `map_files_created`
- `non_empty_output_files`
- `missing_region_count`
- `map_input_files`
- `boundary_files_used`
- `station_files_used`
- `point_time_files_used`
- `source_crs_or_coordinate_assumption`
- `projected_crs_or_projection_method`
- `scale_bar_km`
- `color_normalization`
- `vmin`
- `vmax`
- `colorbar_extend`
- `station_count_stats`
- `drive_time_stats`
- `station_density_stats`
- `area_calculation_crs`
- `country_label_policy`
- `country_label_count`
- `missing_boundary_countries`
- `missing_or_insufficient_regions`
- `regional_combined_outputs`

## Canonical Filenames

Simulated points:

    AAACDEIM/<REGION_GROUP>/<ISO3>/Shared_SimPoints/simpoints_<iso3_lower>.progress.json
    AAACDEIM/<REGION_GROUP>/<ISO3>/Shared_SimPoints/simpoints_<iso3_lower>.qa.json

Nearest-station matching:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Matching/nearest_<iso3_lower>_<type_lower>_two.progress.json
    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Matching/nearest_<iso3_lower>_<type_lower>_two.qa.json

Route-time calculation:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/route_<iso3_lower>_<type_lower>_with_time.progress.json
    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/route_<iso3_lower>_<type_lower>_with_time.qa.json

Best-time selection:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/best_time_<iso3_lower>_<type_lower>.progress.json
    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/best_time_<iso3_lower>_<type_lower>.qa.json

Time analysis and maps:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/TimeAnalysis/analysis_<iso3_lower>_<type_lower>.progress.json
    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/TimeAnalysis/analysis_<iso3_lower>_<type_lower>.qa.json

## Example Progress JSON

    {
      "schema_version": "1.0",
      "task_id": "jpn_ptr_route_time_2026-05-01T12-00-00Z",
      "stage": "route_time",
      "country_code": "JPN",
      "region_group": "日韩地区",
      "station_type": "PTR",
      "status": "running",
      "started_at_utc": "2026-05-01T12:00:00Z",
      "updated_at_utc": "2026-05-01T12:10:00Z",
      "input_files": [
        "AAACDEIM/日韩地区/JPN/PTR/Matching/nearest_jpn_ptr_two.csv"
      ],
      "output_files": [
        "AAACDEIM/日韩地区/JPN/PTR/RouteCal/jpn_ptr_with_time_all.csv"
      ],
      "total_items": 26000,
      "processed_items": 1200,
      "success_count": 1120,
      "failure_count": 80,
      "skipped_count": 0,
      "last_processed_id": "origin_599_candidate_2",
      "last_origin_index": 599,
      "last_station_id": "station_abc",
      "elapsed_sec": 600,
      "rate_per_min": 120,
      "estimated_remaining_sec": 12400,
      "checkpoint_files": [
        "AAACDEIM/日韩地区/JPN/PTR/RouteCal/jpn_ptr_with_time_all.partial.csv"
      ],
      "errors_tail": [],
      "message": "Route API requests are running normally."
    }
