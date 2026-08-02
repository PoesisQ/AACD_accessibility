# Progress JSON and QA JSON Schema

This document defines live progress and final QA JSON requirements for long-running AAACDEIM pipeline stages.

Console output is not enough. Any long-running script must write a progress JSON file before processing starts and update it repeatedly during execution.

Multi-country audit or validation scripts count as long-running scripts when they may scan many rows, files, or geometries. Spatial containment audits should record whether they used prepared geometry, sampling, or skip flags for expensive checks.

## Update Frequency

Progress JSON must be updated at least once every 30 seconds or every 100 processed records, whichever comes first.

Use atomic writes when practical: write to a temporary `.tmp` file first, then replace the target JSON file.

If the target JSON is locked and cannot be replaced after bounded retries, write a sibling fallback such as `name_rebuilt.json`. The completing progress/QA metadata must identify the actual fallback path in `output_files` or `checkpoint_files`; do not leave an older locked canonical JSON looking current.

Do not wait until the end of the task to write progress JSON.

A single blocking remote database query, cloud-object scan, subprocess, or library call does not waive the update-frequency rule. Run that work through a monitorable worker or subprocess and emit atomic heartbeat updates while it is active. The heartbeat message must identify the blocking operation and any immutable discovery checkpoints already written; a process-alive check alone is not a progress artifact. A Python thread is insufficient when a native extension can hold the GIL during indexing or parsing; use a separate heartbeat process in that case, while keeping native geospatial objects owned by the main processing context.

A heartbeat that refreshes `updated_at_utc` must also refresh every time-derived
field it publishes, including `elapsed_sec`, `rate_per_min`, and
`estimated_remaining_sec`. Do not leave a current timestamp beside elapsed or
rate values captured before a long blocking call; monitors must either receive
coherent current values or explicit `null` values when a metric cannot yet be
estimated.

Multi-country visualization also requires phase heartbeats during merged-table
loading, boundary loading, station-to-region assignment, geometry projection,
country dissolve, and regional rendering. Reusing a fresh image may count as a
processed item only after its modification time is checked against the current
input tables; file existence alone is not resumable-freshness evidence.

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

For any task that requires an ExecPlan, new or materially revised long-running scripts should also include:

- `exec_plan_path`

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

For any task that requires an ExecPlan, new or materially revised QA emitters should also include:

- `exec_plan_path`

For station standardization, include:

- `raw_station_rows`
- `standardized_station_rows`
- `deleted_or_merged_rows`
- `suspected_repetition_merged`
- `encoding_used`
- `coordinate_validation_method`
- `station_location_manifest_path`
- `accepted_coordinate_rows`
- `rejected_coordinate_rows`
- `address_only_pending_rows`

For regional station-source inventory validation, include:

- `regional_country_count`
- `global_country_count`
- `validated_source_link_count`
- `validated_positive_cell_count`
- `regional_table_sha256`
- `global_master_matches_region`
- `package_checked`
- `package_member_path`
- `package_table_matches_current`
- `credential_or_secret_url_count`
- `audit_csv`

Source acquisition QA should also record a credential/readiness matrix path and
counts by readiness state. A missing or unrecognized credential must be
distinguishable from a successful zero-result request and from zero accepted
coordinates after validation.

For browseable delivery-folder preparation, include:

- `delivery_mode`
- `delivery_dir`
- `delivery_payload_file_count`
- `delivery_total_file_count`
- `inventory_sha256`
- `per_file_hash_mismatch_count`
- `forbidden_file_count`
- `secret_scan_hit_count`
- `source_table_delivery_path`
- `source_table_sha256`
- `source_table_matches_current`
- `compressed_archive_created`
- `replaced_delivery_backup`

For boundary or geospatial asset audits, include:

- `adm0_boundary_path`
- `adm1_boundary_path`
- `boundary_exception_status`
- `geospatial_asset_inventory_path`
- `legacy_visual_count`
- `missing_canonical_visual_count`

For simulated points, include:

- `road_km`
- `point_count_raw`
- `point_count_final`
- `point_count_rule`
- `minimum_sample_size_used`
- `points_inside_boundary_count`
- `points_outside_boundary_count`
- `points_outside_boundary_share`
- `coordinate_validation_method`
- `sample_boundary_geojson`
- `outside_share_warning_threshold`
- `outside_share_hard_fail_threshold`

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
- `adm0_origin_filter`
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

When visualization or time-analysis stages exclude outside-country origins using a preferred ADM0 boundary, include an `adm0_origin_filter` object in QA JSON with at least:

- `filter_applied`
- `filter_method`
- `boundary_geojson`
- `total_origin_count`
- `inside_origin_count`
- `outside_origin_count`
- `outside_origin_share`
- `filtered_outside_best_rows`
- `filtered_outside_candidate_rows`

If a canonical analysis CSV is locked during reruns and a fallback file such as `time_by_region_rebuilt.csv` is written instead, list the actual written path in `output_files`, `non_empty_output_files`, and any stage-specific checkpoint fields.

Apply the same rule to locked progress/QA JSON: a sibling `*_rebuilt.json` is acceptable only when the actual fallback path is recorded and downstream checks prefer it over an older locked canonical artifact.

An outer shell, tool, or orchestration timeout is not proof that a spawned worker
stopped. Before launching a recovery for the same scope, inspect the exact process
tree and the progress heartbeat. Stop only descendants whose command lines match
the intended immutable run ID, verify termination, then launch a new recovery run
ID. A background `uv` launch must inherit the repository `PYTHONPATH`, redirect
stdout/stderr to known log files, and use a hidden window on Windows. Create and
verify the parent directories for both log paths before starting the background
process; a shell may report the parent launch as successful even when redirection
failed before the child application started.
Likewise, a missing or stale PID is not proof that a run failed. Promotion or
recovery decisions must inspect the final progress status, QA JSON, expected
source manifests, counts manifests, and actual output rows. If those artifacts
prove completion, do not start a competing recovery merely because the original
launcher lost track of its child PID.

API recovery/materialization jobs that can share a run directory must use an
atomic single-run lock. A duplicate process must fail before it can mutate
cache, progress, QA, accepted outputs, or pending outputs. The lock records only
non-secret process/run metadata and is released only by its owning token.

For a rerun that replaces a prior delivery or analysis result, QA JSON should also identify any retained legacy output files or the delivery inventory that lists them. A stale legacy plot must not be reported as a current canonical output.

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
