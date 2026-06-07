# MiddleEast_NorthAfrica Final Analysis Summary

Generated on 2026-06-07 after rerunning local Stage 4 analysis, refreshing delivery standardization and integrity outputs, and regenerating the structured visualization bundle under `Results/Visuals/`.

## Completed Scope

- Standard route tasks in main `Results/`: 52
- Completed standard scenarios by type:
  - `PTR`: 21
  - `EV`: 21
  - `CNG`: 10
- Candidate route rows: 99,000
- Successful candidate route rows: 90,274
- Failed candidate route rows: 8,726
- Final point-time rows: 52,000
- Successful final point-time rows: 47,416
- Merged station rows with coordinates: 46,867

## Main Output Tables

- `stations_standardized_merged.csv`
- `point_times_standardized_merged.csv`
- `overall_summary_standardized_merged.csv`
- `regional_summary_standardized_merged.csv`
- `results_delivery_manifest.csv`
- `results_final_summary_by_country.csv`
- `results_integrity_quick_audit.csv`
- `results_integrity_quick_audit_issues.csv`

## Updated Visualization Outputs

- Per country with ADM1 boundary data: `Results_<ISO3>/station_count_distribution_<type_lower>.png`
- Structured country visual browsing copies are available under `Results/Visuals/Countries/<ISO3>/...`
- Regional administrative-region station-count maps:
  - `Results/Visuals/Regional/AdminStationCount/regional_admin_station_count_<type_lower>.png`
- Regional administrative-region mean drive-time maps:
  - `Results/Visuals/Regional/AdminMeanDriveTime/regional_admin_mean_drive_time_<type_lower>.png`
- Regional country-level station-count maps:
  - `Results/Visuals/Regional/CountryStationCount/regional_country_station_count_<type_lower>.png`
- Regional country-level station-density maps:
  - `Results/Visuals/Regional/CountryStationDensity/regional_country_station_density_<type_lower>.png`
- Regional country-level mean drive-time maps:
  - `Results/Visuals/Regional/CountryMeanDriveTime/regional_country_mean_drive_time_<type_lower>.png`
- Multi-country regional maps include small black ISO3 country labels with a subtle white stroke.
- Station-density legends now use a clipped real-data range instead of a generic `0 to 1` scale, with darker fills representing higher density.
- Mean drive-time maps use a quantile-aware nonlinear red-yellow-green scale with a smaller pointed colorbar.

## Known Gaps

- `ESH / PTR` and `ESH / EV` are the only two failed Stage 4 batch items. They have route-time outputs and standardized tables, but required analysis and map outputs are missing because `MiddleEast_NorthAfrica/ESH/MapData/DistrictEdge` has no ADM1 boundary GeoJSON.
- `ESH` is omitted from the regional combined maps until an administrative-region boundary file is added.
- `SAU/5000` is excluded from the main `Results/` bundle by design and stored separately in `MiddleEast_NorthAfrica/Results_SAU_5000/`.
- HYD station-count maps are generated, but HYD mean drive-time regional maps are not generated because no completed HYD route-time task exists in the current MENA manifest.

## QA And Audit Files

- Stage 4 analysis batch: `pipeline_shared/logs/mena_time_analysis_batch.qa.json`
- Results standardization: `pipeline_shared/logs/mena_route_results_standardize.qa.json`
- Updated visualizations: `pipeline_shared/logs/mena_updated_visuals.qa.json`
- Station source integrity: `pipeline_shared/logs/mena_station_integrity.qa.json`
- Station/data audit: `pipeline_shared/logs/mena_station_data_audit.qa.json`
