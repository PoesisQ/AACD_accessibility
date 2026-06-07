# MiddleEast_NorthAfrica Results Notes

This `Results/` folder is the current standard-delivery bundle for completed standard-scenario route tasks.

## Current Main-Bundle Scope

- Included route tasks: 52 completed standard-scenario tasks from `pipeline_shared/logs/mena_google_route_scheduler_manifest.completed_standard.csv`.
- `ARE / CNG` is now complete and included in the current delivery manifest.
- Excluded from this main bundle: non-standard scenarios such as `SAU/5000`.

## Missing Or Incomplete Visual Outputs

- `ESH / PTR`
  - Route-time output exists and is included in standardized tables.
  - Stage 4 analysis and required map outputs are incomplete.
  - Cause: missing administrative-region boundary GeoJSON under `MiddleEast_NorthAfrica/ESH/MapData/DistrictEdge`.

- `ESH / EV`
  - Route-time output exists and is included in standardized tables.
  - Stage 4 analysis and required map outputs are incomplete.
  - Cause: missing administrative-region boundary GeoJSON under `MiddleEast_NorthAfrica/ESH/MapData/DistrictEdge`.

## Regional Visual Notes

- Regional combined maps are now organized under `MiddleEast_NorthAfrica/Results/Visuals/Regional/`.
- Structured country visual browsing copies are stored under `MiddleEast_NorthAfrica/Results/Visuals/Countries/`.
- `ESH` is omitted from regional maps until an administrative-region boundary file is added.
- Required regional outputs currently present:
  - `AdminStationCount/regional_admin_station_count_<type_lower>.png`
  - `AdminMeanDriveTime/regional_admin_mean_drive_time_<type_lower>.png`
  - `CountryStationCount/regional_country_station_count_<type_lower>.png`
  - `CountryStationDensity/regional_country_station_density_<type_lower>.png`
  - `CountryMeanDriveTime/regional_country_mean_drive_time_<type_lower>.png`
- HYD station-count regional maps are present; HYD mean drive-time maps are not generated because no completed HYD route-time task exists in the current manifest.
- Multi-country regional maps include small black ISO3 country labels.

## Excluded From Main Results

- `SAU 5000-point scenario`
  - This scenario is intentionally excluded from `MiddleEast_NorthAfrica/Results/`.
  - Its separate delivery bundle is stored at `MiddleEast_NorthAfrica/Results_SAU_5000/`.
  - Country-internal copies for the scenario are stored under `MiddleEast_NorthAfrica/SAU/5000/Results_SAU_5000/`.
