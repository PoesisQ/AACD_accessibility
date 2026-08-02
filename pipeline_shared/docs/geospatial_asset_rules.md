# Geospatial Asset and Station-Location Rules

This document defines how country boundaries, station locations, geocoding artifacts, and visual map outputs are stored and traced. Read `AGENTS.md` and `guidance_index.md` first.

## Asset Layers

Keep the following layers distinct:

1. Raw provider or crawler evidence: immutable source downloads, HTML/JSON responses, spreadsheets, shapefiles, and source-specific crawl logs.
2. Source-specific standardized station locations: one physical-station table per accepted source, with coordinates and source provenance.
3. Merged canonical station locations: one deduplicated physical-station table per country/type.
4. Boundary assets: ADM0 and ADM1 GeoJSON plus their source metadata.
5. Derived analysis and visuals: simulated points, route results, summaries, maps, delivery copies, and inventories.

Raw evidence must never be overwritten or moved by cleanup work. Source-specific and merged station tables remain traceable through `source_name`, `source_station_table`, and source manifests.

Regional or multi-country source extracts are containers, not country
boundaries. Clip every accepted station row to the target ADM0 after type
parsing. OSM rows outside the target ADM0 receive no generic tolerance. Any
non-OSM near-coast or island exception must be source/country-specific,
bounded, machine-readable, and report its reason, maximum distance, and
observed distance in QA; a global buffer is not a substitute for clipping.

Every immutable raw file declared by a source manifest must have a SHA-256 entry, including files stored once in a run-level shared raw directory and reused by multiple country/type results. QA `input_files` must list both source-local and shared raw inputs. A manifest is incomplete if it references shared raw evidence without hashing it.

The human-readable regional/global source inventories are derived provenance
indexes, not substitutes for raw evidence or station-location manifests. Their
positive-evidence, synchronization, and packaging rules are defined in
`source_inventory_rules.md`.

## Country Boundary Structure

Use this country-level structure:

    AAACDEIM/<REGION_GROUP>/<ISO3>/MapData/
      Basemap/
        <provider>_<iso3_lower>_adm0.geojson
        <provider>_<iso3_lower>_adm0_metadata.json
      DistrictEdge/
        <provider>_<iso3_lower>_adm1.geojson
        <provider>_<iso3_lower>_adm1_metadata.json
      map_asset_manifest.json

Rules:

- `Basemap/` contains the preferred ADM0 country geometry used for simulated-point containment, station-coordinate plausibility, and country-level maps.
- `DistrictEdge/` contains the preferred ADM1 geometry used for origin-region assignment and administrative maps.
- Boundary metadata must identify provider, administrative level, source CRS, retrieval date, and any territorial limitation.
- `map_asset_manifest.json` is required for newly acquired or replaced boundary assets. It records selected ADM0/ADM1 paths, provider, feature counts, CRS assumption, retrieval date, and known exceptions.
- Do not substitute an ADM1 boundary for ADM0 containment or use a bbox as equivalent evidence when a usable ADM0 geometry exists.
- A territory without an independent package, such as Western Sahara, must be an explicit exception. Its manifest must state the parent source package, clipping method, and whether ADM0/ADM1 map outputs are incomplete or unavailable.

### Boundary Download Procedure (geoBoundaries)

The preferred boundary provider is **geoBoundaries gbOpen**. Use this procedure for every new region:

1. **Query the API first** — never construct download URLs by hand:
   ```
   https://www.geoboundaries.org/api/current/gbOpen/<ISO3>/ADM0/
   https://www.geoboundaries.org/api/current/gbOpen/<ISO3>/ADM1/
   ```
   The response is the metadata JSON. Save it directly as `<provider>_<iso3_lower>_adm<N>_metadata.json`.

2. **Extract the download URL** from `gjDownloadURL` (full GeoJSON) or `simplifiedGeometryGeoJSON` (simplified). Each country returns a commit-pinned URL — different countries may use different commit hashes. Never use `raw.githubusercontent.com/.../main/...` URLs: they return Git LFS pointer files (~130 bytes), not actual GeoJSON data.

3. **Download sequentially with delays**. Parallel GitHub raw downloads trigger connection resets. Use:
   ```
   curl -sL --connect-timeout 30 --max-time 300 --retry 3 --retry-delay 15 \
     -o <output_path> "<gjDownloadURL>"
   ```
   Wait at least 5 seconds between requests. Split large batches into groups of 4–6 countries.

4. **Prefer simplified GeoJSON for small island countries**. Countries with many small islands (Fiji: 50K vertices, Kiribati: scattered atolls) download faster and are still accurate enough for point-in-polygon containment when using the `simplifiedGeometryGeoJSON` URL. Use the full `gjDownloadURL` for continental countries where boundary precision matters for road-network sampling.

5. **File naming convention**:
   - `geoboundaries_gbopen_<iso3_lower>_adm0.geojson`
   - `geoboundaries_gbopen_<iso3_lower>_adm0_metadata.json`
   - `geoboundaries_gbopen_<iso3_lower>_adm1.geojson`
   - `geoboundaries_gbopen_<iso3_lower>_adm1_metadata.json`

6. **Create `map_asset_manifest.json`** after all boundaries are downloaded. Record the selected ADM0/ADM1 paths, provider, retrieval date, and the `station_types` array (initially empty — populated when data sources are confirmed per country/type).

7. **Verify every downloaded file**: the first line must be `{"type":"FeatureCollection"...`. A file starting with `version https://git-lfs...` is an LFS pointer and must be re-downloaded from the correct commit-pinned URL.

## Region Initialization Rules

When creating a new region group:

1. Create only country-level skeleton directories. Do NOT pre-create station type subdirectories:
   ```
   AAACDEIM/<REGION_GROUP>/<ISO3>/
     MapData/Basemap/
     MapData/DistrictEdge/
     Shared_SimPoints/
     Results_<ISO3>/
   ```

2. Station type subdirectories (`EV/`, `PTR/`, `CNG/`, `HYD/`) with their children (`Stations/`, `Matching/`, `RouteCal/`, `Spots/`) are created only when a confirmed data source exists for that specific country/type pair. This keeps the directory tree clean and makes data coverage gaps immediately visible.

3. Create the regional skeleton at the same time:
   ```
   AAACDEIM/<REGION_GROUP>/
     Results/Visuals/Regional/
       AdminStationCount/
       AdminMeanDriveTime/
       CountryStationCount/
       CountryStationDensity/
       CountryMeanDriveTime/
     GeospatialAssets/
   ```

4. Download map data (ADM0 + ADM1) for every country immediately after creating the skeleton. Do not defer map data acquisition — without boundaries, simulated-point containment, station validation, regional assignment, and maps all fail or degrade.

## Station Location Structure

Use this structure for all new station-location work:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Stations/
      stations_<iso3_lower>_<type_lower>_<source>_standardized.csv
      stations_<iso3_lower>_<type_lower>_standardized.csv
      stations_<iso3_lower>_<type_lower>_address_only_pending_geocode.csv
      stations_dedup_audit.csv
      stations_location_manifest.csv
      stations_<iso3_lower>_<type_lower>.qa.json

Rules:

- Store raw crawls in the source location prescribed by the crawler guide, normally a source repository such as `UniversalDataSource/` or a country-specific raw-source directory. Do not use `Stations/` as the default raw-response dump for new work.
- Keep source-specific standardized tables in `Stations/` until they are merged. Existing root-level source tables, such as OSM standardized files, remain valid legacy-compatible inputs.
- The merged `stations_<iso3_lower>_<type_lower>_standardized.csv` is the only canonical station-location input for matching and final station-count maps.
- The address-only pending-geocode table must remain separate from coordinate-bearing station tables and must not enter matching or map layers until it has valid coordinates and passes deduplication.
- `stations_location_manifest.csv` is required for newly standardized or rerun country/type data. It lists raw/source input paths, source-specific standardized paths, accepted/rejected/address-only row counts, coordinate-bearing row counts, dedup audit path, geocoding status, and final merged path.
- Source readiness must include guided sources that were not run because of a
  missing credential, permission, license, or reachable endpoint. Do not omit
  those states from audits or convert them to zero station counts.
- Existing raw/provider files located in `Stations/` are legacy assets. Record them in the location manifest and do not move or delete them without explicit approval.
- A legacy source-specific table may have a blank `source_name`. A migration may infer the source only from its controlled filename token (for example, `_osm_standardized.csv` means `OSM`) and must validate that inference against merged-table provenance. An unmatched or ambiguous source token is a QA warning, not an `UNSPECIFIED` source silently merged into the manifest.

## Coordinate and Boundary Relationship

- Validate every coordinate-bearing source against the preferred ADM0 boundary before merging when it exists. Record accepted, rejected, and boundary-exception counts in QA/manifest outputs.
- Preserve address-only rows in the pending-geocode table with source provenance and query text. Do not create synthetic coordinates solely to make a map complete.
- Use the final ADM0 filter again at time-analysis and delivery stages; this is independent of station-coordinate validation.

## Visual Delivery Structure

Canonical current figures belong under:

    AAACDEIM/<REGION_GROUP>/Results/Visuals/
      Countries/<ISO3>/<TYPE>/
        distribution_pdf_curve.png
        region_map_mean_drive_time.png
      Countries/<ISO3>/StationCount/
        station_count_distribution_<type_lower>.png
      Regional/AdminStationCount/
      Regional/AdminMeanDriveTime/
      Regional/CountryStationCount/
      Regional/CountryStationDensity/
      Regional/CountryMeanDriveTime/

Rules:

- Country-type maps must be copied from the current analysis source only after source-audit and freshness checks pass.
- `region_map_median_drive_time.png` and `region_map_max_drive_time.png` are legacy optional files. New runs do not copy them into canonical country visual folders.
- Existing legacy images may remain in older country folders, but list them in the regional asset inventory. For future approved archival work, use `Results/Visuals/Legacy/Countries/<ISO3>/<TYPE>/` or `Results/Visuals/Legacy/Regional/` rather than mixing them with canonical outputs.
- Scenario figures use an explicit scenario label such as `Countries/SAU_5000/<TYPE>/` and must not replace standard-country figures.
- The final regional visual inventory records canonical file paths, legacy file paths, source results task keys, source boundary paths, and missing-boundary exceptions.

## Regional Inventory and Audit

For multi-country work, create a region-level generated asset inventory under:

    AAACDEIM/<REGION_GROUP>/GeospatialAssets/
      <region>_geospatial_asset_inventory.csv
      MISSING_AND_LEGACY.md

The inventory is derived metadata, not raw source data. It records for every country/type:

- selected ADM0/ADM1 boundary paths and feature counts;
- station table path, total rows, coordinate-bearing rows, invalid-coordinate rows, pending-geocode rows, source-specific table count, and dedup audit path;
- canonical and legacy visual paths/status;
- explicit boundary, source, or visualization exceptions.

Regenerate this inventory after a boundary acquisition, station-location rerun, geocoding merge, visual rerun, or delivery rebuild. Keep a progress JSON and QA JSON for the audit itself.

Also regenerate `Results/source_inventory_audit.csv` and its validation QA after
any accepted source or merged provenance changes. A source can appear in the
human-readable table only when its accepted-coordinate contribution is positive;
non-conclusions remain in `MISSING_AND_EXCLUDED.md`.

Each region implementation must provide a scoped, additive station-location manifest migration and geospatial asset audit before changing its own legacy assets. Do not use a completed region as a migration target unless the user explicitly asks for that region; these utilities must not rewrite raw crawls, source-specific tables, merged station tables, or existing images.

Shared scope readers may receive task keys as either
`country_code/station_type` or the station-acquisition aliases
`country_iso3/facility_type`. They must normalize either complete pair to
`country_code/station_type` internally and must reject incomplete mixed pairs,
blank values, and duplicate country/type keys.

When an explicit regional task matrix includes country/type rows whose reconciled
status is `no_coordinate_source`, a station-location manifest build may record the
missing merged table as a skipped coverage gap rather than an execution failure.
This behavior must require an explicit flag, retain the row in progress/QA counts,
and must not suppress schema, parsing, or write errors for tasks that do have data.
