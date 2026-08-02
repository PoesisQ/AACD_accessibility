# Visualization Rules

This document defines the canonical plotting and mapping rules for AAACDEIM time-analysis outputs. It is the authoritative visualization standard and should be updated directly when user requirements change.

Read `AGENTS.md`, `guidance_index.md`, and the active ExecPlan before changing canonical outputs, rerunning a multi-country figure family, or repackaging delivery visuals.

## Required Outputs

For each completed country and station type, produce:

- `distribution_pdf_curve.png`
- `region_map_mean_drive_time.png`
- `station_count_distribution_<type_lower>.png` at the country `Results_<ISO3>/` level when boundary data exists

Do not generate median or maximum drive-time maps as canonical required outputs. Legacy `region_map_median_drive_time.png` and `region_map_max_drive_time.png` files may remain for compatibility only.

If retained, legacy map files must be listed as non-canonical in the task's plan or delivery inventory. They must not be copied as evidence of a current rerun unless the task explicitly requested them and recorded the statistic and source rows used.

For each region group, generate regional overview maps directly from regional data, not by stitching country PNGs together.

User-facing plot titles should use plain language such as `Administrative Region` rather than raw technical labels such as `ADM1`.

Administrative-region-level regional maps:

- `regional_admin_station_count_<type_lower>.png` for `ptr`, `hyd`, `ev`, and `cng`
- `regional_admin_mean_drive_time_<type_lower>.png` for each station type with completed point-time rows

Country-level regional maps:

- `regional_country_station_count_<type_lower>.png` for `ptr`, `hyd`, `ev`, and `cng`
- `regional_country_station_density_<type_lower>.png` for `ptr`, `hyd`, `ev`, and `cng`
- `regional_country_mean_drive_time_<type_lower>.png` for each station type with completed point-time rows

If a region group is geographically split into far-apart clusters, create separate regional overview maps for the clusters instead of shrinking all countries into one unreadable map.

Station-count and station-density figures should use the same general landscape layout family as the drive-time maps. Avoid overly tall canvases that compress most countries or districts into the upper half of the figure.

Within the region-level delivery bundle, store generated visual outputs under a dedicated subtree such as:

- `AAACDEIM/<REGION_GROUP>/Results/Visuals/Regional/...`
- `AAACDEIM/<REGION_GROUP>/Results/Visuals/Countries/...`

Keep tables and manifests at the `Results/` root whenever practical so the delivery root does not become cluttered with many PNG files.

Use `geospatial_asset_rules.md` for the authoritative location of boundary inputs, station-location tables, pending-geocode exclusions, canonical visuals, legacy visuals, and regional visual inventories.

Station-type coverage shown in map families must agree with the validated
regional source inventory in `source_inventory_rules.md` and the current
delivery manifest. A blank source cell or zero-accepted source attempt is
missing coverage, not evidence for a zero-valued completed map.

## Distribution Curve

The distribution curve should show final driving time.

- x-axis: driving time, normally in minutes
- y-axis: probability density
- include title, axis labels, and unit
- exclude missing or failed route rows from density estimation and report the failure count in summary or QA output

## Mean Drive-Time Maps

Current drive-time maps use only the mean statistic.

Required rules:

- Use `RdYlGn_r` or an equivalent red-yellow-green scale where green means shorter time and red means longer time.
- Do not force `vmin = 0` when the observed travel-time distribution is far from zero. Prefer a documented robust lower and upper clip, such as the 2nd and 97th percentiles of the successful-point distribution for that figure.
- Use a colorbar with a pointed upper extension, usually `extend = "max"`.
- Keep the time colorbar compact enough that it does not dominate the figure; prefer a smaller shrink factor than older map versions when readability allows.
- Display regions or countries with no valid successful samples in neutral gray, never as zero.
- Always overlay simulation/final origin points when valid coordinates exist. Points must use the same colormap and normalization as the polygon fill.
- Point size must be fixed and small enough to avoid hiding boundaries; prefer `s = 2` to `s = 4` for regional maps and `s = 2` to `s = 5` for country maps.
- When multiple regional figures are produced for the same region group, keep their map frame proportions broadly consistent so station-count, density, and mean-time maps remain visually comparable.
- Country-level regional mean maps use countries as fill units, but still keep all simulated points at their true coordinates.
- Use a slightly nonlinear, quantile-aware normalization per figure so red, yellow, and green remain visually informative across different station-type distributions. Keep the visual direction fixed: green for shorter time, yellow for midrange, red for longer time.

## Station Count Maps

Station-count maps must be generated separately for each station type. Do not treat a 2 by 2 combined overview as the canonical required country map.

Fixed type colors:

- `PTR`: petroleum / fuel stations, red
- `HYD`: hydrogen stations, blue
- `EV`: public charging stations, green
- `CNG`: compressed natural gas stations, yellow

For station-count maps, higher counts should be darker and more opaque; lower counts should be lighter and more transparent. If the plotting library makes this difficult, use a custom single-type colormap plus an alpha mapping so high values remain visually clear.

Zero values and missing values must be distinct:

- zero: a visible low-end color from the station-type color ramp
- missing: neutral gray

A country-level station-count map is canonical only when that country/type pair
appears in the current completed delivery manifest or has another explicit
validated coordinate-bearing station scope. Do not generate or copy a
zero-valued country map merely because another station type is completed for
that country. When an earlier broad plotting pass created maps for absent
country/type pairs, move them to an explicit recoverable `Legacy` inventory and
exclude them from canonical structured browsing copies.

Use a documented normalization method such as `log1p`, quantile bins, or robust clipping. Do not let a few extreme values flatten the map.

Country-level station-density maps must calculate area in a projected coordinate system and report the unit as stations per square kilometer or another documented area unit.

For density maps, avoid a generic `0 to 1` colorbar when all countries occupy only a small part of that range. Prefer a clipped real-data range with a documented nonlinear transform such as `PowerNorm` so cross-country differences remain visible.

For density maps, prefer a robust positive-data range such as the 10th to 95th percentile of non-zero densities rather than a broad `0 to 1` scale. Zero-valued units may still be drawn with a distinct low-end style outside the positive normalization range.

Station-count and station-density maps should also use a pointed upper colorbar extension so the legend style remains consistent with the time heatmaps.

## Boundaries, Labels, And Regional Overview Maps

Administrative-region-level maps must show internal administrative boundaries and stronger country borders.

Country-level maps must dissolve administrative boundaries to countries before calculating and plotting country-level values.

All multi-country regional maps must label countries with small black text. Prefer compact ISO3 labels when full country names would collide. Use collision-aware placement, small font sizes, and subtle text outlines or offsets so labels do not obscure dense simulated points, administrative boundaries, or country borders.

## Projection, Area, And Scale Bar Rules

Do not calculate length or area directly in unprojected longitude/latitude degrees.

Before plotting any map with a scale bar, transform boundaries, station points, and simulation/final origin points into a documented projected coordinate system or documented local projected method with linear units.

Do not force a geographically wide country into one local UTM zone. A compact
country whose longitude span fits the documented local threshold may use its
central UTM zone; a wider country must use a documented regional/global metric
projection suitable for the extent, such as EPSG:8857 for visualization. Repair
or reject invalid projected geometry before dissolving ADM1 features into a
country outline, and record the selected rule in QA.

All maps must include a black/white scale bar labeled in kilometers when practical. The scale bar must be based on true projected distance and should use multiple alternating blocks with tick labels such as `0`, `100`, `200`, and `km`.

QA JSON must record:

- source CRS or coordinate assumption
- projected CRS or projection method
- scale bar length in kilometers
- area calculation CRS for density maps
- whether all plotted layers were transformed consistently

Regional plotting should reuse country-level station-to-region assignments and
cache repeated projection/dissolve results within the run. Do not rematch the
same regional station table to the same ADM1 geometries or reproject/dissolve
the same boundary collection independently for every figure family. Long
geometry assignment and projection phases must emit progress phase heartbeats.

## Missing Data

Regions or countries without valid successful route results should be displayed with a neutral missing-data color and included in QA JSON.

An all-failed route task is still a completed, auditable route outcome. Stage 4
must not crash merely because the successful-time set is empty, contains one
value, or has zero variance. For zero successes, write the required distribution
figure with an explicit no-success annotation, retain the final-failure count,
and render the mean map with every Administrative Region in neutral missing-data
gray and no misleading numeric colorbar. For one or constant successful value,
use a point/line fallback rather than an invalid kernel-density estimate. QA
must record the successful-point count and the fallback normalization/plot mode.

Do not silently drop countries unless the source boundary file itself is missing. If a country cannot be plotted due to missing boundary data, record it in visualization QA JSON and delivery warnings.

Record the selected ADM0/ADM1 paths and any missing-boundary exception in the regional geospatial asset inventory. A country with valid station locations but no usable boundary is a map-data exception, not evidence that its station table is empty.

## File Validation

After generating maps and plots, verify that every required image file exists and is non-empty.

Record created plot filenames in QA JSON. For maps, also record map input files, output files, projection method, area calculation method, color normalization, missing-region counts, station count statistics, drive-time statistics, country-label policy, and non-empty image checks.

When a rerun changes final origin containment, source analysis tables, color normalization, or figure dimensions, update the active ExecPlan with the before/after reason and regenerate the delivery inventory so stale images cannot be mistaken for current outputs.

Canonical batch visualization requires the documented PNG files. PDF copies
are optional and must be rendered only when a task or delivery explicitly asks
for them. Do not generate vector PDF duplicates by default during a
multi-country rerun: complex administrative polygons and point overlays can
produce individual files above 100 MiB and consume most of the batch runtime
without adding a required delivery artifact. Existing PDF files may remain as
legacy outputs, but current QA and delivery freshness must be based on the
canonical PNG files.

Regional station-to-ADM1 aggregation should first reuse unambiguous existing
ADM1 codes and names, including ISO subdivision aliases exposed by the selected
boundary. Resolve only unlabeled or unrecognized coordinates through a
vectorized spatial index; preserve and report nearest-polygon fallback counts.
Do not perform a Python point-by-polygon loop over a multi-country station
table. Very high-resolution boundaries may be topology-preservingly simplified
in memory at a documented tolerance appropriate to the rendered pixel scale
for visualization and visualization-only station counts. Never overwrite the
raw boundary, never use the simplified geometry for canonical origin
containment, and record the tolerance in visualization QA.

Stage 4 origin-to-ADM1 assignment likewise must query the unsimplified selected
boundary through a vectorized spatial index and record any nearest fallback.
Its mean-map renderer may use a separate in-memory generalized copy of that
same boundary. Keep the assignment geometry and plotting geometry distinct in
code and QA so cartographic optimization cannot change regional statistics.
