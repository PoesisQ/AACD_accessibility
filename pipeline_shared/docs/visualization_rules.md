# Visualization Rules

This document defines the canonical plotting and mapping rules for AAACDEIM time-analysis outputs. It is the authoritative visualization standard and should be updated directly when user requirements change.

## Required Outputs

For each completed country and station type, produce:

- `distribution_pdf_curve.png`
- `region_map_mean_drive_time.png`
- `station_count_distribution_<type_lower>.png` at the country `Results_<ISO3>/` level when boundary data exists

Do not generate median or maximum drive-time maps as canonical required outputs. Legacy `region_map_median_drive_time.png` and `region_map_max_drive_time.png` files may remain for compatibility only.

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
- Use `vmin = 0` and a fixed or documented `vmax`, normally a robust percentile such as the 95th percentile.
- Use a colorbar with a pointed upper extension, usually `extend = "max"`.
- Keep the time colorbar compact enough that it does not dominate the figure; prefer a smaller shrink factor than older map versions when readability allows.
- Display regions or countries with no valid successful samples in neutral gray, never as zero.
- Always overlay simulation/final origin points when valid coordinates exist. Points must use the same colormap and normalization as the polygon fill.
- Point size must be fixed and small enough to avoid hiding boundaries; prefer `s = 2` to `s = 4` for regional maps and `s = 2` to `s = 5` for country maps.
- When multiple regional figures are produced for the same region group, keep their map frame proportions broadly consistent so station-count, density, and mean-time maps remain visually comparable.
- Country-level regional mean maps use countries as fill units, but still keep all simulated points at their true coordinates.
- Use a slightly nonlinear, quantile-aware normalization per station type when the successful point distributions differ substantially across station types. Keep the visual direction fixed: green for shorter time, yellow for midrange, red for longer time.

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

Use a documented normalization method such as `log1p`, quantile bins, or robust clipping. Do not let a few extreme values flatten the map.

Country-level station-density maps must calculate area in a projected coordinate system and report the unit as stations per square kilometer or another documented area unit.

For density maps, avoid a generic `0 to 1` colorbar when all countries occupy only a small part of that range. Prefer a clipped real-data range with a documented nonlinear transform such as `PowerNorm` so cross-country differences remain visible.

Station-count and station-density maps should also use a pointed upper colorbar extension so the legend style remains consistent with the time heatmaps.

## Boundaries, Labels, And Regional Overview Maps

Administrative-region-level maps must show internal administrative boundaries and stronger country borders.

Country-level maps must dissolve administrative boundaries to countries before calculating and plotting country-level values.

All multi-country regional maps must label countries with small black text. Prefer compact ISO3 labels when full country names would collide. Use collision-aware placement, small font sizes, and subtle text outlines or offsets so labels do not obscure dense simulated points, administrative boundaries, or country borders.

## Projection, Area, And Scale Bar Rules

Do not calculate length or area directly in unprojected longitude/latitude degrees.

Before plotting any map with a scale bar, transform boundaries, station points, and simulation/final origin points into a documented projected coordinate system or documented local projected method with linear units.

All maps must include a black/white scale bar labeled in kilometers when practical. The scale bar must be based on true projected distance and should use multiple alternating blocks with tick labels such as `0`, `100`, `200`, and `km`.

QA JSON must record:

- source CRS or coordinate assumption
- projected CRS or projection method
- scale bar length in kilometers
- area calculation CRS for density maps
- whether all plotted layers were transformed consistently

## Missing Data

Regions or countries without valid successful route results should be displayed with a neutral missing-data color and included in QA JSON.

Do not silently drop countries unless the source boundary file itself is missing. If a country cannot be plotted due to missing boundary data, record it in visualization QA JSON and delivery warnings.

## File Validation

After generating maps and plots, verify that every required image file exists and is non-empty.

Record created plot filenames in QA JSON. For maps, also record map input files, output files, projection method, area calculation method, color normalization, missing-region counts, station count statistics, drive-time statistics, country-label policy, and non-empty image checks.
