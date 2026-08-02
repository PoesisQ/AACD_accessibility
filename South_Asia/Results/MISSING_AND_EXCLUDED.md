# South Asia station acquisition: current gaps and exclusions

> Region: `South_Asia`  
> Current station universe: 102,021 physical stations across 8 countries and 32 country/type tasks  
> Evidence snapshot: 2026-07-30  
> Canonical evidence: `Results/stations_standardized_merged.csv`,
> `Results/station_acquisition_coverage.csv`, and
> `Results/source_inventory_audit.csv`

A blank positive-source cell or a zero task below means that no accepted,
in-country, coordinate-bearing row survived the current merge. It does not
prove that the country has no such facilities.

## Current zero-accepted country/type tasks

`AFG/HYD`, `BGD/HYD`, `BTN/CNG`, `BTN/HYD`, `MDV/CNG`, `MDV/HYD`,
`NPL/CNG`, `NPL/HYD`, `PAK/HYD`, `LKA/CNG`, `LKA/HYD`.

## Unresolved or access-blocked sources

- Pakistan OGRA fuel/CNG workbooks and several Indian official locator
  endpoints remain blocked or do not expose a reproducible lawful bulk export.
- Address-only official identities that did not pass the current Places match
  gate remain in source-specific residual tables. They are not promoted by
  locality centroids or weak name matches.
- Planned Nepal EVCS phases, industrial hydrogen/ammonia projects, LPG dealers,
  private/fleet-only chargers, cancelled records, and aggregate-only counts are
  excluded from the road-station universe.
- Older lawful station-level lists remain provisional baselines with their
  source vintage preserved; they are not described as current or exhaustive.

## Resolved since the previous note

The current merge includes validated Foursquare Open Source Places, Overture,
OSM, OCM, and accepted official/operator evidence. Earlier statements that
Iceberg or Overture were wholly unavailable are historical and are superseded
by the current manifests and source-contribution audit.

The separately downloaded new worldwide Foursquare corpus is outside this
snapshot and is intentionally deferred until the user authorizes country-level
splitting and reconciliation.
