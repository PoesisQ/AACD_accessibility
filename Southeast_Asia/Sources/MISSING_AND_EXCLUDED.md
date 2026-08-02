# Southeast Asia station acquisition: current gaps and exclusions

> Region: `Southeast_Asia`  
> Current station universe: 144,125 physical stations across 11 countries and 44 country/type tasks  
> Evidence snapshot: 2026-07-30  
> Canonical evidence: `Results/stations_standardized_merged.csv`,
> `Results/station_acquisition_coverage.csv`, and
> `Results/source_inventory_audit.csv`

A zero below means no accepted coordinate-bearing station survived the current
merge; it is not evidence that the facility class is absent in the country.

## Current zero-accepted country/type tasks

`BRN/CNG`, `BRN/HYD`, `KHM/HYD`, `IDN/HYD`, `LAO/CNG`, `LAO/HYD`,
`MYS/HYD`, `MMR/HYD`, `PHL/CNG`, `PHL/HYD`, `SGP/HYD`, `THA/HYD`,
`TLS/EV`, `TLS/CNG`, `TLS/HYD`, `VNM/HYD`.

## Unresolved or access-blocked sources

- Myanmar DENKO, Philippine DOE attachments/EV portal, Thailand DOEB, PVOIL,
  and VinFast/V-GREEN still have access, TLS, protection, or stable-export
  limitations. These states are not converted into zero-facility claims.
- Remaining address-only ANP, BSM, Max Energy, Cambodia operator, Petrolimex,
  and other source-specific rows stay in residual evidence unless they pass
  station semantics, trusted-address, ADM0, and coordinate QA.
- Planned/proposed MEVnet rows, aggregate port counts, private/fleet-only
  chargers, corporate offices, and broad locality centroids are excluded.
- Timor-Leste ANP and other older station-level lists are retained as
  stale/provisional baselines with source vintage, not represented as current
  exhaustive registers.

## Resolved since the previous note

Foursquare Open Source Places and the bounded regional Overture acquisition now
have accepted/explicit-zero manifests and are present in the current
reconciliation. The earlier wholesale Iceberg/Overture block statements are
superseded.

The new worldwide Foursquare corpus being downloaded separately is not part of
this snapshot and must be merged only after explicit country splitting and QA.
