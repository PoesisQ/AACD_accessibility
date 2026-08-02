# Sub-Saharan Africa station acquisition: current gaps and exclusions

> Region: `Sub-Saharan`  
> Current station universe: 46,433 physical stations across 49 countries and 196 country/type tasks  
> Evidence snapshot: 2026-07-30  
> Canonical evidence: `Results/stations_standardized_merged.csv`,
> `Results/station_acquisition_coverage.csv`, and
> `Results/source_inventory_audit.csv`

There are **99** country/type tasks with zero accepted merged stations. The
complete machine-readable list is the set of rows with
`valid_station_count=0` in `Results/station_acquisition_coverage.csv`.
Most are CNG/HYD tasks; every country/type remains provisional unless a
validated coordinate-bearing source contributed.

Known zero EV tasks include `AGO/EV`, `BDI/EV`, `COM/EV`, `GMB/EV`,
`LSO/EV`, `STP/EV`, `SYC/EV`, `SOM/EV`, and `SSD/EV`. Zero results from a
specific OCM, OSM, Overture, or Foursquare query do not prove the real-world
absence of facilities.

The Rwanda EVCI plan contributed only named existing public plug-in sites;
planned names and aggregate battery-swap counts are excluded. The Comoros
provider list is a historical baseline; personal contact fields and restricted
raw evidence are excluded from delivery. Industrial hydrogen, LPG,
aggregate-only counts, broad centroids, private/fleet-only facilities, and
unverified address matches are excluded.

The current snapshot includes validated historical Foursquare Iceberg,
Foursquare service, Overture, OSM, OCM, and accepted supplied/official
evidence. The separately downloaded new worldwide Foursquare corpus is
deferred pending explicit country splitting and reconciliation.
