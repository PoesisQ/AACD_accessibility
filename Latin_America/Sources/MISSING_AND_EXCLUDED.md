# Latin America station acquisition: current gaps and exclusions

> Region: `Latin_America`  
> Current station universe: 238,063 physical stations across 33 countries  
> Positive country/type tasks: 60 of 132  
> Evidence snapshot: 2026-07-30

Seventy-two country/type rows currently have no accepted coordinate-bearing
canonical table: 9 EV, 30 CNG, and 33 HYD; the exact task list is recorded in
`Results/station_acquisition_coverage.csv`. A missing canonical table is a data
gap, not evidence that the country has zero facilities.

The current station universe includes the validated historical Foursquare
Iceberg contribution as well as current applicable OSM, OCM, Overture, and
official/operator sources. Foursquare is no longer a missing-credential item.
Open Charge Map is listed only in country/type cells where accepted in-country
OCM provenance survives the current deduplication.

Four Brazil PTR address rows remain unresolved after out-of-country candidates
were rejected; coordinates were not forced into the canonical table.
Successful-zero requests, blocked endpoints, address-only identities,
license/access gaps, planned facilities, incompatible categories, and
private/fleet-only records remain outside positive source cells.

Because the station universe changed after the earlier route delivery, current
Latin America matching, route, analysis, and visual products are stale and must
be recomputed in the deferred route stage.
