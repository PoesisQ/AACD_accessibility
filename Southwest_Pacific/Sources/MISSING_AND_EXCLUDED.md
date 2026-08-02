# Southwest Pacific station acquisition: current gaps and exclusions

> Region: `Southwest_Pacific`  
> Current station universe: 45,036 physical stations across 14 countries and 56 country/type tasks  
> Evidence snapshot: 2026-07-30  
> Canonical evidence: `Results/stations_standardized_merged.csv`,
> `Results/station_acquisition_coverage.csv`, and
> `Results/source_inventory_audit.csv`

## Current zero-accepted country/type tasks

`FJI/EV`, `FJI/CNG`, `FJI/HYD`, `KIR/EV`, `KIR/CNG`, `KIR/HYD`,
`MHL/CNG`, `MHL/HYD`, `FSM/EV`, `FSM/CNG`, `FSM/HYD`, `NRU/EV`,
`NRU/CNG`, `NRU/HYD`, `NZL/CNG`, `PLW/EV`, `PLW/CNG`, `PLW/HYD`,
`PNG/EV`, `PNG/CNG`, `PNG/HYD`, `WSM/CNG`, `WSM/HYD`, `SLB/EV`,
`SLB/CNG`, `SLB/HYD`, `TON/EV`, `TON/CNG`, `TON/HYD`, `TUV/EV`,
`TUV/CNG`, `TUV/HYD`, `VUT/EV`, `VUT/CNG`, `VUT/HYD`.

## Unresolved or access-limited sources

- Victoria Servo Saver has not answered the access request.
- NSW FuelCheck live API credentials, optional EVRoam subscription access, and
  some Micronesian catalogue licensing remain external dependencies. Public
  historical/supplied baselines were used where lawful and traceable.
- Address-only residuals and weak geocoder candidates remain excluded; broad
  locality, corporate-office, school/church, road-centre, marina, marine,
  planned, decommissioned, and private/fleet-only records are not promoted.
- Older lawful NT, NSW, operator, and island lists remain provisional with
  source vintage preserved until newer validated evidence supersedes them.

## Resolved since the previous note

The current merge contains the validated historical Foursquare Iceberg
evidence plus Overture, OSM, OCM, and accepted official/operator sources.
Earlier statements that Foursquare bulk was unavailable are superseded.

The separately downloaded new worldwide Foursquare corpus is deferred and is
not silently included in this snapshot.
