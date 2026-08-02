# European Union station acquisition: current gaps and exclusions

> Region: `EU`  
> Current station universe: 1,001,677 physical stations across 27 countries and 108 country/type tasks  
> Evidence snapshot: 2026-07-30

## Current zero-accepted country/type tasks

`HRV/HYD`, `CYP/CNG`, `CYP/HYD`, `EST/HYD`, `FIN/HYD`, `LTU/HYD`,
`MLT/CNG`, `MLT/HYD`, `PRT/HYD`, `ROU/HYD`, `SVK/HYD`.

## Current unresolved source states

- Austria E-Control remains `AUTH_REJECTED_UNRESOLVED`. The supplied repair
  guide was applied to a bounded, sanitized Referer/auth probe: all four exact
  live variants returned the same HTTP 401, and the later dry recheck confirmed
  unchanged credential/domain evidence with zero requests. No empty official
  Austria output was created. A changed/activated key or provider support is
  required before another live probe.
- Successful-zero, blocked, address-only, license-limited, planned,
  industrial-hydrogen, LPG, aggregate-only, and private/fleet-only sources are
  excluded from positive source cells.
- The Clean Hydrogen public map contributes only stations reported in public
  operation and is not treated as an exhaustive national register.
- The corrected NOBIL credential was successfully used for the current Sweden
  national charging dump. Earlier 401 attempts remain failure evidence and are
  not interpreted as zero stations.

The current merge includes validated Foursquare Iceberg, Overture, OSM, OCM,
NOBIL, and accepted national/operator evidence. North Korea is explicitly
outside the project scope and is not a completion dependency.
