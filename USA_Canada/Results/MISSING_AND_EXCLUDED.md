# Canada station acquisition: current gaps and exclusions

> Region group: `USA_Canada`  
> In-scope country: Canada (`CAN`) only; the United States is explicitly excluded  
> Current station universe: 70,975 physical stations across 4 positive country/type tasks  
> Evidence snapshot: 2026-07-30

All four station types have at least one accepted in-country coordinate source:
PTR 44,058; EV 26,795; CNG 111; HYD 11.

## Current unresolved or excluded evidence

- Fifteen Manitoba/other official address rows remain unresolved after the
  bounded Google Places Text Search retry. Address-only rows are not positive
  coordinate evidence and were not forced into the canonical station table.
- Planned, temporary, candidate, proposed, and non-operational OCM/NLR records
  remain excluded from the operational station universe.
- Eight legacy source rows with material coordinate errors and 58 OSM
  candidates rejected by the acquisition boundary/type gates remain rejection
  evidence, not stations.
- Fifty-one surviving canonical rows use the documented Canadian
  coarse-boundary near-coast exception; every exception is bounded and
  machine-readable.
- The exact 6.406 GB Geofabrik PBF remains immutable on the authorized server
  with its SHA-256 recorded in local source manifests. The four accepted source
  tables and complete run evidence were transferred and hash-verified locally.
- The United States is not read, merged, attributed, routed, analyzed, or
  packaged by this task.

The positive source table includes only providers whose provenance survives in
the current merged Canada table. Successful-zero, rejected, address-only,
missing-credential, and out-of-scope sources remain outside positive cells.
