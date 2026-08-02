# Station-Location Source Inventory Rules

This document is the canonical authority for the human-readable station-location
source tables, their evidence semantics, global/regional synchronization, and
delivery packaging. Read `AGENTS.md` and `guidance_index.md` first.

## Inventory Hierarchy

The repository-wide master country table is:

    AAACDEIM/全球分区国家清单_整合版.md

Every region group that has entered station acquisition must also have one
region-specific source table:

    AAACDEIM/<REGION_GROUP>/Sources/位置信息及来源.md

An existing region may retain a documented legacy filename for compatibility.
Latin America currently uses:

    AAACDEIM/Latin_America/Sources/位置信息及来源1.md

The regional table is the detailed, evidence-backed authority for that region.
The global master is a roll-up index. Never populate the global master first and
then treat it as evidence for a regional table.

Each table has one row per country and one source cell for each station type:

- `PTR`: petroleum / gasoline stations
- `EV`: electric vehicle charging stations
- `CNG`: compressed natural gas stations
- `HYD`: hydrogen stations

The global master may retain the Chinese column order `电、油、气、氢`; regional
tables should use explicit type labels such as `PTR、EV、CNG、HYD`. Synchronization
must map the types by meaning, not by column position.

## Positive-Evidence Rule

A source URL may be written into a country/type cell only when all of the
following are true:

1. the source was actually acquired, not merely researched or listed as a
   candidate;
2. immutable raw or supplied-file evidence and a source manifest exist;
3. at least one physical-station row from that source has a valid coordinate;
4. the coordinate passed the applicable country plausibility or preferred ADM0
   containment check;
5. the source row survived source standardization and reconciliation into the
   current canonical merged station table;
6. the merged row remains traceable through `source_name` and/or
   `source_station_table`.

Successful authentication, HTTP 200, raw records, address-only rows, connector
rows, or a provider's claim of coverage are not sufficient by themselves.

Evaluate contribution separately for every country/type. A provider may support
`PTR` but not `CNG` even when both rows describe the same business. Station-type
attribution requires explicit source fields or a documented classification
rule. Do not inherit a source into another type through identity deduplication
alone.

Do not write these states into a positive source cell:

- `credential_missing`
- `authentication_failed`
- `permission_or_license_blocked`
- `endpoint_inaccessible`
- `candidate_only`
- `request_not_attempted`
- `request_succeeded_zero_raw`
- `raw_rows_but_zero_accepted_coordinates`
- `accepted_then_removed_from_current_merge`

Record them in acquisition QA, the regional geospatial/source audit, and the
current `MISSING_AND_EXCLUDED.md`. A blank source cell means “no currently
validated coordinate-bearing contributor”; it does not prove that the country
has zero facilities.

Geocoders normally enrich coordinates for an original station directory or
registry. Do not list Google Geocoding or another geocoder as the station source
unless it independently supplied the facility identity. Keep the original
directory/provider URL in the table and record geocoding provenance in machine
audits.

An address-only registry becomes a positive location contributor only after its
rows are successfully geocoded, pass ADM0 validation, and survive the current
merge. Acquisition QA should retain both the initial zero-coordinate/address-only
count and the final accepted merged contribution so “download succeeded but had
no native coordinates” is not confused with “source failed” or “source never
contributed.”

Regional provider maps may declare `non_station_coordinate_enrichers`. Every
machine-generated positive source table, source-inventory audit, and
post-deduplication contribution report must apply that exclusion list before
mapping `source_name` tokens to provider URLs. The merged station row retains
the enrichment token for technical traceability, but the positive human source
cell and station-source counts attribute the station to the upstream directory
or operator. An unmapped token that is not explicitly declared as an enricher
remains a hard failure.

Google Places Text Search may be used as a coordinate-enrichment service for a
vetted official or operator address table. Preserve the original provider URL
and `source_name`; store the Google place ID, returned types, business status,
match scores, and whether the match was a station-identity match or
trusted-source address resolution. A returned road, locality, school, or
similarly broad feature is not automatically acceptable. Trusted-source address
resolution is allowed only when the upstream row already establishes station
identity and status, the returned feature resolves the named site/address inside
ADM0, and QA does not present Google as an independent station source.
An expected station category plus country containment is not enough for a broad
or ambiguous address. When the source names a locality, island, street, terminal,
or other distinctive host, carry that evidence as curated required-place tokens
and require the returned name/address to contain it. Preserve temporary-closure
status and source vintage; do not relabel a stale or temporarily closed result as
currently open.

## Older-but-Usable Source Rule

Age by itself is not a reason to discard a station-location source. When the
newest obtainable lawful file is older than the run date but still contains
station-level identities and usable coordinates or geocodable addresses:

1. acquire and preserve it as an immutable raw input;
2. record its source vintage, retrieval time, and a `stale`/`provisional`
   limitation in manifests and QA;
3. standardize and reconcile its valid rows into the working station universe;
4. do not call the resulting universe current, complete, or exhaustive; and
5. replace or enrich it when a newer validated source becomes available.

Supersession is evidence-based, not a blind overwrite. A newer snapshot wins
for matching station attributes and explicit operational status, but unmatched
older stations remain provisional unless closure, decommissioning, category
incompatibility, duplication, or another documented exclusion is established.
Stale address-only sources still must pass geocoding and the positive-evidence
gate before their URL enters a positive source table. License-blocked,
aggregate-only, or known-closed records are not made usable by this rule.

An official or current dataset may mix operational and future facilities. Inspect
status, commissioning, and type fields before promotion. Planned, proposed,
upcoming, inactive, or explicitly non-operational rows belong in exclusion QA
unless the task is a documented future-network scenario; the authority of the
publisher does not override the operational-state filter.

Address-only pending tables are source-specific evidence until a reconciliation
step explicitly aggregates them. A sequential single-source rerun must not
silently overwrite a shared country/type pending file or leave an older shared
pending file looking current when the latest source result has zero pending
rows. Paid lookup manifests must name immutable source-run pending files (or a
manifest-validated aggregate) rather than selecting a generic shared pending
file by filename alone.

Primary registers and optional enrichment pages must have separate failure
semantics. If a primary coordinate/address register is valid but a
supplemental per-record address or status page is blocked, record the
supplemental failure in raw/QA evidence and continue with the primary records.
Only the affected unresolved records remain provisional; the optional fetch
must not convert the entire primary-source attempt into a failure.

## Required Large-Source Baseline

For every regional station-acquisition stage beginning with
`Southwest_Pacific` and for every region processed or materially rerun after
this policy was adopted, build an explicit open-POI baseline matrix before
regional closure. The default matrix is:

- OpenStreetMap/Geofabrik for explicit `PTR`, `EV`, `CNG`, and `HYD` tags;
- Open Charge Map for `EV`;
- Foursquare OS Places/Iceberg for `PTR` and `EV`;
- Overture Places for `PTR` and `EV`; and
- every applicable official, regulator, operator, or supplied source named by
  the regional guide.

Future regions inherit this matrix automatically; do not wait for the user to
repeat the source list. Add their exact country/type/source rows to the
repository-wide open-POI scope manifest before acquisition. A prior
hash-verified source manifest on the same intended snapshot/release may satisfy
the row without a duplicate request. Missing credentials, denied entitlement,
technical timeout, absent current extract, and successful zero accepted rows
must remain distinct readiness states. This baseline is a required attempt and
provenance policy, not permission to place every provider URL into positive
source cells.

## Credential and Required-Source Gate

Before a regional acquisition run, build an on-disk source readiness matrix from
the regional guides and configured adapters. For every expected source, record:

- region, country/type scope, and source ID;
- credential or permission requirement;
- private configuration location by alias or section, never the secret value;
- readiness state: `ready`, `missing`, `denied`, `license_blocked`,
  `endpoint_blocked`, or `not_applicable`;
- probe status and latest successful source-manifest path;
- accepted-coordinate count and current reconciliation status.

After every reconciliation that changes the merged station universe, refresh
the readiness matrix from the current post-dedup source-contribution audit.
Every positive source token must become `completed_positive` with its current
country/type scope and accepted provenance count. Preserve prior non-positive
credential, permission, license, endpoint, technical, and successful-zero rows
instead of dropping them. A source that was previously `denied`,
`endpoint_blocked`, or `not_started` must not retain that stale state after
accepted current provenance exists. Conversely, provider-map membership alone
does not make a source positive.

Coverage discovery must match exact configured `source_id`, country, and
station type values in source manifests. Do not infer that a source is missing
because a run directory omits the provider name or because an abbreviation glob
does not match the canonical output filename. Before any live recovery, resolve
the writer's exact target filenames and include existing row counts, hashes, and
manifest paths in the readiness evidence.
An attempted task that returned zero accepted rows still requires an explicit
source manifest and belongs in the readiness matrix as
`request_succeeded_zero_raw` or
`raw_rows_but_zero_accepted_coordinates`, as applicable. Absence of both a
positive table and a manifest is `request_not_attempted` or an unresolved gap,
not zero-result evidence. A historical zero manifest may be reconstructed only
from retained, hash-verified raw evidence and a reproducible parser/count audit.

If a known material source is omitted because the user did not provide, or the
pipeline did not locate, its required API credential, the acquisition stage must
not silently declare the station universe exhaustive or current. Mark the
affected country/type and downstream delivery as provisional until the source is
successfully attempted or explicitly excluded with a documented reason.

A later credential must trigger a source-only recovery plan: acquire the missing
source, reconcile station tables, update the regional source inventory, refresh
the global roll-up, invalidate stale matching/routes whose station hashes
changed, and rebuild the affected delivery. Do not require the user to remember
which source was previously omitted.

## Regional Table Maintenance

The regional table must be UTF-8 Markdown and contain:

- a title and region group;
- the exact country count and ISO3 scope;
- an evidence statement explaining the positive-evidence rule;
- the current merged-station evidence path;
- an update date;
- one country row with English name, Chinese name, ISO3, and four station-type
  cells;
- Markdown links with stable human-readable provider labels.

Maintain a provider mapping JSON that connects each display label and URL to
the normalized `source_name` token or tokens used in merged station tables.
This prevents a plausible-looking URL from being added without machine evidence.

Update and revalidate the regional table after:

- any new source acquisition or credential recovery;
- station-source standardization or reconciliation;
- geocoding that promotes address-only records;
- a source removal, license decision, or coordinate rejection;
- a station-universe rerun that changes canonical source provenance;
- any final delivery rebuild.

Do not update cells manually from web research alone. A source can remain
documented in a crawling guide without appearing in the positive source table.

## Global Master Synchronization

After the regional table passes source-provenance validation:

1. find the matching region section in `全球分区国家清单_整合版.md`;
2. require identical country/ISO3 scope, except when an explicit
   `allow-global-subset` mode is backed by the configured on-disk country
   scope; in that mode the regional scope must be a non-empty subset and all
   unconfigured global rows must remain unchanged;
3. map regional `EV/PTR/CNG/HYD` cells to global `电/油/气/氢`;
4. copy only the validated non-empty cells and clear cells whose earlier source
   no longer contributes accepted canonical rows;
5. require exact provider-label and URL equality between the two tables;
6. record the validation QA path in the active ExecPlan and final report.

Unworked regions remain blank. Do not fill the global master with candidate
URLs merely to make coverage look complete.

Regional/global inventory validators must recognize both the legacy global
header `建议 ISO3` and the canonical header `ISO3` as the same ISO3 key. This
presentation compatibility must not weaken the required seven-column shape,
country count, ISO3 scope, cell equality, provider mapping, or
positive-provenance gates.

Validators must also resolve PTR/EV/CNG/HYD columns from the actual Markdown
header. They must support the legacy global labels `油/电/气/氢` and canonical
station-type-labelled columns without assuming one fixed column order.
The global synchronization writer is subject to the same rule: it must map
cells by the regional and global headers, not assume that every global section
still uses the legacy EV/PTR order.

When a command accepts `--region-group`, all omitted regional input/output
paths must be derived from that selected region. A validator may retain a
legacy basename for an explicitly documented region, but it must never combine
the requested region/global heading with another region's hard-coded default
table, provider map, or station CSV. Record resolved input paths in progress
and QA before validation starts.

## Machine Audit

Each completed region must produce:

    AAACDEIM/<REGION_GROUP>/Results/source_inventory_audit.csv
    AAACDEIM/<REGION_GROUP>/Results/source_inventory_validation.progress.json
    AAACDEIM/<REGION_GROUP>/Results/source_inventory_validation.qa.json

The audit must contain at least:

- `region_group`
- `country_code`
- `station_type`
- `provider_label`
- `provider_url`
- `source_name_tokens`
- `accepted_station_rows`
- `evidence_status`
- `regional_table_path`
- `global_master_path`
- `global_master_cell_match`
- `package_member_path`
- `package_table_match`

Validation must fail when a listed link has zero accepted rows, an accepted
source token is missing from the table, regional/global cells differ, a table
has duplicate/missing ISO3 rows, a source URL contains a secret-like query
parameter, or the delivered table differs from the current regional file.

## Post-Dedup Source Contribution Audit

After every regional reconciliation that changes the canonical merged station
universe, calculate source contribution from the current
`Results/stations_standardized_merged.csv`. Write:

    Results/station_source_contribution_counts.csv
    Results/station_source_overlap_combinations.csv
    Results/station_source_contribution_audit.progress.json
    Results/station_source_contribution_audit.qa.json
    Sources/站点来源贡献统计.md

The audit is grouped by country, station type, and normalized non-geocoder
`source_name`. It must report:

- the final physical-station denominator for the country/type;
- inclusive contribution, where a merged station is counted for every retained
  source token;
- exclusive contribution, where the station retains exactly one non-geocoder
  source token;
- shared contribution, equal to inclusive minus exclusive; and
- exact source-combination counts whose sum reconciles to the physical-station
  denominator.

Inclusive counts are intentionally non-additive. Never sum them and describe the
result as a physical-station count. Coordinate enrichers listed in the provider
map, such as Google Places Text Search or Google Geocoding, are excluded from
station-identity contribution and remain auditable through machine provenance.
The Markdown report must show every country/type with more than one contributing
source and link to the two machine-readable tables. Regenerate the audit after a
new source, credential recovery, geocoding promotion, deduplication change, or
regional merged-table rebuild.

In addition, maintain a mutually exclusive priority-attribution table:

    Results/station_source_priority_attribution_counts.csv

Assign every physical station to exactly one retained station-identity source
using `osm_geofabrik`, then `openchargemap`, then `fsq_os_iceberg`, then
`overture_places`, followed by stable lexical order for remaining sources.
Provider-map coordinate enrichers are never owners. Assigned counts must sum
exactly to each country/type denominator. This unique-owner statistic
complements rather than replaces inclusive and overlap reports, and it is a
required member of station-acquisition delivery folders.

## Delivery Packaging

The default final handoff is a normal, browseable directory, not a compressed
archive:

    AAACDEIM/<REGION_GROUP>/Delivery/<delivery_name>/

Create ZIP/7z/tar output only when the user explicitly requests compression.
The user may compress the validated directory later. Do not make an archive the
only current handoff because it prevents quick inspection and selective use.

Every region-level final delivery directory must include the current regional
table at:

    Sources/<regional-source-table-basename>.md

Also include:

- `Sources/全球分区国家清单_整合版.md`, as the synchronized global snapshot;
- the current source-readiness matrix;
- the provider-label/token mapping used by source-inventory validation.

It must also include, under `Results/`:

- `source_inventory_audit.csv`
- `station_source_contribution_counts.csv`
- `station_source_overlap_combinations.csv`
- `station_source_priority_attribution_counts.csv`
- `MISSING_AND_EXCLUDED.md`
- `results_source_audit.csv`
- `results_delivery_manifest.csv`

Packaging order:

1. validate source provenance and global synchronization, then refresh the
   `Results/MISSING_AND_EXCLUDED.md` compatibility copy byte-for-byte from the
   current canonical `Sources/MISSING_AND_EXCLUDED.md`; a missing or stale
   Results copy must not block delivery when the canonical Sources note is
   present, but replacement requires the delivery's explicit overwrite mode;
2. validate current results and source freshness;
3. build a staging delivery directory from an explicit inventory and atomically
   promote it; retain an older delivery directory as a recoverable backup when
   `--overwrite` is explicitly used;
4. compare the delivered source-table bytes or SHA-256 with the current regional
   table;
5. re-read and SHA-256-check every delivered file, then run forbidden-file and
   secret-pattern scans;
6. write package QA only after all checks pass.

If compression was explicitly requested, run archive member-count, byte/hash,
secret, forbidden-file, and CRC checks in addition to the folder checks.

Package QA must record:

- regional source-table repository and delivery paths;
- regional source-table SHA-256;
- regional country count;
- validated source-link and positive-cell counts;
- source-inventory QA and audit paths;
- global-master match status;
- delivery mode (`folder` by default, `archive` only when requested);
- delivered source-table byte/hash match status;
- delivery file count, inventory SHA-256, per-file hash mismatch count,
  forbidden-file count, and secret-scan hit count;
- for an explicitly requested archive only: archive member count, archive
  SHA-256, and CRC error count.

Hard-coded expectations such as “every country must cite one provider” are
forbidden. Expected link counts must come from the current validated source
inventory QA. Zero-result countries remain blank and explicit in
`MISSING_AND_EXCLUDED.md`.
