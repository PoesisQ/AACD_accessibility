# AAACDEIM Pipeline Workflow

This document defines the detailed per-country, per-station-type workflow. `AGENTS.md` contains the short long-term rules; this file contains the operational details.

Read `AGENTS.md`, then `guidance_index.md`, before using this workflow. For any task that meets the ExecPlan threshold, create or update the active plan under `.agent/plans/` before starting a stage.

Use repository-relative paths with forward slashes. In code, use `pathlib.Path`.

Canonical task directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/

`<REGION_GROUP>` is the regional grouping folder that contains the country folder. The user or task ExecPlan must specify it at the start of a run.

Allowed `<REGION_GROUP>` folder names are:

- `Southwest_Pacific`
- `Korea_Japan`
- `Southeast_Asia`
- `South_Asia`
- `Sub-Saharan`
- `MiddleEast_NorthAfrica`
- `Latin_America`
- `Non_EU_European_countries`
- `USSR_Mongolia`
- `EU`
- `USA_Canada`

At the start of each task, the user or the task ExecPlan must specify which `<REGION_GROUP>` contains the target countries. Do not guess the group silently when it affects file paths.

`<ISO3>` is preferably an ISO 3166-1 alpha-3 country code such as `USA`, `JPN`, or `KOR`.

`<TYPE>` is one of:

- `PTR`: petroleum / gasoline stations
- `EV`: electric vehicle charging stations
- `CNG`: compressed natural gas stations
- `HYD`: hydrogen stations

## Planning, Scope, and Documentation Gate

An active ExecPlan is required for multi-file, multi-country, cross-stage, paid or rate-limited, long-running, shared-code, schema, delivery, visualization, or substantive rerun work. The plan must identify the exact region group, ISO3/type or task-key scope, input manifests, output roots, source boundaries, route provider, and validation commands.

Before each stage, record the intended target set from an on-disk manifest or explicit ISO3/type list. A subset rerun must not infer its scope from chat history or accidentally rebuild the whole region.

Update the active plan when any of these change: task scope, source table, station count, shared simulated-point set, boundary source, route provider/key pool, output scenario, rerun reason, or validation result. At closure, record the final manifests, QA files, unresolved exclusions, and whether any legacy artifacts remain on disk.

If the user explicitly removes a country after probes have run, preserve the
immutable attempts but update the active ExecPlan and every machine-derived
scope. Excluded countries must not enter canonical reconciliation,
source-completion claims, unique attribution, matching, route queues, analysis,
or delivery merely because their folders exist.

## Stage 0: Station Location Standardization

New raw provider artifacts are stored under the source acquisition run, normally
`<REGION_GROUP>/StationAcquisition/runs/<RUN_ID>/.../raw/`; legacy raw files
already under a station-type directory remain in place and are recorded rather
than moved. A raw snapshot writer must resolve and validate its exact output
path before the first request and reject new downloads outside that run-local
`raw/` directory. Preserve an accidentally misplaced but hash-verified immutable
raw artifact in place and record the exception; cleanup must not move or refetch
it merely to improve layout. An existing `.part` checkpoint at a canonical raw
path is also protected: a separate incoming complete snapshot uses a
transfer-versioned path, and imported generated provenance is remapped only
after the incoming size and hash validate.

When a resumable public-source download raises at the response boundary, do
not assume the remaining `.part` is incomplete and do not restart it blindly.
Compare its byte length with the publisher's current `Content-Length`, validate
the expected file signature, and use a publisher checksum such as Geofabrik's
sidecar MD5 when available. A checkpoint matching all three may be promoted by
a recovery run without redownload, with the checksum URL/value and recovery
method recorded in metadata. A mismatch remains protected failure evidence.
Per-country exception records must include the exception class and `repr` when
`str(exception)` is empty; blank failure reasons are not adequate QA.

A transport inventory for a mutable publisher URL such as `*-latest.osm.pbf`
pins the exact byte length and checksum observed by the acquisition run. Before
writing or resuming a direct-from-publisher recovery, compare the response's
`Content-Length` or `Content-Range` total with that pinned length. If it
differs, stop before writing response bytes: the publisher has advanced to a
new snapshot, so it cannot reproduce the older manifest. Preserve any already
completed newer response at a versioned diagnostic path, then either transfer
the pinned raw from the acquisition host or run a new immutable acquisition
with a new run ID and current publisher checksum. Exact `--source-path` filters
may limit a recovery run to inventory-declared raw members; unknown or duplicate
paths are hard failures.

Before network acquisition or declaring Stage 0 scope complete, load
`source_inventory_rules.md` and materialize a source-readiness matrix from the
regional crawling guides and adapter configuration. The matrix must distinguish
configured/ready credentials from missing, denied, license-blocked,
endpoint-blocked, and not-applicable sources. A source named in the guide must
not disappear merely because its API key was not provided or was stored under
an unrecognized label. If a material source has not been attempted, mark the
affected station universe provisional rather than treating the source as zero.
Private Markdown credential files must be parsed by provider-labelled sections
or keys, never by a fixed line number. Normalize BOM, wrapper punctuation,
full-width delimiters, and invisible formatting characters; fail closed on
multiple different valid candidates. Logs and QA may record only safe metadata
such as value length, format validation, alias, and a short SHA-256
fingerprint. When an API also binds a registered domain or Referer, test only
the registered values with a bounded, dry-run-preflighted matrix, do not add
unrequested headers, and preserve 401/403 as authentication evidence rather
than zero-facility evidence.
For `Southwest_Pacific` and every later or materially rerun regional
acquisition, expand the exact country/type task scope with the required
large-source baseline defined in `source_inventory_rules.md` (OSM, OCM,
Foursquare OS/Iceberg, Overture, plus guided official/supplied sources).
Resolve already completed rows from exact manifests and pinned releases rather
than issuing duplicate requests.

Determine whether a configured source has already run by reading source
manifests and matching the exact configured `source_id`, country, and station
type. Run-directory names, provider abbreviations, and loose filename globs are
not authoritative coverage evidence. Before a source-only rerun, derive every
generated target path using the same naming function as the writer, then record
its existence, row count, hash, and authoritative source-manifest path. A
preflight that fails to recognize an existing target must block the live rerun;
do not rely on the final overwrite guard as the first discovery of prior data.
Every successfully attempted source/country/type task must write a source
manifest, including a successful task with zero parsed or zero accepted rows.
Use an explicit zero-result status and preserved raw/hash/query evidence. Never
infer successful zero coverage from the absence of a source-specific CSV, and
never repair a missing zero manifest unless the retained raw evidence can be
hash-verified and the parser result reproduced.

A controlled interruption may occur after one or more countries have finished
but before the batch-level counts/QA file is written. Do not discard those
countries or require an unnecessary rescan merely because the batch tail is
missing. Recovery may use the completed per-country/type source manifests only
when their raw paths and hashes, candidate/rejected counts, country code, and
run identity agree; every positive manifest must also match its actual source
table. Missing station types may then be materialized as explicit zero-result
manifests from that consistent country-scan evidence. Any disagreement is a
hard failure, and a partially started country without complete immutable
country-scan evidence remains unattempted.

Source files may use different languages, encodings, coordinate names, address formats, and station granularity. Some files may list plugs, chargers, nozzles, pumps, or crawl results rather than physical stations. Standardized station tables must use physical-station granularity.

Do not reject a station-level source solely because it is old. If it is the
newest lawful snapshot currently obtainable and has valid coordinates or
geocodable addresses, ingest it as a provisional baseline, persist its vintage
and limitation, and keep newer-source replacement as an explicit follow-up.
When a newer validated snapshot arrives, update matched stations from the newer
source but retain unmatched older stations as provisional unless there is
documented closure/decommissioning or another exclusion reason. This rule never
overrides category, licensing, operational-status, coordinate-quality, or
positive-provenance gates.

When one source exposes multiple coordinate representations, the adapter must record the selected source columns and format. Prefer documented numeric decimal-degree longitude/latitude fields over display-oriented DMS or localized text fields. Parse and validate the selected pair before row standardization; if it is non-numeric while another plausible coordinate pair exists, stop with a schema/field-selection error instead of converting the row to missing coordinates. Keep a regression fixture containing all competing coordinate fields.

Remote columnar POI acquisition must use explicit country or storage-partition shards when one regional query would couple many countries to the same long network operation. Derive each country query bbox from its local ADM0 boundary, retain independent release/schema/query/raw checkpoints, use bounded transport retries, and continue after a shard failure. Validate the adapter first on a small country; a regional failure must not be copied into every country as though each source independently failed.

An adapter may request an optional HTTP transport feature such as HTTP/2 only
after a zero-request dependency preflight proves that the locked runtime
contains the required client extra. If the provider does not require that
feature, use the locked default transport instead. Transport construction must
occur before the request counter is opened so a missing optional dependency is
recorded as `NOT_ATTEMPTED`, never as a provider failure. When a live response
uses a top-level shape that differs from the guide, preserve the immutable raw
response and fail closed; support the new shape only after it is explicitly
observed, fingerprinted, and covered by a regression fixture. Do not add
recursive wrapper guessing.
Record and enforce worker resource settings such as thread count, memory limit,
temporary-spill directory, and wall-clock limit. A source disabled by default
because it is expensive may be activated only through an exact source filter
and an explicit include-disabled flag; do not edit it to globally enabled for
an unrelated regional run. A dry run of a default-disabled source is valid
only when its progress, QA, and on-disk source manifests all equal the exact
expected country/type scope. A terminal `completed` status with zero processed
items or zero planning manifests is `NOT_ATTEMPTED`, even when the dry command
itself exits successfully; correct the source gate and use a new immutable run
ID before authorizing live work.

Before every substantive rerun, validate that each runtime configuration's
`exec_plan_path` resolves to the current registered active plan for that scope.
A path to a plan that has moved to `completed/` or `blocked/` is stale runtime
configuration, even when the historical plan file still exists elsewhere.
Stop before network access, preserve the preflight failure as `NOT_ATTEMPTED`,
update the configuration through the current plan, and use a new immutable run
ID.

When a remote columnar provider exposes coarse spatial partitions, push the same
exact station-category allowlist used by downstream normalization into the scan
query. Do not run broad regular expressions over nested category fields when those
extra matches would be rejected later. Persist selected partition identifiers and
the executed SQL, keep a heartbeat while an atomic shard is running, and distinguish
active computation from a completed zero-result response.

Output standardized station table examples:

    AAACDEIM/日韩地区/KOR/<TYPE>/Stations/stations_kor_<type>_standardized.csv
    AAACDEIM/日韩地区/JPN/<TYPE>/Stations/stations_jpn_<type>_standardized.csv
    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Stations/stations_<iso3_lower>_<type_lower>_standardized.csv

Required fields are defined in `standardized_schemas.md`.

Deduplication rules:

- Prefer stable source station IDs when available.
- Normalize multiple products from the same provider into a shared stable-ID
  family before exact-ID deduplication (for example, Foursquare Iceberg and
  Foursquare Places API). Keep unrelated provider-local ID namespaces
  separate.
- If no stable station ID exists, use normalized station name, normalized address, and coordinate tolerance to detect likely duplicates.
- Proximity-based identity matching is cross-source only. Two distinct records
  from the same source must not merge merely because they are nearby and share
  a name or address; require the same stable source record ID or retain them as
  separate physical-station candidates.
- Treat a name repeated across multiple records in one source as a likely
  brand/generic label. A repeated label alone must not merge nearby
  cross-source records; require an exact nonblank address or stronger explicit
  identity evidence. This protects opposite motorway facilities and adjacent
  same-brand sites.
- Avoid treating plugs, charging ports, nozzles, pumps, or repeated crawl rows as separate stations.
- Sort standardized station tables by `station_name`, `station_lon`, `station_lat`, and `station_id`.
- Hard-fail if `station_id` is blank or duplicated within a canonical
  country/type table. Do not downgrade duplicate IDs to a regional warning:
  nearest-two matching could otherwise choose the same physical station twice.
- Output `stations_dedup_audit.csv` with at least:
  - `before_merging`
  - `after_merging`
  - `deleted_or_merged`
  - `suspected_repetition_merged`
- Before marking Stage 0 complete, validate source integrity:
  - any source-specific counts manifest must match the actual written source-specific standardized tables
  - subset reruns must not overwrite non-target countries or station types
  - accepted coordinate-bearing sources must remain traceable in the merged standardized output through `source_name` and/or `source_station_table`
- If a generated source-specific table was previously non-empty, do not silently overwrite it with zero rows. Fail hard unless an explicit documented override flag is used.
- After any station-table rerun, refresh `stations_location_manifest.csv`, source count manifests, deduplication audit tables, merged station counts, and downstream freshness checks before reporting completion. The location manifest must resolve blank legacy source names through a validated controlled filename token or raise a QA warning; do not silently retain `UNSPECIFIED` for an identifiable source.
- After reconciliation, update the region-specific human-readable station
  source table only from accepted merged provenance. A provider belongs in a
  country/type cell only when it contributed at least one valid in-country
  coordinate-bearing physical station to the current merge. Record
  zero-accepted, uncredentialed, blocked, or candidate-only sources in
  acquisition QA and `MISSING_AND_EXCLUDED.md`.
- Attribute sources separately by station type. When an address-only registry
  is promoted through geocoding, preserve the original registry as source
  provenance and the geocoder as an enrichment step. Do not claim that registry
  for another station type unless it contains or is joined to explicit
  type-classification evidence.
- Validate the region table against normalized `source_name` tokens, then
  synchronize the matching region section in
  `全球分区国家清单_整合版.md`. The global table is a roll-up, not an
  acquisition input.

Region fields:

- `region_level_1`, `region_level_2`, and `region_level_3` should prefer existing structured source columns.
- If missing, parse from address strings using country-specific rules and document the assumption in QA JSON.
- Store raw provider/crawler evidence separately from source-specific and merged station-location tables. Use `geospatial_asset_rules.md` for canonical station-location, pending-geocode, and source-manifest paths.

Address-only station sources that require paid geocoding must use a deterministic
request manifest and cumulative cache. Subset, cleanup, zero-request, and
materialization-only passes must merge with existing completed evidence rather than
replace the region-wide cache. Before promotion, reconcile request IDs and hashes
across the cache, immutable response files, and latest compatible manifest; fail if
completed out-of-scope evidence disappears unexpectedly. Network requests may be
concurrent, but shared prepared ADM0 geometries must not be used from worker threads:
perform country containment after responses return in the geometry-owning
thread/process, or create a separate geometry context per worker.

Build paid address-resolution manifests from immutable source-run
`parsed/address_only.csv` files or from an aggregate whose membership manifest
lists every source/run. Do not use a generic country/type pending file when
sequential source-only runs could have left it stale or overwritten it with a
different source subset.

After every geocoding, Places, or other address-resolution materialization,
rewrite each current source-specific pending table to contain only rejected or
failed rows. When every input row is accepted, write a header-only pending table
under the stage's explicit overwrite guard. The stage QA must record the residual
count, and downstream missing/excluded reports must read that current residual
table rather than an older acquisition-time pending count.

Before any paid address-resolution request, preflight every generated output
that the batch will materialize: the accepted Places table, each
source-specific residual table, and the generic country/type residual table.
If any target exists and `--overwrite` is absent, fail before the first paid
request and write failed progress. After the ExecPlan records exact target
counts and hashes, a cache-backed overwrite may replace only those authorized
generated artifacts. Do not discover the overwrite conflict after writing a
partial accepted table or after exhausting the paid request batch.

ADM0 containment is necessary but not sufficient for address-geocode promotion.
Persist provider result types and spatial-resolution metadata. Reject broad
country/locality/neighborhood results, route-only midpoints, and obvious semantic
category mismatches such as a school, church, or natural feature returned for a
road station. These rows remain unresolved; do not remove them from the pending
queue. A quality-rule change must rematerialize the cumulative cache and historical
fanout for every affected task, writing a header-only current source table when an
explicit empty-overwrite safeguard is enabled rather than leaving an older non-empty
table in place.

Provider country codes and ADM0 containment can also be contradicted by strong
locality text. Reject and retain as semantic-failure evidence any row whose
address, city, region, or country name clearly belongs to another country; a
provider code plus an in-boundary coordinate does not override an obvious
Pune/India-versus-PRK-style contradiction.

For Google Places Text Search, distinguish two promotion modes in QA:

- `station_identity_match`: Google independently returned a compatible station
  feature and the name/address/type score passed the strict match gate.
- `trusted_source_address_resolution`: a vetted official/operator row already
  establishes the facility identity, and Google resolves its named site or
  address. Preserve returned feature types and never list Google as the station
  source in the human-readable inventory.

Trusted-source mode must still reject a right-category POI in the wrong named
locality. If the upstream row provides a distinctive city, island, road,
terminal, or operator alias, encode it as a required exact token/alias and test
it against the returned place name/address. A gas-station type anywhere inside
the same country is not an address resolution.

Paid lookup runs must take an atomic per-run lock before reading or writing
response caches, progress, QA, accepted tables, or residual pending tables.
Reject a second process for the same run ID. Rate-limit pauses apply before every
normal network request, not only retries. A cache-only or source-subset
rematerialization replaces only attempted source provenance; it must preserve
accepted rows from unattempted sources. When the corrected acceptance gate yields
zero accepted rows, write a header-only current output under the explicit
empty-overwrite guard rather than retaining the stale earlier table.
A cache-only rematerialization must verify that every current request-manifest
ID has one compatible immutable cached response before it writes or replaces
any output. Missing cache entries are a preflight failure, not permission to
issue a network request. Record the complete-seed count and zero-request result
in progress/QA.

Every adapter timeout and retry option applies to all network calls, including
reference-data, schema, authentication, and metadata endpoints. A compatible
reference response may be reused only from hash-verified immutable evidence
named in the new QA. A technical timeout is not a successful-zero outcome.

When a source requires many independent redirect resolutions or per-record
network lookups, checkpoint each completed ID and resolved final URL/coordinate
immediately. Resume from that checkpoint after a transient failure; do not hold
all successful resolutions only in memory until the last link finishes.

Remote columnar probes need a bounded wall-clock policy in addition to heartbeat
progress. If a smallest-country probe produces no candidate checkpoint within
the documented bound, terminate only the verified process tree, emit failed
progress/QA with `TECHNICAL_TIMEOUT`, and do not launch the same implementation
region-wide. A timeout is not a zero-result source.
For a multi-country Overture batch, pass the full explicit country group to one
regional scan and split accepted rows by ADM0 afterward. Do not invoke the same
coarse-partition scan once per country. Run the blocking scan in a terminable
subprocess rather than an uncancellable thread, keep 20-30 second heartbeats,
and enforce the ExecPlan wall-clock bound.

When an official locator renders an empty map or selector in the initial HTML,
inspect its first-party JavaScript event handlers and network endpoints before
classifying it as app-only or unusable. Province/district selectors often call
small JSON endpoints that already contain station IDs, coordinates, and
administrative fields. Enumerate only IDs published by the page, preserve every
JSON response and response hash, deduplicate by the publisher's station ID, and
apply normal ADM0 and source-vintage checks. Do not brute-force unadvertised ID
ranges or treat an empty initial DOM as an empty station network.

For first-party locator APIs, do not assume that a numerically successful page
loop is a complete snapshot. Compare the publisher's reported total, the sum
of returned rows, and the unique publisher-ID count. A sort key with many ties
can make records drift between pages and create both duplicates and gaps. When
the public API safely permits a page size larger than the reported total,
prefer one bounded single-snapshot response; otherwise use a stable
publisher-ID tie-breaker or overlap/checkpoint strategy. A count mismatch is a
hard acquisition failure, and the incomplete table must not replace an older
usable snapshot.

For multi-page PDF directories, treat publisher section headings and printed
totals as audit evidence rather than an automatically authoritative row count.
Assign tables to sections using page geometry when continuation tables and
multiple headings share a page; parse the table's physical serial sequence
independently; and emit a per-section comparison of printed versus parsed
counts. A printed-total mismatch may be accepted only when the rows remain
traceable, the continuous serial/table evidence explains the difference, a
separate conservative minimum-row gate prevents gross truncation, and sampled
page rendering confirms the section transitions. Discard proprietor,
personal-contact, and similar fields from parsed and standardized outputs, and
keep privacy-sensitive raw evidence out of delivery.

WGS84 acquisition queries must be antimeridian-safe. If an ADM0 or selected
regional bbox is wider than 180 degrees, split its polygon components into west
and east longitude windows, persist those windows with the raw query, and query
their union. Never send the naive nearly-global bbox to Overture, OSM, a POI API,
or another bbox-backed source.

## Stage 1: Simulated Origin Points

Generate one country-level simulated point set per country. The same point set should be reused across station types so `PTR`, `EV`, `CNG`, and `HYD` remain comparable.

Canonical output directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/Shared_SimPoints/

Older Japan/Korea scripts may use a `Shared` directory. Treat that as legacy and document mapping when adapting code.

Point count rule:

- Read road kilometers from `AAACDEIM/road-network-size-by-country-2026.csv`.
- Calculate `road_km / 500`.
- Floor to the nearest thousand.
- Example: `6,645,582 / 500 = 13,291`, floored to nearest thousand gives `13,000`.
- If flooring to the nearest thousand would produce `0`, use a documented minimum sample size such as `1000`, unless the user specifies otherwise.

Sampling-domain rule:

- When a country ADM0 boundary GeoJSON exists under `AAACDEIM/<REGION_GROUP>/<ISO3>/MapData/Basemap/`, simulated-point sampling and QA must prefer that real country polygon.
- A maintained bbox may be used only as a documented fallback when no usable ADM0 boundary is present.
- Simulated-point QA must report outside-point counts and shares for the actual domain used. More than `30%` outside the preferred domain is a hard failure.
- If a legacy or externally supplied point set is reused, run the same ADM0 containment audit before matching; do not assume an older `sample_domain_method` remains valid.

Road-sampling rule:

- The ADM0 polygon or bbox is a clipping/containment domain, not the sampling
  distribution. Canonical accessibility origins must be sampled from
  maintained road geometry, normally with length-weighted OSM highway
  segments.
- Uniform ADM0-polygon, bbox, or other arbitrary random fallback origins may be
  retained only as noncanonical diagnostic evidence. They must not enter
  nearest matching, paid route calculation, final summaries, figures, or
  delivery.
- Before matching or route-scope freeze, verify every row has a non-fallback
  `origin_road_type` and a real road-source identifier such as an OSM PBF; QA
  must record positive measured road length and segment counts. Containment
  alone is insufficient.
- The planned `point_count_final`, actual CSV row count, QA
  `output_row_count`, and completed progress count must agree exactly. A
  fallback generator that emits too few or too many rows is a hard failure
  even if every emitted point lies inside ADM0.
- For multipart, island, or concave boundaries, two road-segment endpoints
  inside ADM0 do not prove every interpolated point lies inside. Deterministic
  road oversampling may be used, but every sampled coordinate must be checked
  against ADM0 and rejected before selecting the exact planned count. Record
  oversampled and rejected-outside counts in QA.

Required live progress and QA files are defined in `progress_json_schema.md`.

Boundary assets, metadata, and region-level geospatial inventory requirements are defined in `geospatial_asset_rules.md`.

For large publisher road extracts, resolve a moving alias such as
`*-latest.osm.pbf` to its final versioned object before transfer. Record both URLs and
the expected content length, use bounded resumable byte ranges with retry-capable
`.part` checkpoints, and verify the publisher checksum before promoting the file to a
canonical input. A successful `HEAD` request alone is not download completion
evidence.

When a large OSM reader uses a file-backed node-location index, configure an
explicit index path on a volume whose free space is recorded before the run. Do
not rely on the operating-system temporary directory: on Windows this may place
a multi-gigabyte index on a smaller system drive even when the PBF and repository
are on another drive. Use a unique per-pass index filename, verify that its
resolved path remains inside the intended temporary-index directory, and remove
only that exact generated index after the reader closes it. On Windows, use
bounded delete retries because the memory-mapped index may remain locked briefly;
cleanup failure must be recorded and retried after handler teardown, but must not
replace a successful scan result with a false processing failure. A later run
must clear or explicitly reject stale index files before allocating new ones.
Do not assume Python garbage collection releases a Windows pyosmium file index
between countries in one long-lived process. If a completed country's exact
index remains locked, stop before starting another large extract and switch to
one country/package per child process. The supervising process must wait for
the child to exit, delete only that child's generated `.idx` files from an
exclusive run-specific index directory, verify the directory is empty, and
then launch the next country. The supervisor needs its own heartbeat plus the
current child heartbeat. A free-space preflight based only on the next PBF is
invalid when locked indexes from previous countries are accumulating.
For normal station extraction, prefer a sequential two-pass PBF scan: collect
tagged nodes and tagged ways in pass one, then retrieve coordinates only for
the referenced way nodes in pass two. Keep file-backed full/sparse node indexes
as an explicit legacy or diagnostic mode because multi-gigabyte extracts can
turn random index reads into terabytes of I/O. Prove a reader change on a small
country by comparing source object IDs, accepted counts, and coordinates
against the prior method. If a country requires multiple overlapping extracts,
deduplicate by source object type and OSM ID before ADM0 clipping. Recheck the
publisher's current region index before each recovery because extract topology
and continent placement can change.

File-signature checks for PBFs and other large raw assets must use a bounded
binary stream read such as `handle.read(256)`. Do not call whole-file helpers
such as `Path.read_bytes()` and then slice the result: the allocation happens
before slicing and can fail after a multi-gigabyte download has already
completed. A corrected retry must reuse the size/hash-validated `.part`
checkpoint under a new run ID rather than redownloading it.

Regional two-pass sampling must support a validated resume mode. A country may
be skipped only when its point CSV, stats, progress JSON, and QA JSON all exist;
the CSV schema and row count match the planned count; progress and QA are
completed; and QA reports the full expected inside count with zero outside
points, positive road length/segments, and no polygon/bbox fallback rows.
Before a recovery restart, its zero-write dry run must report the exact
expected counts of validated reused countries and countries requiring
replacement. Exercise both the positive reuse branch and fallback-rejection
branch in regression tests. If an interrupted attempt changed only a progress
file, preserve that interrupted progress and reconstruct a completed progress
record only after independently revalidating the unchanged CSV, stats, and QA;
do not rescan or replace a valid point table merely to repair progress state.
When repairing generated origins, copy the previous CSV, stats, progress, and
QA artifacts to the documented backup root before the first mutable progress
write; a `running` heartbeat is already a mutation. Rebuild the final batch
manifest from both validated reused countries
and newly completed countries. A failed later package must not force a
successful earlier package to be rescanned.

If a defect audit identifies a subset that must be rebuilt, freeze the failing
country/task keys, original audit hash, and affected row counts to an
immutable machine-readable remediation scope before replacing any artifact
that the audit reads. A clean post-repair audit must not erase the evidence of
which matching, route, analysis, and delivery outputs became stale. Select
downstream reruns from that frozen scope intersected with a freshly validated
full input manifest; never reconstruct the repair set from conversation
history or an overwritten current audit.

## Stage 2: Nearest Candidate Station Matching

For every simulated origin point, select the two nearest candidate stations for the current country and station type.

Use Haversine / great-circle distance for longitude/latitude inputs. Use ordinary Euclidean distance only after converting coordinates to a documented projected coordinate reference system.

Canonical output directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/Matching/

Canonical outputs:

    nearest_<iso3_lower>_<type_lower>_two.csv
    nearest_<iso3_lower>_<type_lower>_two.progress.json
    nearest_<iso3_lower>_<type_lower>_two.qa.json

The candidate table should contain one row per origin-candidate pair. Normally each origin has two rows unless fewer than two valid stations exist.

If the standardized station table changes, nearest-candidate matching must be regenerated or explicitly validated as newer than the station table. Matching outputs that predate their station table are stale and must not be used for route-time calculation.

If legacy files use the column name `euclidean_distance_km`, keep it only for compatibility. For new code, prefer `straight_line_distance_km`. If the legacy column is retained, document that it stores Haversine straight-line distance in kilometers for lon/lat inputs, not raw Euclidean distance on degree coordinates.

## Stage 3: Route-Time Calculation and Fastest Candidate Selection

Route-time scripts query realistic driving time from each simulated origin to the two nearest candidate stations.

Canonical output directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/

Candidate route-time output:

    <iso3_lower>_<type_lower>_with_time_all.csv

Final fastest-time output:

    <iso3_lower>_<type_lower>_best_time.csv

Each origin should normally have two candidate route rows before final selection. The final table should keep one row per origin, selecting the candidate with the shortest successful driving time. Do not discard failed candidate rows before calculating success/failure statistics.

Country-specific route providers are defined in `route_api_rules.md`.

Before large route batches, run a dry run of 5 to 20 origin-candidate rows and inspect the output files, progress JSON, and QA JSON.

If the matching file changes, route-time outputs and route scheduler manifests must be regenerated or explicitly marked stale. Existing completed route outputs must not block a required rerun when upstream matching is newer.

## Stage 4: Time Analysis and Visualization

Batch-level expected origin, candidate, success/failure-accounting, and final
row totals must be derived from the exact current route manifest. Do not
hard-code totals from an earlier scope: repaired point-count defects can
legitimately change row totals while the country/type task membership remains
the same. A frozen prior total may be retained only as historical comparison,
not as a current acceptance gate.

Create a `TimeAnalysis` folder under the route calculation directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<TYPE>/RouteCal/TimeAnalysis/

Required analysis outputs:

- summary tables for mean, median, maximum, standard deviation, percentiles, and success rate
- probability density function curve of final driving time
- region-level mean driving-time map for the country/type
- simulation-point overlay on the mean driving-time map when valid point coordinates exist
- QA JSON documenting map data, projection method, missing regions, color normalization, and non-empty output checks

Median and maximum drive-time maps are legacy optional outputs. They are no longer canonical required outputs unless a task explicitly requests them.

Final-analysis containment rule:

- When a country ADM0 boundary exists under `AAACDEIM/<REGION_GROUP>/<ISO3>/MapData/Basemap/`, Stage 4 must re-check final origin points against that ADM0 boundary before computing summary tables or maps.
- Any origin outside the preferred ADM0 boundary must be excluded from `time_summary_overall.csv`, `time_by_region.csv`, the PDF curve, and the final drive-time maps even if earlier sampling QA missed it.
- If a canonical analysis CSV such as `time_by_region.csv` or `time_summary_overall.csv` is locked by another process during reruns, the script may write a sibling fallback such as `*_rebuilt.csv`, and downstream delivery steps must use the newest non-stale analysis file.
- If a progress or QA JSON is locked by another process, write a sibling `*_rebuilt.json`, record it as the actual completion artifact, and ensure the active plan and downstream audit point to it rather than to the older locked file.
- If a rerun supersedes legacy median/max maps or other non-canonical images, mark them as legacy in the active plan and delivery inventory. Do not silently treat them as current evidence; remove or archive them only with the user's approval.
- A route task with zero successful final origins remains a valid completed
  failure outcome. Stage 4 must emit the required explicitly annotated
  no-success distribution figure and neutral missing-data mean map rather than
  aborting the batch. One-value and zero-variance time sets must use a
  non-KDE fallback.

Detailed visualization rules are defined in `visualization_rules.md`.

## Stage 5: Canonical Standardized Results

Canonical standardized result directory:

    AAACDEIM/<REGION_GROUP>/<ISO3>/Results_<ISO3>/<TYPE>/

If older folders such as `Results_Korea` or `Results_Japan` already exist, preserve them only for compatibility. New standardized outputs should prefer `Results_<ISO3>`.

Required standardized outputs:

- `stations_<iso3_lower>_<type_lower>_standardized.csv`
- `point_times_standardized.csv`
- `overall_summary_standardized.csv`
- `regional_summary_standardized.csv`
- `distribution_pdf_curve.png`
- `region_map_mean_drive_time.png`

Country-level cross-type visualization output:

- `AAACDEIM/<REGION_GROUP>/<ISO3>/Results_<ISO3>/station_count_distribution_<type_lower>.png` for each station type with boundary data

For each country, the current visualization standard is four station-count maps and up to four mean drive-time maps, one map per station type. Do not collapse the four station types into one required 2 by 2 map unless a task explicitly asks for a compact overview.

If a scenario-specific run is not the standard scenario, keep its outputs under a separate scenario path such as:

    AAACDEIM/<REGION_GROUP>/<ISO3>/<SCENARIO>/Results_<ISO3>_<SCENARIO>/

Scenario outputs must carry an explicit scenario label in manifests and delivery paths. Do not mix non-standard scenarios into the main `Results/` bundle unless the user explicitly requests it.

Batch analysis wrappers must derive each task's `TimeAnalysis` directory from the
explicit route file recorded in the current task manifest (normally the parent of
`route_best_csv` plus `TimeAnalysis`). They must not generate into a scenario-specific
route directory and then validate a hard-coded standard `RouteCal/TimeAnalysis` path.
The exact generated and validated analysis path must be identical in the batch
manifest and QA.

Standardized fields are defined in `standardized_schemas.md`.

Stage 5 source-integrity rule:

- `point_times_standardized.csv` and `regional_summary_standardized.csv` must be built from the latest route outputs, not from stale copies or blank region placeholders.
- Stage 5 must apply the same ADM0 outside-origin exclusion used by Stage 4 whenever a preferred ADM0 boundary exists, so packaged results cannot reintroduce outside-country origins.
- If a valid ADM1 boundary exists, origin-region fields must be rebuilt or verified during results standardization.
- If `TimeAnalysis/time_summary_overall.csv` and `TimeAnalysis/time_by_region.csv` exist, the Stage 5 packaging step must cross-check the packaged summaries against those files before marking the delivery complete.
- Scenario-specific packaging must use an explicit task-key or scenario manifest and a scenario-specific delivery root. It must not overwrite the region-wide merged `Results/` tables with a partial subset.

## Stage 6: Regional Delivery Bundle

After all target countries in the region group finish Stage 5, assemble a delivery bundle under:

    AAACDEIM/<REGION_GROUP>/Results/

Required delivery structure:

- copy each completed country/type result folder into:

      AAACDEIM/<REGION_GROUP>/Results/Results_<ISO3>/<TYPE>/

- keep the canonical result filenames unchanged inside the copied folder
- also write merged region-level delivery tables at the root of `AAACDEIM/<REGION_GROUP>/Results/`

Required minimum merged delivery outputs:

- `stations_standardized_merged.csv`
- `station_source_contribution_counts.csv`
- `station_source_overlap_combinations.csv`
- `station_source_priority_attribution_counts.csv`
- `point_times_standardized_merged.csv`
- `overall_summary_standardized_merged.csv`
- `regional_summary_standardized_merged.csv`
- `results_source_audit.csv`
- `results_delivery_manifest.csv`
- `source_inventory_audit.csv`
- `source_inventory_validation.qa.json`
- `MISSING_AND_EXCLUDED.md`
- `Visuals/Regional/AdminStationCount/regional_admin_station_count_<type_lower>.png` for each station type when boundary data exists
- `Visuals/Regional/AdminMeanDriveTime/regional_admin_mean_drive_time_<type_lower>.png` for each completed station type when boundary data exists
- `Visuals/Regional/CountryStationCount/regional_country_station_count_<type_lower>.png` for each station type when boundary data exists
- `Visuals/Regional/CountryStationDensity/regional_country_station_density_<type_lower>.png` for each station type when boundary data exists
- `Visuals/Regional/CountryMeanDriveTime/regional_country_mean_drive_time_<type_lower>.png` for each completed station type when boundary data exists

Regional visualization directories should be organized by figure family so `Results/` does not become a flat mix of tables and PNG files. Colorbars for station-count, station-density, and drive-time maps should all use a pointed upper extension, and user-facing titles should say `Administrative Region` rather than `ADM1`.

The delivery bundle must also include a source-audit artifact such as `results_source_audit.csv` recording, per task, the route files, analysis files, boundary files, and freshness/consistency checks that produced the packaged outputs.

The default final handoff must be a browseable directory under
`<REGION_GROUP>/Delivery/<delivery_name>/`; create a compressed archive only
when the user explicitly asks for one. The delivery directory must also copy
the current region-specific station-location source table to
`Sources/<regional-source-table-basename>.md`. Before packaging,
require completed source-inventory QA proving that every listed URL has positive
accepted station provenance and that the global master matches the regional
table. After copying, compare the delivered table bytes or SHA-256 with the
current file. Link-count expectations must come from source-inventory QA rather
than a hard-coded “one provider per country” assumption.

Regional maps must be drawn directly from regional boundary, station, and simulated-point data, not by stitching country PNG files together. If a region group is geographically split into far-apart subregions, create separate regional overview maps for those subregions instead of shrinking all areas into one unreadable frame.

Multi-country regional maps must include small black country labels. Use compact labels, collision-aware placement, and subtle text outlines or offsets so labels do not cover dense simulated points, internal district boundaries, or country borders.

If a country-level visual copy layer is generated for easier browsing, prefer a structured subtree such as `AAACDEIM/<REGION_GROUP>/Results/Visuals/Countries/<ISO3>/...` while preserving the canonical files in `Results_<ISO3>/`.

Keep canonical visuals separate from legacy figures. Do not copy legacy median/max time maps into a new canonical visual folder. Use the generated geospatial inventory to record retained legacy file paths and missing boundary exceptions.

Recommended additional delivery outputs:

- task-level success/failure summaries
- country-directory inventory files
- warnings or issue summaries explaining any missing plots, missing boundaries, or failed route tasks
- a current missing/excluded note, such as `MISSING_AND_EXCLUDED.md`, regenerated after every rerun that changes scope

Do not treat the region-group delivery step as optional. The `AAACDEIM/<REGION_GROUP>/Results/` folder is the final package intended for transfer or upload.

Current delivery scope must come from the latest delivery manifest. Extra generated country/type folders that are not in the manifest must be flagged in the directory inventory or moved to an explicit stale/archive location. Do not delete them without user approval.

## Route-Key Operations For Overnight Runs

Before an overnight Google route batch, refresh the distance-key operating plan from files rather than memory:

- use `1.3.distance` or `GOOGLE_DISTANCE_*` as the canonical distance-key source
- keep a server-side active pool and reserve pool instead of placing every key in the same worker rotation
- probe the current active pool before the large batch
- remove retired or denied keys from the active server env file before restarting the scheduler
- preserve at least one reserve key outside the normal worker shard allocation

After any rerun triggered by key exhaustion, denial, or server-env changes, refresh the scheduler manifest, progress JSON, QA JSON, and delivery notes so stale status files do not hide the real state of the overnight batch.

## Minimum Validation

A task is not complete until the smallest relevant validation passes:

- station standardized table has required columns
- coordinate values are plausible
- raw and standardized row counts are recorded
- source-specific manifests such as OSM count files match the actual source-specific standardized tables
- subset reruns did not alter non-target country outputs
- merged standardized outputs still retain traceable source provenance for every accepted coordinate-bearing source
- post-dedup source-combination counts reconcile to each country/type physical
  station total, while inclusive source counts are clearly labeled non-additive
- source readiness records every guided credentialed source, and missing
  credentials are provisional gaps rather than zero-station evidence
- regional source-table links all have accepted merged-station provenance,
  accepted provenance is not omitted, and the global master is synchronized
- simulated points are inside the intended sampling domain
- every origin has at most two nearest candidates before route comparison
- every origin has exactly one final selected row unless all candidates failed
- summary statistics match the final point-level table
- required PNG files exist and are non-empty
- progress JSON reports `completed` or a clear `failed` status
- progress JSON, QA JSON, manifests, merged summaries, delivery inventories, and missing/excluded notes are newer than the generated files they summarize or are explicitly labeled stale
- active ExecPlan and plan index reflect the completed, blocked, or paused task state
- the final delivery folder contains the current regional source table and
  source-inventory audit, with per-file hash, secret, and byte/hash-equality
  checks; CRC is additionally required only for an explicitly requested archive

For every resumable multi-stage orchestrator, phase freshness must include the
phase implementation file and the current immediately upstream manifest/QA,
not only the original task manifest. Reuse a completed phase only when its
terminal progress and clean QA are newer than every declared dependency and
its exact task counts still match. A code or upstream-QA change must force that
phase and all dependent summaries, visuals, and deliveries to regenerate.
