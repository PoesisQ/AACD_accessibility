# AACD Accessibility

AACD Accessibility is a reproducible geospatial pipeline for comparing road
access to four energy-supply facility types across countries and regions:

- `PTR`: petroleum / gasoline stations
- `EV`: electric-vehicle charging stations
- `CNG`: compressed-natural-gas stations
- `HYD`: hydrogen stations

The pipeline standardizes station locations, samples road-derived origin
points, matches two nearest candidate stations by great-circle distance,
queries driving time, chooses the fastest successful route, and produces
point-, administrative-region-, country-, and regional-level summaries.

## 2026-08-02 publication

This publication contains the latest completed route-result tables for Canada
and eight region groups:

- `USA_Canada` (Canada only)
- `Southwest_Pacific`
- `Southeast_Asia`
- `South_Asia`
- `USSR_Mongolia`
- `Non_EU_European_countries`
- `Latin_America`
- `Sub-Saharan`
- `EU`

Across those deliveries, 409 country/station-type route tasks completed. Each
region's compact published `Results/` directory includes the merged
`point_times_standardized_merged.csv` accessibility-time table, overall and
administrative-region summaries, task success/failure evidence, and source
audits. The full browseable local delivery also contains the canonical country
directories and visual outputs.

The repository-wide source-attribution audit covers 193 countries in 11 region
groups (United States and North Korea excluded). It contains 468 positive
country/type station tasks and 2,229,246 final physical stations. See:

- `全球各国各类站点来源占比总表.md` for the readable country/type matrix
- `全球各国各类站点来源占比总表.csv` for the machine-readable table
- `全球分区国家清单_整合版.md` for the synchronized global source URL master

Source counts are mutually exclusive. A station seen in several sources is
assigned once using `OSM > OCM > Foursquare > Overture > stable remaining
source order`. Coordinate-only enrichers do not own stations. The Markdown
report explicitly distinguishes zero current attribution evidence from proof
that no real-world facilities exist.

## Repository layout

- `<REGION_GROUP>/Results/`: compact final accessibility and audit tables
- `<REGION_GROUP>/Sources/`: current human-readable source inventory snapshots
- `pipeline_shared/`: reusable acquisition, matching, routing, analysis,
  validation, and delivery scripts
- `pipeline_shared/docs/`: canonical workflow, schema, routing, source,
  visualization, encoding, and recovery rules
- `DeliveryInventory/`: repository-wide source-attribution input hashes
- `PublicationInventory/`: GitHub publication manifest and omission record

The complete local review folder is
`Global_Delivery/global_accessibility_review_20260802/`. It is deliberately a
browseable directory rather than a compressed archive.

## Reproducing scripts

Python 3.9 and `uv` are required:

```powershell
uv sync --locked
uv run python --version
```

Start with `AGENTS.md` and `pipeline_shared/docs/guidance_index.md`; those files
define document loading order, schemas, overwrite guards, API-key separation,
progress/QA requirements, and validation gates. API credentials are never
committed. They must be supplied through the documented environment-variable
pools or a private ignored `API.md` fallback.

## GitHub size policy

The GitHub copy keeps the final point-time and result-analysis CSVs, audits,
scripts, and guidance. PNG visualizations, raw station tables, generated
backups, server checkpoints, and the 16.18 GiB full browseable bundle are
omitted from GitHub to keep the repository usable. Their omission does not
change the local validated delivery.
