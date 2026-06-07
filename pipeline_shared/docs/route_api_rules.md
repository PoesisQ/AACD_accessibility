# Route API Rules

This document defines route-time API safety and implementation rules for AAACDEIM.

## Provider Selection

Default current provider mapping:

- `USA`: Google route / distance API
- `JPN`: Google route / distance API
- `KOR`: Kakao route API

For new countries, do not assume a provider. Create or update an ExecPlan to document the chosen provider, coverage, cost risk, request limits, and output parsing rules.

Existing Google examples may be referenced under legacy USA EV / distance-matrix directories if present. Existing Kakao examples or guides may be used for Korea-specific routing. Do not blindly copy paths, column names, or request parameters from another country.

## Key Loading and Secret Handling

API keys should be loaded from environment variables first.

A local private `API.md` may be used as a fallback only if it exists. It must not be committed.

Never hard-code API keys in source code.

Never print, log, summarize, store, or commit raw keys.

If multiple keys are available, scripts may rotate keys by configured alias or index. Logs, progress JSON, and QA JSON may record `key_index` or `key_alias`, but never the key value.

Distance-routing jobs must prefer keys from `API.md` section `1.3.distance` or the equivalent `GOOGLE_DISTANCE_*` environment variables. Do not use `1.1.general` as the default pool for overnight distance jobs when a dedicated distance pool exists.

Geocoding jobs should prefer `1.2.geocoding` or `GOOGLE_GEOCODING_*`, with documented fallback to `1.1.general` only if the dedicated geocoding pool is absent.

For overnight or server route work, maintain three logical distance-key groups:

- active distance keys used in normal worker rotation
- reserve distance keys kept outside the normal worker shard allocation
- disabled or retired distance keys excluded from the active server env file

If a worker or process is assigned a subset of active keys and that subset is exhausted or invalid, the route script should safely fall back in this order unless the run explicitly disables fallback:

- the worker's own active-key shard
- the full active-key pool
- the configured reserve-key pool

Record fallback and disable events by key alias or index only, never by raw key value.

For server deployments, prefer a dedicated environment file such as `/root/AAACDEIM/pipeline_shared/google_distance_keys.env` so active and reserve pools can be updated without editing source files or committing secrets.

## Dry Run Requirement

Before any large paid or rate-limited route-time run, execute a small dry run of 5 to 20 origin-candidate rows.

The dry run must verify:

- request format
- provider authentication
- response parsing
- output CSV columns
- progress JSON updates
- QA JSON output
- error handling

Do not start a large run until dry-run outputs are inspected.

## Long-Running Run Requirements

Route-time scripts must support:

- configurable request pause
- retry with exponential backoff
- checkpoint or incremental CSV saving
- progress JSON updates
- QA JSON summary
- resume from existing partial results
- failure logging
- duplicate request avoidance when practical
- API key rotation without exposing raw keys
- optional fallback from an exhausted worker key subset to the full configured key pool
- optional fallback from the active pool to a reserve key pool

Recommended route-time QA fields:

- `key_pool_source`
- `key_section`
- `configured_active_key_count`
- `configured_reserve_key_count`
- `worker_primary_key_count`
- `runtime_disabled_key_count`
- `runtime_disabled_key_aliases`
- `full_pool_fallback_used`
- `reserve_pool_fallback_used`

Recommended fields to record per route row:

- provider status
- query status
- driving time in seconds and minutes
- driving distance if available
- request start and finish timestamps
- concise error message when failed

Do not discard failed candidate rows before producing success/failure statistics.

## Resume and Cache Rules

Avoid repeating successful paid requests.

Before querying, check whether the origin-candidate pair already exists in a completed output, partial output, or cache. If it exists with a successful status, reuse it unless the user explicitly requests recalculation.

If a run fails, rerunning the script should continue from the last successful checkpoint whenever practical.

## Final Selection Rule

The final best-time table must contain one row per origin, selecting the candidate with the shortest successful driving time.

If all candidates for an origin fail, keep a final failure record or document how the origin is represented in final failure statistics.

## Cost and Rate-Limit Safety

Do not silently launch a full-country route-time job. For large runs, report approximate request count before running.

For two candidates per origin, expected request count is approximately:

    number_of_origins * 2

When provider pricing or quota is uncertain, stop and ask for confirmation before running a large batch.

## Overnight Server Workflow

Before starting or resuming a long overnight server window:

- run a small probe against the current active distance pool
- confirm at least one reserve key remains outside the normal worker shard allocation
- remove retired or denied keys from the active server env file before restart
- refresh the active and reserve pools when new keys are purchased
- restart or reload the scheduler service only after the new env file is in place

Do not leave a stale active-key list on the server after a failed overnight run. If the key pool changed, refresh the active/reserve config and document the change in the next rerun manifest or QA note.
