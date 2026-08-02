# Route API Rules

This document defines route-time API safety and implementation rules for AAACDEIM.

Read `AGENTS.md`, `guidance_index.md`, and the active ExecPlan before any paid, rate-limited, server, or overnight route task.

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

Probe the configured pool from the actual route server and egress IP before enabling an
overnight service. A key that works locally is not proven usable on the server. If
dedicated distance keys return `REQUEST_DENIED`, billing denial, or another permanent
authorization failure, exclude those aliases from the deployed env file. When the
remaining dedicated pool cannot provide all normal worker shards plus at least one
reserve key, general-pool keys may be considered only as a documented fallback: probe
each candidate from the route server, retain only successful aliases, repartition the
usable pool, and re-probe the final active/reserve env before service startup. QA must
record dedicated/fallback counts and excluded aliases, never raw key values.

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

The active ExecPlan must record the dry-run scope, estimated full-run request count, key-pool aliases/counts, target task keys, local-time window strategy, and the exact scheduler or runner command before the paid run starts.

The dry run must verify:

- request format
- provider authentication
- response parsing
- output CSV columns
- progress JSON updates
- QA JSON output
- error handling

Do not start a large run until dry-run outputs are inspected.

Before freezing matching hashes for a paid route run, require the current
station-source readiness and inventory audit from `source_inventory_rules.md`.
If a known material station source was skipped because its credential was
missing or unrecognized, do not present the route scope as the final station
universe. Either recover and reconcile the source first or carry an explicit
provisional-source exclusion through the task manifest, cost estimate, QA, and
delivery. A later source recovery that changes station hashes invalidates the
old matching and requires an isolated route scenario.

The paid-scope freeze must also validate simulated-origin method, not only
schema and ADM0 containment. Require exact planned/CSV/QA point-count
agreement, non-fallback road/source fields, positive measured road length and
segment counts, and zero preferred-ADM0 violations. A polygon/bbox-uniform
origin set is noncanonical and must stop before matching hash freeze or paid
requests.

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

For a region-wide geocoding or route cache, the cache is cumulative evidence, not a
subset-run output. A country/type subset rerun, cleanup pass, zero-request audit, or
materialization-only pass must never replace the global cache with only the current
subset. Before replacing a cache:

- recover valid completed rows from the current cache, immutable per-request response
  files, and the latest compatible manifest;
- de-duplicate by the deterministic request identity;
- assert that successful evidence outside the explicit rerun scope has not
  disappeared;
- hard-fail if the resulting global cache shrinks unexpectedly, unless an explicit
  documented cache-rebuild override is in effect.

The final QA must reconcile the global cache row count, unique request identities,
response-file count, successful statuses, rejected statuses, and missing or
hash-mismatched response evidence.

Concurrency should separate network work from shared spatial validation. Do not share
Shapely prepared geometries or other thread-affine native geospatial objects across
worker threads. Network requests may run concurrently, but ADM0 containment and other
geometry checks should run in the creating thread/process, or each worker must create
and own its own geometry context.

When diagnosing connectivity, record only whether the run used the system proxy
environment or direct networking. Proxy URLs, credentials, API keys, and request URLs
containing secrets must not enter logs or QA artifacts.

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

- run a zero-request import/runtime preflight from the extracted remote root;
  explicitly export the repository root as `PYTHONPATH` for SSH commands and
  set the same value in scheduler/watchdog service units. Server scripts should
  also bootstrap their repository root before importing `pipeline_shared`.
  An import failure must stop before key probes, paid dry runs, or service
  enablement.
- probe every configured active and reserve alias from the actual route server
- confirm at least one reserve key remains outside the normal worker shard allocation
- remove retired or denied keys from the active server env file before restart
- refresh the active and reserve pools when new keys are purchased
- if a documented general fallback was needed, re-probe the filtered final pool and
  record dedicated/fallback counts
- restart or reload the scheduler service only after the new env file is in place

The normal worker count must not exceed the verified active-key count, and at least one
verified key must remain outside normal worker allocation as reserve. If only `N+1`
keys are usable, run at most `N` normal workers rather than consuming the reserve.

When a station refresh changes a matching hash, isolate the rerun with all of the
following:

- a distinct route task manifest
- an explicit safe route-run subdirectory beneath `RouteCal/`
- distinct route output, progress, and QA paths
- distinct scheduler progress, QA, and state-manifest paths
- a generated service unit that points to those exact files

Old completed route outputs remain historical evidence and must not be accepted,
overwritten, or used to block the refreshed task.

Before enabling the service, inspect the current local-window state for every selected
task. Do not intentionally start a large batch in the last few minutes of a window.
When deployment occurs in a tail fragment, keep the service stopped and use a
machine-verifiable one-shot timer to start shortly before the next complete earliest
window. QA must record the scheduled UTC time, the user's local time, service state,
timer state, task-manifest hash, worker count, and resumability of any partial
checkpoints.

Service-start freshness gates must compare scheduler state rows with the
currently selected manifest row count passed at runtime. Do not embed a prior
full-batch total in remote inline predicates, even when the deployment wrapper
otherwise accepts a custom manifest and scenario label.

A zero-request `--once --no-launch` scheduler preflight may write a terminal
progress/QA/state triplet at the same live paths used by the subsequent service.
Before the initial paid service start, copy that triplet to an explicit
prelaunch-evidence directory, remove only those exact mutable live files, and
start the scheduler. Do not enable or start the watchdog timer until the new
service has written a fresh progress heartbeat plus the exact expected state
row count after the service-start cutoff. Preserve any prior watchdog incident
history across a recovery. This prevents a persistent timer from reading
preflight `completed` state as though it belonged to the paid run.

Do not leave a stale active-key list on the server after a failed overnight run. If the key pool changed, refresh the active/reserve config and document the change in the next rerun manifest or QA note.

After a failed, interrupted, or key-exhausted route run, record the recovery decision in the active ExecPlan and reconcile scheduler manifest status with actual output row counts before any rerun.

If a sampling-method defect is discovered after a paid batch has partially
run, stop at a point with no live workers when practical and preserve all paid
outputs as historical evidence. Build an exact continuation manifest only for
unstarted tasks whose countries independently passed the road-method gate;
give it distinct scheduler progress/QA/state paths and re-run zero-request plus
server key-pool preflight. Rebuild origins, matching, and an isolated route
scenario for rejected countries. Never resume the old mixed-validity manifest
merely because its checkpoints are intact.

After all split scenarios finish, build one canonical composite task manifest
and one composite terminal-state table. For each task key, select either the
unchanged road-valid base/continuation result or the isolated repaired-origin
result according to the frozen remediation scope; verify the selected
matching hash and every route path against current files. Preserve but exclude
superseded paid outputs. Candidate and origin totals must be recomputed from
the composite manifest, and watchdog/terminal evidence from every contributing
scenario must remain in the audit trail.

A canonical route composite assembled from multiple scheduler scenarios must
also have composite-scoped terminal control evidence. It must list every
contributing run, its exact task count, terminal-evidence path/SHA-256,
independent-validation QA path/SHA-256, terminal status, failure count, key-pool
shape, service restart/exit status, disk floor, and watchdog incidents. The
component task counts must sum exactly to the composite manifest/state count.
Preserve historical component evidence unchanged when it predates a newer
identity field; identify that limitation explicitly by hash instead of
retrofitting metadata. Do not present an aggregate as though one systemd unit
ran every composite task. The full-result validator must use composite control
mode and independently reconcile all contributing runs.

Result return must use the exact scenario or composite manifest, not an
assumed permanent batch size. Before packaging a temporary transport, require
the remote scheduler-state task-key set to equal the remote task-manifest set,
then require the remote task-manifest SHA-256 to equal the selected local
manifest SHA-256. Only the route/control files named by that exact terminal
scope may enter the transport. Verify archive membership, every file size and
SHA-256, and a secret-pattern scan before installing returned files. A
compressed transport may be deleted after verified installation and is not a
user delivery archive.

Terminal control evidence must query the exact scheduler service and watchdog
timer that own the selected scenario. A return tool that permits a custom
manifest, remote root, run label, or control filenames must also accept and
validate the corresponding systemd unit names; it must record those names in
the terminal-evidence JSON before capturing unit properties. Never hard-code
the first batch's units for a later continuation, repair, or derived subset,
because a healthy old unit can make restart and exit-status evidence appear
valid while referring to the wrong workload. Restrict unit-name input to a
safe systemd identifier and the expected `.service` or `.timer` suffix. The
independent result validator must receive the expected unit identities and
reject terminal evidence that omits or differs from either name.

When returning a terminal subset derived from a larger paused or completed
scheduler, create subset-scoped scheduler progress, QA, state, watchdog
progress, watchdog QA, and incident files. Their task-key sets and terminal
counts must equal the subset, while source scheduler manifest/state hashes and
the parent task count remain recorded. Preserve parent watchdog incidents in
the parent evidence; a derived incident table contains only incidents that
belong to the subset, and its QA records the source incident count/hash. Do
not copy a parent incident with parent state-row counts into a smaller subset
or rerun paid requests merely to repair this control-evidence mismatch.

Route-result validation must treat zero as a legitimate numeric result.
Missing-value defaults may be used only when the source field is `None` or
blank; do not use truthiness expressions such as `value or -1` for counts.
Regression coverage must preserve integer `0` and string `"0"` for valid
zero-failure, zero-restart, zero-warning, and zero-incident terminal states.

The scheduler service must stop cleanly after every explicit task reaches strict
completion. Use `Restart=on-failure` (or an equivalent failure-only policy), not
`Restart=always`, for a finite route manifest. Before returning success, the scheduler
must write both batch progress and batch QA with `status = "completed"` after the final
task-level hash and row-count reconciliation. A successful completed process must not
be restarted merely to rediscover completion, because a new process can overwrite
current batch QA with a transient `running` state.

The scheduler must also stop within the service timeout while it is waiting
between polls. Use an interruptible event or equivalent wake-up mechanism; a
signal flag checked only after a restartable `sleep()` is insufficient.
Readiness process-count checks must match the exact scheduler command while
excluding the inspector command itself. Confirm a clean stop/restart probe
before enabling the watchdog for a materially revised scheduler.

Systemd readiness and `ExecStartPost` checks must call a versioned helper with
explicit argv parameters. Do not embed shell-quoted Python, JSON parsing, or
multi-layer inline programs in a unit. Validate the rendered unit with
`systemd-analyze verify`, then execute an installed-unit readiness probe before
enabling its scheduler or watchdog timers. If the selected manifest is already
terminal, the helper and successor service must return success without
restarting the finite scheduler. Terminal QA must separately record restart
counts and journal readiness/syntax failures so a control-plane restart loop
cannot be hidden by intact paid route files.

After every task in a finite manifest is terminal and its terminal evidence
has been captured, stop and disable every scheduler watchdog timer for that
manifest and clear obsolete failed successor/gate unit state. A watchdog that
continues polling a terminal manifest is a control-plane defect even when it
makes no paid requests. The final server-state check must show no enabled or
waiting project timer, no route worker process, and only intentionally retained
inactive units; preserve the historical journal and incident evidence before
cleaning the live unit state.

When the current scheduler has a registered live child, the state row must
report that live worker slot and PID rather than retaining the startup-only
message that an orphaned `running` progress file was reclassified as paused.
Transient diagnostic text must agree with `route_status`, even when it is not
used as the completion gate.
