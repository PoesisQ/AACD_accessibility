# AAACDEIM Guidance Loading Index

This file is the canonical map for loading project rules. It prevents task execution from depending on chat history, memory, or a partial reading of `AGENTS.md`.

## Authority and Conflict Order

When guidance conflicts, follow this order:

1. Current user instruction, when it is safe and within repository policy.
2. `AGENTS.md` for repository-wide constraints and completion gates.
3. This index for required document-loading scope and document ownership.
4. The stage-specific document listed below.
5. A task ExecPlan for scope-specific decisions that do not conflict with higher-level rules.
6. `lessons_learned.md` for historical context; a lesson must be translated into a higher-level operational rule before it is mandatory.

If a conflict remains unresolved, stop the affected stage, record it in the active ExecPlan, and ask for direction rather than selecting a rule silently.

## Required Read Order

Before any implementation task, read:

1. `AGENTS.md`
2. This file
3. `.agent/plans/PLANS.md` when the task meets the ExecPlan threshold
4. The applicable stage documents below
5. The active ExecPlan, if one exists for the task

## Task-to-Document Map

| Task or stage | Must load | Must record |
| --- | --- | --- |
| Any non-trivial, multi-file, paid, long-running, multi-country, schema, or delivery task | `.agent/plans/PLANS.md`, the active plan, and `lessons_learned.md` | Active ExecPlan and plan-index entry |
| Station standardization, source merges, deduplication, or geocoding | `standardized_schemas.md`, `encoding_rules.md`, `pipeline_workflow.md` | Source/dedup QA, manifests, plan progress |
| Source discovery, source credentials, regional/global source tables, source coverage claims, or delivery source-table packaging | `source_inventory_rules.md`, `geospatial_asset_rules.md`, `pipeline_workflow.md`, `encoding_rules.md`, `progress_json_schema.md` | Source readiness matrix, regional table, global-master sync, source-inventory audit/QA, missing/excluded note |
| Country basemaps, ADM0/ADM1 boundaries, station-location asset storage, or visual inventory | `geospatial_asset_rules.md`, `pipeline_workflow.md`, `standardized_schemas.md`, `visualization_rules.md` | Boundary/location manifest, asset inventory, audit QA, plan progress |
| Simulated origins or nearest matching | `pipeline_workflow.md`, `progress_json_schema.md`, `standardized_schemas.md` | Progress/QA JSON, ADM0 containment evidence |
| Route provider, API keys, dry run, server scheduler, or rerun | `route_api_rules.md`, `progress_json_schema.md`, `pipeline_workflow.md` | Dry-run QA, key-pool metadata, scheduler manifest, plan progress |
| Time analysis, maps, replotting, or delivery results | `visualization_rules.md`, `standardized_schemas.md`, `progress_json_schema.md`, `pipeline_workflow.md` | Analysis QA, source audit, delivery manifest, plan progress |
| New failure, stale output, unexpected data loss, or rule gap | `lessons_learned.md` plus the affected operational document | Lesson entry and corresponding rule change |
| Documentation, templates, or workflow governance | All files in this index and `.agent/plans/` | Documentation audit QA and ExecPlan closure |

## Canonical Document Ownership

| File | Authority |
| --- | --- |
| `AGENTS.md` | Repository-wide constraints, safety gates, final delivery requirements |
| `pipeline_shared/docs/pipeline_workflow.md` | Detailed stages 0 through 6 and recovery workflow |
| `pipeline_shared/docs/standardized_schemas.md` | Canonical CSV fields, output filenames, and schema evolution |
| `pipeline_shared/docs/progress_json_schema.md` | Progress and QA JSON requirements |
| `pipeline_shared/docs/route_api_rules.md` | Route provider, key-pool, dry-run, server, and paid-API rules |
| `pipeline_shared/docs/visualization_rules.md` | Canonical visual outputs, map styling, and plot QA |
| `pipeline_shared/docs/encoding_rules.md` | Text/CSV encoding and normalization rules |
| `pipeline_shared/docs/lessons_learned.md` | Cumulative incidents and their linked safeguards |
| `pipeline_shared/docs/geospatial_asset_rules.md` | Boundary, station-location, geocoding, and visual-asset storage rules |
| `pipeline_shared/docs/source_inventory_rules.md` | Positive source evidence, credential readiness, regional/global source tables, synchronization, audit, and delivery packaging |
| `全球分区国家清单_整合版.md` | Repository-wide roll-up of evidence-validated regional station-location source tables |
| `.agent/plans/PLANS.md` | ExecPlan threshold, structure, lifecycle, and closure rules |
| `.agent/plans/INDEX.md` | Current active/completed/blocked plan registry |

## Required Plan Linkage

For a task that requires an ExecPlan, write its repository-relative path in:

- the plan index;
- relevant progress and QA JSON as `exec_plan_path` when scripts are created or materially modified;
- delivery notes or source audits when the task changes delivery outputs;
- the final task report.

Existing legacy JSON is not retroactively invalid solely because it lacks `exec_plan_path`; newly created or materially revised long-running scripts must support it.

## Self-Audit

Run this after changing any canonical guidance, template, or plan-lifecycle file:

    uv run python pipeline_shared/validate_guidance_docs.py

The validator checks the canonical file set, required cross-references, known obsolete map requirements, plan lifecycle files, and plan-index consistency. Its progress and QA outputs live under `pipeline_shared/logs/`.
