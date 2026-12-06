# CitiCare Stage 3 — Data Load

Batch-only load of the **approved** Stage 2 transformation handover into the
CitiCare SQLite reporting warehouse.

The stage implements the checks, metadata, and acceptance rules in
`SQA_Pipeline_Documentation/CitiCare_Stage_3_Data_Load_Documentation.md`.

## What this stage does

1. Reads the approved handover from
   `Data_Pipelines/Transformation/output/<batch_id>/`.
2. Runs pre-load checks `L-PRE-01` … `L-PRE-12`.
3. Takes a verified pre-batch snapshot of the warehouse.
4. Stages the four CSV datasets inside the batch transaction.
5. Merges dimensions in parent order, then loads the two fact tables.
6. Runs post-load checks `L-POST-01` … `L-POST-12` and reconciles the batch.
7. Writes `etl_load_log` / `etl_batch_control`, publishes, and records audit
   evidence.

The load never re-extracts and never re-transforms data. Only the approved
Stage 2 output is consumed.

## Requirements

- Python 3.10 or newer.
- SQLite 3.37 or newer (the schema uses `STRICT` tables).
- No third-party packages; the stage uses only the standard library.

## Quick start

```powershell
cd Data_Pipelines\Loading

# Load an explicit approved batch
python run_load.py --batch BATCH_3d209da2

# Load the most recent APPROVED handover
python run_load.py

# Inspect loaded batches
python run_load.py --list

# Publish a batch that was held for manual review
python run_load.py --approve BATCH_3d209da2 --reviewer "data.quality"
```

The default warehouse is `Data_Pipelines/Loading/data/citicare_warehouse.db`.
Override it with `--db-path` or the `CITICARE_LOAD_DB_PATH` environment
variable.

## Exit codes

| Decision | Exit code | Meaning |
|---|---|---|
| `APPROVED` | 0 | Batch loaded, validated, and published |
| `MANUAL REVIEW` | 1 | Committed but held for an authorized reviewer |
| `REJECTED` | 2 | Critical check failed; transaction rolled back |
| `FAILED` | 3 | Execution error (retryable only for lock or I/O errors) |

## Layout

| Path | Purpose |
|---|---|
| `run_load.py` | CLI entry point and orchestration |
| `lod000_config.py` | Paths, target schema, constants, shared helpers |
| `lod001_precheck.py` | Handover reading, pre-load checks, snapshot/restore |
| `lod002_stage.py` | CSV to `stg_*` staging tables |
| `lod003_load.py` | SCD1/SCD2 dimension merges and fact upserts |
| `lod004_validate.py` | Post-load checks, reconciliation, acceptance decision |
| `lod005_finalize.py` | Load metadata, batch control, audit, publication |
| `data/` | SQLite warehouse (created on first run) |
| `snapshots/` | Pre-batch recovery points |
| `logs/` | `load.log`, `validate.log`, `handover.log`, `audit/<year>/` |
| `rejects/` | `etl_reject` extracts, one CSV per batch with rejections |

Operational folders are runtime output and are excluded from version control.

## Warehouse model

| Table | Type | Key |
|---|---|---|
| `stg_purok`, `stg_resident`, `stg_condition`, `stg_schedule` | Transient staging | Natural key |
| `dim_purok` | Dimension, SCD Type 1 | `purok_key` / `purok_id` |
| `dim_resident` | Dimension, SCD Type 2 | `resident_key` / `resident_id` |
| `dim_condition` | Dimension, SCD Type 1 | `condition_key` / `condition_name` |
| `fact_condition` | Fact | `condition_event_key` / `condition_id` |
| `fact_schedule` | Fact | `schedule_key` / `schedule_id` |
| `etl_batch_control` | Control | `batch_id` |
| `etl_load_log` | Log | `load_run_id`, `table_name` |
| `etl_reject` | Reject | `reject_id` |

Reporting views: `vw_current_resident`, `vw_schedule_detail`,
`vw_condition_detail`.

## Idempotency and reruns

- A `batch_id` already recorded as `APPROVED` or `SUCCESS` is blocked by
  `L-PRE-06`. A rerun requires `--force` and documented reviewer approval.
- `--force` restores the batch's pre-batch snapshot first, so SCD Type 2
  versions are never duplicated and no version gap remains.
- The staging tables are cleared at the start of each attempt.
- Fact rows are deleted by `batch_id` and then upserted on their natural key, so
  a rerun replaces rather than duplicates them.
- A blocked rerun never overwrites a published batch control row.

## Reconciliation

Every table must satisfy:

```
records_received = records_inserted + records_updated + records_unchanged + records_rejected
```

`records_unchanged` counts rows identical to the current warehouse state, so a
reload of unchanged data balances without inventing writes.

## Troubleshooting

| Symptom | Check |
|---|---|
| `HANDOVER_NOT_FOUND` | The batch directory has no `metadata.json`; wrong `--input-dir` |
| `PRECHECK_FAILED` from `L-PRE-03` | A CSV was edited; SHA-256 no longer matches `manifest.json` |
| `L-PRE-06` failure | The batch is already loaded; use `--list`, then `--force` only if approved |
| `SCHEMA_VERSION_MISMATCH` | The warehouse predates schema version 4; archive and rebuild it |
| `SQLITE_VERSION_UNSUPPORTED` | Upgrade to SQLite 3.37+ for `STRICT` tables |

See the Stage 3 documentation for the full check catalogue, metadata fields,
and acceptance rules.
