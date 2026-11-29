# Stage 3: Data Load Documentation

## CitiCare Health Data Analytics Pipeline

### Objective

The objective of the Data Load stage is to load the validated, transformed CitiCare dataset handed over by the Data Transformation stage into the target reporting warehouse, and to confirm that the loaded data is complete, accurate, traceable, and ready for reports, dashboards, and analysis.

# 1. Load Source and Target Specification

## 1.1 Load Input

The load reads the approved Transformation handover package. It never connects to the CitiCare PostgreSQL source and never reads the Extraction `data/input/` or `data/handover/` directories directly.

| Item | Specification |
|---|---|
| Input source | Approved Stage 2 Transformation handover (not the source database) |
| Input location | `Data_Pipelines/Transformation/output/<batch_id>/` |
| Input files | `puroks.csv`, `residents.csv`, `resident_chronic_conditions.csv`, `schedules.csv` |
| Handover metadata | `metadata.json` and `manifest.json` in the same batch directory |
| Validation evidence | `validation_report.json` in the same batch directory |
| Format | UTF-8 CSV plus JSON metadata |
| Transformation run ID | `metadata.json` → `run_id`, recorded as `transformation_run_id` |
| Parent extraction run ID | `metadata.json` → `parent_run_id`, retained for lineage |
| Batch ID | `metadata.json` → `batch_id` |
| Batch window | `metadata.json` → `batch_window` |
| Record counts | `metadata.json` → `records_output` per dataset |
| File integrity | `manifest.json` → `files.<dataset>.sha256` |
| Acceptance gate | Load starts only when `decision = APPROVED`, `handover_status = APPROVED`, and Stage 2 checks V-01 to V-10 are `PASS` |

The documented baseline batch is `BATCH_3d209da2`:

| Dataset | Rows received |
|---|---|
| `puroks` | 6 |
| `residents` | 14 |
| `resident_chronic_conditions` | 8 |
| `schedules` | 29 |
| **Total** | **57** |

The batch's `records_rejected` and `records_duplicates_excluded` belong to Stage 2 and are already excluded from the handover. They are **not** re-counted as load rejections.

## 1.2 Target System

| Item | Specification |
|---|---|
| Target name | CitiCare Reporting Warehouse |
| Purpose | Reporting and analytics database that serves resident, chronic-condition, schedule, and purok-level reporting |
| Database management system | SQLite 3.37 or later, accessed through the Python standard-library `sqlite3` module |
| Database file | `Data_Pipelines/Loading/data/citicare_warehouse.db` |
| Target schema | `warehouse` (logical) |
| Schema implementation | SQLite has no schema namespaces, so the logical schema is implemented with table prefixes: `stg_`, `dim_`, `fact_`, `etl_` |
| Journal mode | `WAL` with `synchronous = FULL` |
| Foreign keys | Enforced with `PRAGMA foreign_keys = ON` on every connection |
| Table mode | `STRICT` tables so declared column types are enforced |
| Schema version | `PRAGMA user_version = 4` |

The warehouse is a separate SQLite database from the CitiCare PostgreSQL source and from any Stage 2 working files. It is the only target written by this stage.

## 1.3 Load Method

| Item | Specification |
|---|---|
| Load tool | Python 3 |
| Supporting modules | `sqlite3`, `csv`, `json`, `hashlib`, `pathlib`, `shutil`, `datetime`, `time` |
| Load scripts | `lod000_config.py`, `lod001_precheck.py`, `lod002_stage.py`, `lod003_load.py`, `lod004_validate.py`, `lod005_finalize.py`, and the entry point `run_load.py` |
| Processing method | Monthly batch load of one approved transformation handover |
| Batch frequency and schedule | Monthly, triggered after the Transformation stage completes. The scheduled slot is the first day after the handover at **05:00 Asia/Manila**, and the load starts only when Stage 2 has written `handover_status = APPROVED`. A manual run is allowed with `py run_load.py --batch <batch_id>` |
| Write path | CSV → `stg_*` tables in the warehouse → dimension merge → fact insert |
| Write mechanism | Bulk `executemany` into staging, SQLite `INSERT ... ON CONFLICT DO UPDATE` (upsert) for dimensions, and `DELETE` by `batch_id` followed by `executemany` insert for facts |
| Transaction scope | One `BEGIN IMMEDIATE` transaction for the entire batch |
| Retry behavior | Up to 2 automatic retries with a 15-minute wait for transient lock or I/O errors only |

### Load Process

```text
Stage 2 approved handover
        |
        v
Pre-load validation (connection, schema, counts, duplicate batch)
        |
        v
Pre-batch snapshot of the warehouse
        |
        v
Stage into stg_purok, stg_resident, stg_condition, stg_schedule
        |
        v
Merge dimensions (dim_purok -> dim_resident -> dim_condition)
        |
        v
Insert facts (fact_condition, fact_schedule)
        |
        v
Post-load validation and reconciliation
        |
        v
Publish, log, and notify downstream users
```

### Batch Window and Timing

- The load addresses exactly one `batch_id` and one `batch_window`.
- The load must finish within **10 minutes** of its start timestamp.
- The expected duration for the current volume (57 rows) is under 30 seconds.
- A load that exceeds the limit is failed and rolled back rather than allowed to overlap the reporting window.

## 1.4 Load Scope

| Order | Target table | Source file | Load purpose |
|---|---|---|---|
| 1 | `stg_purok` | `puroks.csv` | Validate and hold purok rows before merge |
| 2 | `stg_resident` | `residents.csv` | Validate and hold resident rows before merge |
| 3 | `stg_condition` | `resident_chronic_conditions.csv` | Validate and hold condition rows before merge |
| 4 | `stg_schedule` | `schedules.csv` | Validate and hold schedule rows before insert |
| 5 | `dim_purok` | `stg_purok` | Populate the purok dimension |
| 6 | `dim_resident` | `stg_resident` | Populate the resident dimension with history |
| 7 | `dim_condition` | `stg_condition` | Populate the condition-name dimension |
| 8 | `fact_condition` | `stg_condition` | Load the chronic-condition event rows |
| 9 | `fact_schedule` | `stg_schedule` | Load the schedule event rows |
| 10 | `etl_batch_control`, `etl_load_log` | Load metadata | Record the batch outcome after validation |

Dimensions are always loaded before facts so foreign keys resolve. Staging tables are loaded before dimensions so a schema or type problem is detected before any warehouse row changes.

**Expected volume per batch:** 57 received rows: 20 unique dimension rows (6 puroks and 14 residents), 8 condition rows that feed both `dim_condition` and `fact_condition`, and 29 schedule rows that feed `fact_schedule`. The resulting fact volume is 37 rows (8 condition events and 29 schedule events).

The 10-minute budget and the 500 MB free-space floor are defined for the current volume and are re-checked against the measured growth of each batch.

## 1.5 Limitations and Assumptions

- SQLite permits **one writer at a time**. The load is the only writer during its transaction; report readers may continue on WAL connections.
- The database file must not live in a live OneDrive-synced folder during a load. If the project path is synced, the warehouse and snapshot directories must be excluded from sync or moved to local storage, because sync clients can lock or replace the file mid-transaction.
- SQLite has **no server-side roles, stored procedures, or logins**. Access control is enforced by operating-system file permissions and by opening report connections read-only.
- The load account is the Windows service account `CITICARE\svc_etl`. It has read access to the Stage 2 output directory and read/write access to `Data_Pipelines/Loading/data/`, `snapshots/`, and `logs/`. It has no access to the CitiCare PostgreSQL source. Passwords and keys are never written in this document.
- Only data with an approved Stage 2 handover is loaded. Late-arriving or corrected source records require a new approved Stage 2 batch; they are not pulled directly.
- The handover schema is fixed by the Stage 2 output contract. A schema difference is a failed pre-load check, not something the loader repairs.
- The dimensional layer is created in this stage because Stage 2 deliberately reserved it. Changing that model requires a schema-version increment and a documented migration.
- The warehouse grows with resident history. A full refresh is an explicit, approved operation, not part of the monthly incremental load.
- Load logs must not contain full resident or health record contents. Identifiers, counts, codes, and error reasons are sufficient.

---

# 2. Target Tables and Column Specification

## 2.1 Target Table Summary

| Table | Type | Primary key | Foreign keys | Match key | Key constraints | Purpose |
|---|---|---|---|---|---|---|
| `stg_purok` | Staging | `purok_id` | None | `purok_id` | PK, `batch_id` NOT NULL | Hold purok rows for the batch |
| `stg_resident` | Staging | `resident_id` | None (validated before merge) | `resident_id` | PK, `batch_id` NOT NULL | Hold resident rows for the batch |
| `stg_condition` | Staging | `condition_id` | None (validated before merge) | `condition_id` | PK, `batch_id` NOT NULL | Hold condition rows for the batch |
| `stg_schedule` | Staging | `schedule_id` | None (validated before insert) | `schedule_id` | PK, `batch_id` NOT NULL | Hold schedule rows for the batch |
| `dim_purok` | Dimension (SCD Type 1) | `purok_key` | None | `purok_id` | `purok_id` UNIQUE, NOT NULL | Purok attributes for reporting |
| `dim_resident` | Dimension (SCD Type 2) | `resident_key` | `purok_key` → `dim_purok` | `resident_id` | One current row per resident | Resident risk and purok history |
| `dim_condition` | Dimension (SCD Type 1) | `condition_key` | None | `condition_name` | `condition_name` UNIQUE, NOT NULL | Condition names for reporting |
| `fact_condition` | Fact | `condition_event_key` | `resident_key`, `condition_key` | `condition_id` | `condition_id` UNIQUE, NOT NULL | One row per chronic condition record |
| `fact_schedule` | Fact | `schedule_key` | `resident_key` | `schedule_id` | `schedule_id` UNIQUE, NOT NULL | One row per scheduled consultation |
| `etl_batch_control` | Control | `batch_id` | None | `batch_id` | PK | Batch publication state |
| `etl_load_log` | Audit | `load_run_id`, `table_name` | None | `batch_id`, `table_name` | Composite PK | Per-table load evidence |
| `etl_reject` | Audit | `reject_id` | None | `batch_id` | — | Records not written to the target |

## 2.2 Staging Tables

The four staging tables mirror the Stage 2 CSV columns exactly and add load-control columns. They are cleared at the start of every attempt, so they hold exactly one batch at a time.

| Column | Data type | Constraint | Purpose |
|---|---|---|---|
| `purok_id` / `resident_id` / `condition_id` / `schedule_id` | INTEGER | PRIMARY KEY | Natural key from the handover |
| Dataset columns | INTEGER, TEXT | NOT NULL, matching the Stage 2 contract | Business columns |
| `batch_id` | TEXT | NOT NULL | Batch that produced the staged row |
| `load_run_id` | TEXT | NOT NULL | Load attempt that staged the row |
| `staged_at` | TEXT | NOT NULL, ISO 8601 UTC | Time the row was staged |
| `row_hash` | TEXT | NOT NULL | SHA-256 of the staged business columns, used for change detection |

Staging tables exist so that CSV parsing, type conversion, and schema checks complete before any dimension or fact row is touched. Because staging is written inside the batch transaction, a rollback leaves no staged rows behind.

## 2.3 `dim_purok` (Dimension, SCD Type 1)

**Purpose:** Holds purok attributes used for barangay-level grouping and reporting.

| Column | Data type | Constraint | Purpose |
|---|---|---|---|
| `purok_key` | INTEGER | PRIMARY KEY AUTOINCREMENT | Surrogate key used by facts and resident history |
| `purok_id` | INTEGER | NOT NULL, UNIQUE | Natural key and match key from Stage 2 |
| `name` | TEXT | NOT NULL, `CHECK (length(trim(name)) > 0)` | Purok name |
| `is_active` | INTEGER | NOT NULL DEFAULT 1, `CHECK (is_active IN (0,1))` | Soft-delete flag; rows are never hard-deleted |
| `load_batch_id` | TEXT | NOT NULL | Batch that last changed the row |
| `first_loaded_at` | TEXT | NOT NULL | First load timestamp |
| `last_updated_at` | TEXT | NOT NULL | Last change timestamp |

**Load dependency columns:** match key `purok_id`, batch column `load_batch_id`, and the SCD Type 1 overwrite columns `name` and `is_active`.

**Reason for inclusion:** Puroks are the parent of residents and the grouping level for community reporting. A stable surrogate key lets resident history survive a purok rename.

## 2.4 `dim_resident` (Dimension, SCD Type 2)

**Purpose:** Holds resident risk level and purok assignment with full change history, so a report can show the risk level that was current at any point in time.

| Column | Data type | Constraint | Purpose |
|---|---|---|---|
| `resident_key` | INTEGER | PRIMARY KEY AUTOINCREMENT | Surrogate key used by facts |
| `resident_id` | INTEGER | NOT NULL | Natural key and match key from Stage 2 |
| `purok_id` | INTEGER | NOT NULL | Natural purok reference, retained for lineage and change detection |
| `purok_key` | INTEGER | NOT NULL, REFERENCES `dim_purok(purok_key)` | Warehouse purok reference |
| `risk_level` | TEXT | NOT NULL, `CHECK (risk_level IN ('LOW','MODERATE','HIGH','CRITICAL'))` | Approved resident risk code |
| `effective_from` | TEXT | NOT NULL, ISO 8601 UTC | Start of the version's validity |
| `effective_to` | TEXT | NULL, ISO 8601 UTC | End of validity; `NULL` only for the current version |
| `is_current` | INTEGER | NOT NULL DEFAULT 1, `CHECK (is_current IN (0,1))` | Current-version flag |
| `row_hash` | TEXT | NOT NULL | SHA-256 of `purok_id` and `risk_level`, used to detect real changes |
| `load_batch_id` | TEXT | NOT NULL | Batch that created the version |
| `loaded_at` | TEXT | NOT NULL | Version creation timestamp |

**Indexes and constraints:**

- `CREATE UNIQUE INDEX ux_dim_resident_current ON dim_resident (resident_id) WHERE is_current = 1;` guarantees exactly one current row per resident.
- `CREATE UNIQUE INDEX ux_dim_resident_version ON dim_resident (resident_id, effective_from);` prevents duplicate version start times.
- `CREATE INDEX ix_dim_resident_purok ON dim_resident (purok_key);`
- `CHECK (effective_to IS NULL OR effective_to > effective_from)`

All `effective_from` and `effective_to` values use the canonical `YYYY-MM-DDTHH:MM:SS.ffffffZ` form, so SQLite's text comparison is chronologically correct.

**Load dependency columns:** match key `resident_id`, change key `row_hash`, batch column `load_batch_id`, and history columns `effective_from`, `effective_to`, and `is_current`.

**Reason for inclusion:** Risk level and purok assignment change over time. SCD Type 2 preserves the history needed for trend analysis while keeping a single current row for operational reports.

## 2.5 `dim_condition` (Dimension, SCD Type 1)

**Purpose:** Holds the standardized condition names used to group chronic-condition events.

| Column | Data type | Constraint | Purpose |
|---|---|---|---|
| `condition_key` | INTEGER | PRIMARY KEY AUTOINCREMENT | Surrogate key used by `fact_condition` |
| `condition_name` | TEXT | NOT NULL, UNIQUE, `CHECK (length(trim(condition_name)) > 0)` | Standardized condition name and match key |
| `is_active` | INTEGER | NOT NULL DEFAULT 1, `CHECK (is_active IN (0,1))` | Soft-delete flag |
| `load_batch_id` | TEXT | NOT NULL | Batch that last changed the row |
| `first_loaded_at` | TEXT | NOT NULL | First load timestamp |
| `last_updated_at` | TEXT | NOT NULL | Last change timestamp |

**Load dependency columns:** match key `condition_name`, batch column `load_batch_id`.

**Reason for inclusion:** Condition names repeat across residents and batches. A small SCD Type 1 dimension keeps the fact table compact and makes condition-level counts stable.

## 2.6 `fact_condition` (Fact)

**Purpose:** One row per chronic-condition record received in the batch.

| Column | Data type | Constraint | Purpose |
|---|---|---|---|
| `condition_event_key` | INTEGER | PRIMARY KEY AUTOINCREMENT | Surrogate event key |
| `condition_id` | INTEGER | NOT NULL, UNIQUE | Natural key and idempotency key from Stage 2 |
| `resident_key` | INTEGER | NOT NULL, REFERENCES `dim_resident(resident_key)` | Resident who has the condition |
| `condition_key` | INTEGER | NOT NULL, REFERENCES `dim_condition(condition_key)` | Condition name reference |
| `recorded_at` | TEXT | NOT NULL, ISO 8601 UTC | Time the condition was recorded |
| `batch_id` | TEXT | NOT NULL | Batch that loaded the row; used for rerun deletion |
| `loaded_at` | TEXT | NOT NULL | Load timestamp |

**Indexes:** `ix_fact_condition_batch (batch_id)`, `ix_fact_condition_resident (resident_key)`, `ix_fact_condition_condition (condition_key)`.

**Grain:** one row per `condition_id`. The natural key is unique, so a rerun cannot duplicate an event.

**Load dependency columns:** match key `condition_id`, batch column `batch_id`, and `loaded_at` for lineage.

**Reason for inclusion:** Chronic-condition events are a primary reporting subject and require resident and condition context.

## 2.7 `fact_schedule` (Fact)

**Purpose:** One row per scheduled consultation received in the batch.

| Column | Data type | Constraint | Purpose |
|---|---|---|---|
| `schedule_key` | INTEGER | PRIMARY KEY AUTOINCREMENT | Surrogate event key |
| `schedule_id` | INTEGER | NOT NULL, UNIQUE | Natural key and idempotency key from Stage 2 |
| `resident_key` | INTEGER | NOT NULL, REFERENCES `dim_resident(resident_key)` | Resident associated with the schedule |
| `schedule_date` | TEXT | NOT NULL, ISO 8601 date | Date of the consultation |
| `status` | TEXT | NOT NULL, `CHECK (status IN ('COMPLETED','MISSED','CANCELLED'))` | Consultation status |
| `batch_id` | TEXT | NOT NULL | Batch that loaded the row; used for rerun deletion |
| `loaded_at` | TEXT | NOT NULL | Load timestamp |

**Indexes:** `ix_fact_schedule_batch (batch_id)`, `ix_fact_schedule_resident (resident_key)`, `ix_fact_schedule_date_status (schedule_date, status)`.

**Grain:** one row per `schedule_id`.

**Load dependency columns:** match key `schedule_id`, batch column `batch_id`, and `loaded_at` for lineage.

**Reason for inclusion:** Schedule events drive missed-visit and follow-up reporting. Keeping the natural key unique makes the delete-by-batch rerun safe and the aggregate reconciliation exact.

## 2.8 Control and Audit Tables

| Table | Important columns | Purpose |
|---|---|---|
| `etl_batch_control` | `batch_id` (PK), `transformation_run_id`, `load_run_id`, `batch_window`, `final_status`, `published`, `published_at` | Prevents duplicate publication and records the batch's final state |
| `etl_load_log` | `load_run_id`, `transformation_run_id`, `batch_id`, `table_name`, `load_type`, `load_start_ts`, `load_end_ts`, `load_duration_sec`, `records_received`, `records_inserted`, `records_updated`, `records_unchanged`, `records_versions_inserted`, `records_rejected`, `status`, `pre_load_result`, `post_load_result`, `error_code`, `error_message`, `load_code_version`, `db_path`, `snapshot_path`, `transaction_id` | Per-table evidence for monitoring, audit, lineage, and recovery |
| `etl_reject` | `reject_id` (PK), `load_run_id`, `batch_id`, `table_name`, `source_pk`, `column_name`, `raw_value`, `reason_code`, `reason`, `rejected_at` | Records that could not be written to the warehouse |

`raw_value` is limited to the failing field and truncated to 200 characters. Full resident rows are never copied into an audit table. These control and audit tables are included because duplicate-batch prevention, publication state, per-table load evidence, and rejected-row traceability cannot be demonstrated from the warehouse data alone.

## 2.9 Target Relationships

| Relationship | Cardinality | Enforcement |
|---|---|---|
| `dim_purok` → `dim_resident` | One purok to many resident versions | `dim_resident.purok_key` foreign key |
| `dim_resident` → `fact_condition` | One resident version to many condition events | `fact_condition.resident_key` foreign key |
| `dim_condition` → `fact_condition` | One condition to many condition events | `fact_condition.condition_key` foreign key |
| `dim_resident` → `fact_schedule` | One resident version to many schedules | `fact_schedule.resident_key` foreign key |

Unknown members `purok_key = -1`, `resident_key = -1`, and `condition_key = -1` are seeded during schema creation so a foreign key can always be satisfied and an unmatched row can be flagged instead of failing the whole batch.

---

# 3. Load Strategy and Rules

## 3.1 Load Strategy Summary

| Table | Load type | Write logic | Match key | On failure |
|---|---|---|---|---|
| `stg_purok` | Incremental (batch-scoped) | Delete by `batch_id`, insert only | `purok_id` | Roll back transaction, stop batch |
| `stg_resident` | Incremental (batch-scoped) | Delete by `batch_id`, insert only | `resident_id` | Roll back transaction, stop batch |
| `stg_condition` | Incremental (batch-scoped) | Delete by `batch_id`, insert only | `condition_id` | Roll back transaction, stop batch |
| `stg_schedule` | Incremental (batch-scoped) | Delete by `batch_id`, insert only | `schedule_id` | Roll back transaction, stop batch |
| `dim_purok` | Incremental | Upsert (SCD Type 1) | `purok_id` | Roll back transaction, stop batch |
| `dim_resident` | Incremental | Upsert with close-and-insert (SCD Type 2) | `resident_id` + `row_hash` | Roll back transaction, stop batch |
| `dim_condition` | Incremental | Upsert (SCD Type 1) | `condition_name` | Roll back transaction, stop batch |
| `fact_condition` | Incremental | Delete by `batch_id`, insert | `condition_id` | Roll back transaction, stop batch |
| `fact_schedule` | Incremental | Delete by `batch_id`, insert | `schedule_id` | Roll back transaction, stop batch |

## 3.2 Write Logic

1. Read and validate the handover, then stream each CSV into its staging table with `executemany`.
2. Merge `stg_purok` into `dim_purok` with an upsert on `purok_id`. A purok that reappears after being marked inactive is reactivated.
3. Merge `stg_resident` into `dim_resident`:
   - If no row exists for `resident_id`, insert a current version.
   - If a current row exists and `row_hash` is unchanged, update nothing.
   - If a current row exists and `row_hash` changed, close it with `effective_to = batch_timestamp` and `is_current = 0`, then insert a new current version.
4. Merge `stg_condition` into `dim_condition` with an upsert on `condition_name`.
5. Delete `fact_condition` and `fact_schedule` rows for the batch, then upsert the batch rows on their natural keys (`condition_id`, `schedule_id`).
6. Write `etl_load_log` rows and update `etl_batch_control`.

SQLite upsert pattern used for SCD Type 1 dimensions:

```sql
INSERT INTO dim_purok (purok_id, name, is_active, load_batch_id, first_loaded_at, last_updated_at)
VALUES (?, ?, 1, ?, ?, ?)
ON CONFLICT (purok_id) DO UPDATE SET
  name = excluded.name,
  is_active = 1,
  load_batch_id = excluded.load_batch_id,
  last_updated_at = excluded.last_updated_at
WHERE dim_purok.name IS NOT excluded.name
   OR dim_purok.is_active <> 1;
```

## 3.3 Handling of Changing Data

- **SCD Type 1 (`dim_purok`, `dim_condition`):** the existing row is overwritten in place. No history is retained for these attributes.
- **SCD Type 2 (`dim_resident`):** a changed `purok_id` or `risk_level` closes the current version and inserts a new one. Unchanged residents produce no new version.
- **Soft deletes:** `is_active = 0` marks a purok or condition name withdrawn from reporting. Rows are never hard-deleted because facts and older resident versions still reference them. This stage reactivates a returning row but never deactivates on its own, because an incremental window does not prove that a row was withdrawn. Deactivation requires an approved full-refresh instruction and is recorded as a separate reviewed action.
- **Residents absent from a batch:** absence is not treated as deletion, because an incremental window can omit a resident. The current version stays open. A confirmed deletion is closed with `effective_to` and `is_current = 0` by a reviewed action, not inferred by this stage.
- **Late-arriving records:** the load does not re-window data. A record that arrives in a later approved Stage 2 batch is loaded normally and flagged `LATE_ARRIVING` when its `recorded_at` or `schedule_date` falls before the batch window. The flag is non-critical.
- **Handover schema differs from the target:** the batch is rejected before any write. The loader does not alter, cast, or guess missing columns.
- **Unknown dimension member:** a fact with no matching dimension row is loaded against the `-1` Unknown member and flagged `ORPHAN_DIMENSION` for review. The row is not silently dropped, so record reconciliation still holds.

## 3.4 Load Order and Dependencies

- Parent dimensions are always loaded before child facts: `dim_purok` → `dim_resident` → `dim_condition` → `fact_condition` → `fact_schedule`.
- A resident whose `purok_id` has no `dim_purok` row is loaded against the Unknown purok member and flagged.
- A fact that cannot resolve its resident or condition is loaded against the Unknown member and flagged, never left with a dangling key.
- Foreign keys are checked with `PRAGMA foreign_key_check` after the fact load and before commit.
- The batch is not committed until every parent row needed by its facts exists.

## 3.5 Transaction and Rollback Handling

- The whole batch is loaded in **one** `BEGIN IMMEDIATE` transaction on one connection. Staging, dimensions, facts, and log rows commit together.
- `BEGIN IMMEDIATE` acquires the write lock at the start, so the load fails fast instead of half-running against a locked database.
- Any critical error triggers `ROLLBACK`. Because staging and warehouse writes share the transaction, no partial batch remains.
- If the process crashes, SQLite's WAL recovery discards the uncommitted transaction on the next open.
- Post-load validation runs **inside** the open transaction, so a critical post-load failure is rolled back rather than committed. The pre-batch snapshot stays available for a forced rerun.
- The load connection runs with `isolation_level = None`, and every write is wrapped in an explicit `BEGIN IMMEDIATE` … `COMMIT` or `ROLLBACK`.

## 3.6 Rerun and Idempotency

Running the same batch twice must not create duplicates or inflate counts.

1. **Duplicate batch check:** a `batch_id` already recorded as `APPROVED` or `SUCCESS`, or already published, stops the run. A rerun requires `--force` and documented reviewer approval. A prior `FAILED` or `REJECTED` attempt that was never published may be retried.
2. **Staging reset:** every staging table is cleared (`DELETE FROM stg_*`) before staging, so a new batch never collides with the natural-key primary keys of a prior batch.
3. **Fact reset:** `DELETE FROM fact_condition WHERE batch_id = :batch_id` and `DELETE FROM fact_schedule WHERE batch_id = :batch_id` before insert. Fact natural keys are also `UNIQUE`, giving a second layer of protection.
4. **SCD Type 1 reset:** the upsert on the natural key leaves exactly one row per purok or condition name.
5. **SCD Type 2 reset:** the pre-batch snapshot is restored before a forced rerun, so versions closed or opened by the failed attempt are not duplicated and no version gap remains.
6. **Log history:** each attempt receives a new `load_run_id`, so retries are preserved as separate `etl_load_log` rows and the successful attempt is identifiable by `status = SUCCESS`. Log rows are never overwritten, because the retry evidence must remain auditable.

**Idempotency proof for acceptance:** after a second identical run, `COUNT(*)` for each fact table, the number of current resident versions, and every aggregate in Section 5 remain unchanged.

---

# 4. Pre-Load Validation Checks

Pre-load checks confirm that the target and the incoming handover are ready before any row is written.

| Check ID | Check name | Target | Purpose | Validation criteria | Severity |
|---|---|---|---|---|---|
| L-PRE-01 | Target connection and write permission | `citicare_warehouse.db` and its directory | Ensure the load can open the database and write | Connection opens within 10 seconds; `PRAGMA quick_check` returns `ok`; a test write in a rolled-back transaction succeeds; the service account can create the snapshot file | Critical |
| L-PRE-02 | Handover status | `metadata.json` | Load approved data only | `decision = APPROVED`, `handover_status = APPROVED`, and V-01 to V-10 are all `PASS` | Critical |
| L-PRE-03 | Handover completeness and integrity | Batch directory and `manifest.json` | Prevent loading a missing or altered file | All 4 CSVs, `metadata.json`, and `manifest.json` exist; each CSV is readable UTF-8; every file's SHA-256 matches `manifest.json` | Critical |
| L-PRE-04 | Schema match | All staging tables | Prevent type or column errors | Required columns exist with the expected names and types; no required column is missing; unexpected columns are reported | Critical |
| L-PRE-05 | Input record count match | Handover counts vs `manifest.json` and CSV rows | Confirm nothing was lost before loading | Per dataset, CSV data-row count equals `records_output` and the manifest row count; batch total = 57 | Critical |
| L-PRE-06 | Duplicate batch check | `etl_batch_control.batch_id` | Avoid loading the same batch twice | No row for the batch is `APPROVED`/`SUCCESS` or published; a prior `FAILED` or `REJECTED` attempt is allowed; `--force` restores the pre-batch snapshot and is refused if a later batch is already loaded | Critical |
| L-PRE-07 | Target schema version | `PRAGMA user_version` and `sqlite_master` | Prevent loading into an incompatible warehouse | `user_version = 4`; every expected table, index, and seeded Unknown member exists | Critical |
| L-PRE-08 | Storage availability | Database volume and snapshot directory | Prevent a partial load caused by a full disk | At least 500 MB free, or twice the current database size, whichever is greater; estimated batch growth fits | Critical |
| L-PRE-09 | Pre-batch snapshot | `Data_Pipelines/Loading/snapshots/` | Provide a recovery point | Snapshot is created with the SQLite backup API, `PRAGMA integrity_check` on the copy returns `ok`, and the path is recorded. The check is skipped when an earlier critical failure already stops the load, so no orphan snapshot is left behind | Critical |
| L-PRE-10 | Stale batch state | `stg_*` and `etl_load_log` | Prevent mixing attempts | No staged row exists whose `batch_id` has no `etl_batch_control` record; no second load process holds the write lock | Critical |
| L-PRE-11 | Clock and timezone | Load host | Keep timestamps consistent | Host clock is synchronized and timestamps are written in UTC | Non-critical |
| L-PRE-12 | WAL size | `-wal` file | Avoid an oversized journal during load | WAL is below 50 MB after a checkpoint; otherwise checkpoint before starting | Non-critical |

A failed **Critical** check stops the load before the transaction opens. A failed **Non-critical** check records a `WARNING`, allows the load, and routes the batch to manual review.

The required considerations are covered as follows: target connection and write permission (L-PRE-01), target tables and columns match the data contract (L-PRE-04), handover status APPROVED (L-PRE-02), input counts match handover metadata (L-PRE-05), sufficient storage (L-PRE-08), and duplicate batch check (L-PRE-06).

---

# 5. Post-Load Validation and Reconciliation

Post-load checks confirm that the warehouse contains exactly the approved batch and that no record was lost, duplicated, or orphaned. No new cleaning or business transformation is performed here.

| Check ID | Check name | Target | Purpose | Validation criteria | Severity |
|---|---|---|---|---|---|
| L-POST-01 | Record reconciliation | All target tables | Detect lost or extra records | Per table: `records_received = records_inserted + records_updated + records_unchanged + records_rejected`. Batch total received = 57 | Critical |
| L-POST-02 | Batch row count | `fact_condition`, `fact_schedule` | Confirm the full batch is present | `fact_condition` rows for `batch_id` = 8; `fact_schedule` rows for `batch_id` = 29 | Critical |
| L-POST-03 | Primary-key uniqueness | Fact natural keys and dimension surrogate keys | Prevent duplicates | Duplicate `condition_id`, `schedule_id`, `purok_key`, `condition_key`, and `resident_key` count = 0; one current `dim_resident` row per `resident_id` | Critical |
| L-POST-04 | Referential integrity | All foreign keys | Prevent orphan facts | `PRAGMA foreign_key_check` returns 0 rows; every fact `resident_key` and `condition_key` exists; every `dim_resident.purok_key` exists | Critical |
| L-POST-05 | Required columns not null | All target tables | Confirm mandatory values are present | Null count = 0 in every NOT NULL column, including `resident_id`, `purok_id`, `risk_level`, `schedule_id`, `schedule_date`, and `status` | Critical |
| L-POST-06 | Aggregate reconciliation | `fact_schedule.status`, `dim_resident.risk_level`, purok distribution | Confirm no value loss | Status counts, risk-level counts, and purok counts for the loaded keys equal the handover distribution; total counts match | Critical |
| L-POST-07 | SCD Type 2 history integrity | `dim_resident` | Confirm valid history | No overlapping periods per `resident_id`; exactly one `is_current = 1` row; every `effective_to > effective_from`; no version left open except the current one | Critical |
| L-POST-08 | Load completion and errors | Transaction and WAL | Detect interruption | One open batch transaction is ready for its single commit; `PRAGMA integrity_check` returns `ok`; `etl_load_log` shows no unexpected errors | Critical |
| L-POST-09 | Rejection reconciliation | `etl_reject` | Ensure no silent drop | `COUNT(*)` in `etl_reject` for the batch equals `records_rejected` in `etl_load_log`; every rejected row has a reason code | Critical |
| L-POST-10 | Publication state | `etl_batch_control` | Confirm the batch is safe to publish | Batch is unpublished until all critical checks pass; `published = 1` only after acceptance | Critical |
| L-POST-11 | WAL and file size | `-wal` and database file | Keep the warehouse maintainable | WAL checkpoint succeeds; database growth is within the estimated batch growth | Non-critical |
| L-POST-12 | Late-arriving and unknown-member flags | Fact rows | Identify data that needs review | Every `LATE_ARRIVING` or `ORPHAN_DIMENSION` row is listed with its key; count is reported | Non-critical |

### Reconciliation Rules

- `records_received` is the number of rows in the approved handover for that dataset, not the number read from the source.
- The batch total is counted **once** from the four staging tables (57). Per-table dimension and fact counts are reported separately and are not summed into the batch total, because the 8 condition rows feed both `dim_condition` and `fact_condition`.
- `records_unchanged` counts rows that already match the current warehouse state, so a reload of unchanged data reconciles without inventing writes.
- For facts, rows are deleted by `batch_id` and then upserted on their natural key. A rerun of the same batch re-inserts its rows; a natural key already owned by another batch is moved to the newer batch and counted as `records_updated`.
- For `dim_resident`, a changed resident produces a new version. `records_updated` counts the natural key once, while `records_versions_inserted` records the extra version row for diagnostic purposes. An unchanged resident is counted in `records_unchanged` and writes no row.
- Stage 2 `records_rejected` and `records_duplicates_excluded` are already absent from the handover and are not added to load rejections.
- No row may be silently dropped: every handover row ends as inserted, updated, or rejected with a reason.
- Aggregate checks use counts because the approved CitiCare contract has no numeric business measure. Stage 2 rule S-08 leaves numeric measures out of scope, so no monetary sum is reconciled.
- Referential checks use `PRAGMA foreign_key_check` plus explicit joins for the batch.

**Scope limitation:** This stage does not clean, standardize, reclassify, or derive new business values. Any issue found after loading is reported and handled under Section 8, not corrected in place.

---