"""LOD-002: stage the approved handover inside the batch transaction.

Section 3.2 writes each CSV into its ``stg_*`` table before any dimension or
fact is touched. Staging is batch-scoped, so a rerun deletes its own rows and
never appends a second copy.
"""

from __future__ import annotations

import sqlite3

from lod000_config import (
    DATASETS,
    PROCESSING_ORDER,
    canonical_timestamp,
    normalize_text,
    row_hash,
    to_int,
)

STAGING_COLUMNS = {
    "stg_purok": ["purok_id", "name", "batch_id", "load_run_id", "staged_at", "row_hash"],
    "stg_resident": [
        "resident_id", "purok_id", "risk_level", "batch_id", "load_run_id",
        "staged_at", "row_hash",
    ],
    "stg_condition": [
        "condition_id", "resident_id", "condition_name", "created_at",
        "batch_id", "load_run_id", "staged_at", "row_hash",
    ],
    "stg_schedule": [
        "schedule_id", "resident_id", "schedule_date", "status",
        "batch_id", "load_run_id", "staged_at", "row_hash",
    ],
}


def _staging_row(name: str, row: dict, context: dict, staged_at: str) -> tuple:
    if name == "puroks":
        purok_id = to_int(row.get("purok_id"))
        purok_name = normalize_text(row.get("name"))
        return (
            purok_id, purok_name, context["batch_id"], context["load_run_id"],
            staged_at, row_hash(purok_name),
        )
    if name == "residents":
        resident_id = to_int(row.get("resident_id"))
        purok_id = to_int(row.get("purok_id"))
        risk_level = normalize_text(row.get("risk_level"))
        return (
            resident_id, purok_id, risk_level, context["batch_id"],
            context["load_run_id"], staged_at, row_hash(purok_id, risk_level),
        )
    if name == "resident_chronic_conditions":
        condition_id = to_int(row.get("condition_id"))
        resident_id = to_int(row.get("resident_id"))
        condition_name = normalize_text(row.get("condition_name"))
        created_at = normalize_text(row.get("created_at"))
        return (
            condition_id, resident_id, condition_name, created_at,
            context["batch_id"], context["load_run_id"], staged_at,
            row_hash(resident_id, condition_name, created_at),
        )

    schedule_id = to_int(row.get("schedule_id"))
    resident_id = to_int(row.get("resident_id"))
    schedule_date = normalize_text(row.get("date"))
    status = normalize_text(row.get("status"))
    return (
        schedule_id, resident_id, schedule_date, status, context["batch_id"],
        context["load_run_id"], staged_at,
        row_hash(resident_id, schedule_date, status),
    )


def stage_all(conn: sqlite3.Connection, records: dict, context: dict) -> dict:
    """Load the four CSV datasets into their staging tables.

    Staging is transient: every attempt clears the four tables first, so a new
    batch never collides with the natural-key primary keys of a prior batch.
    """
    staged_at = canonical_timestamp()
    metrics: dict[str, dict] = {}

    for name in PROCESSING_ORDER:
        spec = DATASETS[name]
        table = spec["staging_table"]
        columns = STAGING_COLUMNS[table]

        cleared = conn.execute(f"DELETE FROM {table}").rowcount
        rows = [
            _staging_row(name, row, context, staged_at)
            for row in records.get(name, [])
        ]
        if rows:
            placeholders = ", ".join("?" for _ in columns)
            conn.executemany(
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})",
                rows,
            )
        metrics[table] = {
            "records_received": len(rows),
            "records_inserted": len(rows),
            "records_updated": 0,
            "records_versions_inserted": 0,
            "records_rejected": 0,
            "rows_deleted_for_rerun": max(cleared, 0),
        }

    return metrics
