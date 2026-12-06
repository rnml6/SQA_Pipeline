"""LOD-003: merge dimensions and load facts inside the batch transaction.

Section 3 defines the write logic:

* SCD Type 1 upsert for ``dim_purok`` and ``dim_condition``
* SCD Type 2 close-and-insert for ``dim_resident``
* delete-by-batch plus natural-key upsert for both fact tables

Rows that cannot be written are isolated into ``etl_reject`` instead of
aborting the whole batch. The batch still fails its critical post-load checks
when any row is rejected.
"""

from __future__ import annotations

import sqlite3

from lod000_config import (
    UNKNOWN_KEY,
    canonical_timestamp,
    row_hash,
)


def _now() -> str:
    return canonical_timestamp()


def _reject(conn: sqlite3.Connection, context: dict, table: str, source_pk: object,
            reason_code: str, reason: str) -> None:
    conn.execute(
        """
        INSERT INTO etl_reject
            (load_run_id, batch_id, table_name, source_pk, column_name,
             raw_value, reason_code, reason, rejected_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            context["load_run_id"], context["batch_id"], table,
            "" if source_pk is None else str(source_pk), None, None,
            reason_code, str(reason)[:500], _now(),
        ),
    )


def _existing_keys(conn: sqlite3.Connection, table: str, column: str,
                   values: list) -> set:
    if not values:
        return set()
    placeholders = ", ".join("?" for _ in values)
    return {
        row[0] for row in conn.execute(
            f"SELECT {column} FROM {table} WHERE {column} IN ({placeholders})",
            tuple(values),
        )
    }


def _upsert_with_counts(conn: sqlite3.Connection, sql: str, rows: list[tuple],
                        existing: set, pk_index: int, context: dict, table: str) -> tuple:
    """Bulk upsert, falling back to row-by-row isolation on a constraint error."""
    inserted = updated = 0
    rejects: list[dict] = []
    if not rows:
        return inserted, updated, rejects

    conn.execute("SAVEPOINT bulk_rows")
    try:
        conn.executemany(sql, rows)
        conn.execute("RELEASE bulk_rows")
        for row in rows:
            if row[pk_index] in existing:
                updated += 1
            else:
                inserted += 1
        return inserted, updated, rejects
    except sqlite3.DatabaseError:
        conn.execute("ROLLBACK TO bulk_rows")
        conn.execute("RELEASE bulk_rows")

    for row in rows:
        try:
            conn.execute(sql, row)
            if row[pk_index] in existing:
                updated += 1
            else:
                inserted += 1
        except sqlite3.DatabaseError as exc:
            pk = row[pk_index]
            rejects.append({
                "table": table,
                "source_pk": pk,
                "reason_code": "CONSTRAINT_VIOLATION",
                "detail": str(exc),
            })
            _reject(conn, context, table, pk, "CONSTRAINT_VIOLATION", exc)
    return inserted, updated, rejects


def _dim_purok(conn: sqlite3.Connection, context: dict, warnings: list[dict]) -> dict:
    staged = list(conn.execute(
        "SELECT * FROM stg_purok WHERE batch_id = ? ORDER BY purok_id",
        (context["batch_id"],),
    ))
    now = _now()
    inserted = updated = unchanged = rejected = 0

    for row in staged:
        conn.execute("SAVEPOINT purok_row")
        try:
            before = conn.execute(
                "SELECT name, is_active FROM dim_purok WHERE purok_id = ?",
                (row["purok_id"],),
            ).fetchone()
            conn.execute(
                """
                INSERT INTO dim_purok
                    (purok_id, name, is_active, load_batch_id,
                     first_loaded_at, last_updated_at)
                VALUES (?, ?, 1, ?, ?, ?)
                ON CONFLICT (purok_id) DO UPDATE SET
                    name = excluded.name,
                    is_active = 1,
                    load_batch_id = excluded.load_batch_id,
                    last_updated_at = excluded.last_updated_at
                WHERE dim_purok.name IS NOT excluded.name
                   OR dim_purok.is_active <> 1
                """,
                (
                    row["purok_id"], row["name"], context["batch_id"], now, now,
                ),
            )
            conn.execute("RELEASE purok_row")
            if before is None:
                inserted += 1
            elif before["name"] != row["name"] or before["is_active"] != 1:
                updated += 1
            else:
                unchanged += 1
        except sqlite3.DatabaseError as exc:
            conn.execute("ROLLBACK TO purok_row")
            conn.execute("RELEASE purok_row")
            rejected += 1
            warnings.append({
                "table": "dim_purok",
                "source_pk": row["purok_id"],
                "reason_code": "CONSTRAINT_VIOLATION",
                "detail": str(exc),
            })
            _reject(conn, context, "dim_purok", row["purok_id"],
                    "CONSTRAINT_VIOLATION", exc)

    return {
        "records_received": len(staged),
        "records_inserted": inserted,
        "records_updated": updated,
        "records_unchanged": unchanged,
        "records_versions_inserted": 0,
        "records_rejected": rejected,
        "rows_deleted_for_rerun": 0,
        "data_rows_received": len(staged),
    }


def _purok_map(conn: sqlite3.Connection) -> dict:
    return {
        row["purok_id"]: row["purok_key"]
        for row in conn.execute("SELECT purok_id, purok_key FROM dim_purok")
    }


def _dim_resident(conn: sqlite3.Connection, context: dict, warnings: list[dict]) -> dict:
    staged = list(conn.execute(
        "SELECT * FROM stg_resident WHERE batch_id = ? ORDER BY resident_id",
        (context["batch_id"],),
    ))
    puroks = _purok_map(conn)
    batch_ts = context["batch_ts"]
    loaded_at = _now()
    inserted = updated = unchanged = versions = rejected = 0

    for row in staged:
        purok_key = puroks.get(row["purok_id"], UNKNOWN_KEY)
        if purok_key == UNKNOWN_KEY and row["purok_id"] != UNKNOWN_KEY:
            warnings.append({
                "table": "dim_resident",
                "source_pk": row["resident_id"],
                "reason_code": "ORPHAN_PUROK",
                "detail": f"purok_id={row['purok_id']} is not in dim_purok",
            })

        current = conn.execute(
            """
            SELECT resident_key, purok_key, risk_level, row_hash
            FROM dim_resident
            WHERE resident_id = ? AND is_current = 1
            """,
            (row["resident_id"],),
        ).fetchone()

        if current is not None and current["row_hash"] == row["row_hash"] \
                and current["purok_key"] == purok_key:
            unchanged += 1
            continue

        is_new = current is None
        conn.execute("SAVEPOINT resident_row")
        try:
            if current is not None:
                conn.execute(
                    """
                    UPDATE dim_resident
                    SET effective_to = ?, is_current = 0, closed_by_batch_id = ?
                    WHERE resident_key = ?
                    """,
                    (batch_ts, context["batch_id"], current["resident_key"]),
                )

            conn.execute(
                """
                INSERT INTO dim_resident
                    (resident_id, purok_id, purok_key, risk_level,
                     effective_from, effective_to, is_current, row_hash,
                     load_batch_id, closed_by_batch_id, loaded_at)
                VALUES (?, ?, ?, ?, ?, NULL, 1, ?, ?, NULL, ?)
                """,
                (
                    row["resident_id"], row["purok_id"], purok_key,
                    row["risk_level"], batch_ts, row_hash(row["purok_id"],
                                                          row["risk_level"]),
                    context["batch_id"], loaded_at,
                ),
            )
            conn.execute("RELEASE resident_row")
            if is_new:
                inserted += 1
            else:
                updated += 1
            versions += 1
        except sqlite3.DatabaseError as exc:
            conn.execute("ROLLBACK TO resident_row")
            conn.execute("RELEASE resident_row")
            rejected += 1
            warnings.append({
                "table": "dim_resident",
                "source_pk": row["resident_id"],
                "reason_code": "CONSTRAINT_VIOLATION",
                "detail": str(exc),
            })
            _reject(conn, context, "dim_resident", row["resident_id"],
                    "CONSTRAINT_VIOLATION", exc)

    distinct_keys = len({row["resident_id"] for row in staged})
    return {
        "records_received": len(staged),
        "records_inserted": inserted,
        "records_updated": updated,
        "records_unchanged": unchanged,
        "records_versions_inserted": versions,
        "records_rejected": rejected,
        "rows_deleted_for_rerun": 0,
        "data_rows_received": len(staged),
        "data_rows_distinct": distinct_keys,
    }


def _resident_map(conn: sqlite3.Connection) -> dict:
    return {
        row["resident_id"]: row["resident_key"]
        for row in conn.execute(
            "SELECT resident_id, resident_key FROM dim_resident WHERE is_current = 1"
        )
    }


def _dim_condition(conn: sqlite3.Connection, context: dict,
                   warnings: list[dict]) -> dict:
    staged = list(conn.execute(
        "SELECT * FROM stg_condition WHERE batch_id = ? ORDER BY condition_id",
        (context["batch_id"],),
    ))
    now = _now()
    inserted = updated = unchanged = rejected = 0

    for row in staged:
        name = row["condition_name"]

        conn.execute("SAVEPOINT condition_row")
        try:
            before = conn.execute(
                "SELECT is_active FROM dim_condition WHERE condition_name = ?",
                (name,),
            ).fetchone()
            conn.execute(
                """
                INSERT INTO dim_condition
                    (condition_name, is_active, load_batch_id,
                     first_loaded_at, last_updated_at)
                VALUES (?, 1, ?, ?, ?)
                ON CONFLICT (condition_name) DO UPDATE SET
                    is_active = 1,
                    load_batch_id = excluded.load_batch_id,
                    last_updated_at = excluded.last_updated_at
                WHERE dim_condition.is_active <> 1
                """,
                (name, context["batch_id"], now, now),
            )
            conn.execute("RELEASE condition_row")
            if before is None:
                inserted += 1
            elif before["is_active"] != 1:
                updated += 1
            else:
                unchanged += 1
        except sqlite3.DatabaseError as exc:
            conn.execute("ROLLBACK TO condition_row")
            conn.execute("RELEASE condition_row")
            rejected += 1
            warnings.append({
                "table": "dim_condition",
                "source_pk": name,
                "reason_code": "CONSTRAINT_VIOLATION",
                "detail": str(exc),
            })
            _reject(conn, context, "dim_condition", name,
                    "CONSTRAINT_VIOLATION", exc)

    return {
        "records_received": len(staged),
        "records_inserted": inserted,
        "records_updated": updated,
        "records_unchanged": unchanged,
        "records_versions_inserted": 0,
        "records_rejected": rejected,
        "rows_deleted_for_rerun": 0,
        "data_rows_received": len(staged),
        "data_rows_distinct": len({row["condition_name"] for row in staged}),
    }


def _condition_map(conn: sqlite3.Connection) -> dict:
    return {
        row["condition_name"]: row["condition_key"]
        for row in conn.execute("SELECT condition_name, condition_key FROM dim_condition")
    }


def _fact_condition(conn: sqlite3.Connection, context: dict,
                    warnings: list[dict]) -> dict:
    staged = list(conn.execute(
        "SELECT * FROM stg_condition WHERE batch_id = ? ORDER BY condition_id",
        (context["batch_id"],),
    ))
    residents = _resident_map(conn)
    conditions = _condition_map(conn)
    loaded_at = _now()

    deleted = conn.execute(
        "DELETE FROM fact_condition WHERE batch_id = ?", (context["batch_id"],)
    ).rowcount

    rows: list[tuple] = []
    for row in staged:
        resident_key = residents.get(row["resident_id"], UNKNOWN_KEY)
        condition_key = conditions.get(row["condition_name"], UNKNOWN_KEY)
        if resident_key == UNKNOWN_KEY or condition_key == UNKNOWN_KEY:
            warnings.append({
                "table": "fact_condition",
                "source_pk": row["condition_id"],
                "reason_code": "ORPHAN_DIMENSION",
                "detail": (
                    f"resident_id={row['resident_id']} resident_key={resident_key}, "
                    f"condition_name={row['condition_name']!r} "
                    f"condition_key={condition_key}"
                ),
            })
        rows.append((
            row["condition_id"], resident_key, condition_key, row["created_at"],
            context["batch_id"], loaded_at,
        ))

    existing = _existing_keys(
        conn, "fact_condition", "condition_id", [row[0] for row in rows]
    )
    inserted, updated, rejects = _upsert_with_counts(
        conn,
        """
        INSERT INTO fact_condition
            (condition_id, resident_key, condition_key, recorded_at,
             batch_id, loaded_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (condition_id) DO UPDATE SET
            resident_key = excluded.resident_key,
            condition_key = excluded.condition_key,
            recorded_at = excluded.recorded_at,
            batch_id = excluded.batch_id,
            loaded_at = excluded.loaded_at
        """,
        rows, existing, 0, context, "fact_condition",
    )
    warnings.extend(rejects)
    return {
        "records_received": len(rows),
        "records_inserted": inserted,
        "records_updated": updated,
        "records_unchanged": 0,
        "records_versions_inserted": 0,
        "records_rejected": len(rejects),
        "rows_deleted_for_rerun": max(deleted, 0),
        "data_rows_received": len(staged),
    }


def _fact_schedule(conn: sqlite3.Connection, context: dict,
                   warnings: list[dict]) -> dict:
    staged = list(conn.execute(
        "SELECT * FROM stg_schedule WHERE batch_id = ? ORDER BY schedule_id",
        (context["batch_id"],),
    ))
    residents = _resident_map(conn)
    loaded_at = _now()

    deleted = conn.execute(
        "DELETE FROM fact_schedule WHERE batch_id = ?", (context["batch_id"],)
    ).rowcount

    rows: list[tuple] = []
    for row in staged:
        resident_key = residents.get(row["resident_id"], UNKNOWN_KEY)
        if resident_key == UNKNOWN_KEY:
            warnings.append({
                "table": "fact_schedule",
                "source_pk": row["schedule_id"],
                "reason_code": "ORPHAN_DIMENSION",
                "detail": f"resident_id={row['resident_id']} is not in dim_resident",
            })
        rows.append((
            row["schedule_id"], resident_key, row["schedule_date"],
            row["status"], context["batch_id"], loaded_at,
        ))

    existing = _existing_keys(
        conn, "fact_schedule", "schedule_id", [row[0] for row in rows]
    )
    inserted, updated, rejects = _upsert_with_counts(
        conn,
        """
        INSERT INTO fact_schedule
            (schedule_id, resident_key, schedule_date, status,
             batch_id, loaded_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (schedule_id) DO UPDATE SET
            resident_key = excluded.resident_key,
            schedule_date = excluded.schedule_date,
            status = excluded.status,
            batch_id = excluded.batch_id,
            loaded_at = excluded.loaded_at
        """,
        rows, existing, 0, context, "fact_schedule",
    )
    warnings.extend(rejects)
    return {
        "records_received": len(rows),
        "records_inserted": inserted,
        "records_updated": updated,
        "records_unchanged": 0,
        "records_versions_inserted": 0,
        "records_rejected": len(rejects),
        "rows_deleted_for_rerun": max(deleted, 0),
        "data_rows_received": len(staged),
    }


def load_all(conn: sqlite3.Connection, context: dict) -> dict:
    """Merge dimensions in parent order, then load the two fact tables."""
    warnings: list[dict] = []
    metrics = {
        "dim_purok": _dim_purok(conn, context, warnings),
        "dim_resident": _dim_resident(conn, context, warnings),
        "dim_condition": _dim_condition(conn, context, warnings),
        "fact_condition": _fact_condition(conn, context, warnings),
        "fact_schedule": _fact_schedule(conn, context, warnings),
    }
    return {"metrics": metrics, "warnings": warnings}
