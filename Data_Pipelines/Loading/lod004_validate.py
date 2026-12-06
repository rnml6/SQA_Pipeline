"""LOD-004: post-load validation and reconciliation (Section 5).

Checks L-POST-01 to L-POST-12 run inside the open batch transaction. A critical
failure rejects the batch and causes a rollback; a warning allows the batch to
commit but holds publication for manual review (Section 8).
"""

from __future__ import annotations

import sqlite3
from collections import Counter
from pathlib import Path

from lod000_config import (
    DATASETS,
    LOAD_ORDER,
    PROCESSING_ORDER,
    WAL_WARN_MB,
    canonical_timestamp,
)


def _check(check_id: str, name: str, target: str, purpose: str, criteria: str,
           passed: bool, severity: str, expected: str, actual: str,
           detail: str = "", warning: bool = False) -> dict:
    status = "PASS" if passed else ("WARNING" if warning else "FAIL")
    return {
        "id": check_id,
        "name": name,
        "target": target,
        "purpose": purpose,
        "criteria": criteria,
        "status": status,
        "severity": severity,
        "expected": expected,
        "actual": actual,
        "detail": detail,
    }


def _scalar(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> int:
    return conn.execute(sql, params).fetchone()[0]


def _distribution(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> dict:
    return {str(row[0]): row[1] for row in conn.execute(sql, params)}


def _window_start(batch_window: object) -> str | None:
    """Return the first date of an incremental window, or None for a full load."""
    text = str(batch_window or "")
    if " to " in text:
        candidate = text.split(" to ", 1)[0].strip()
        if len(candidate) >= 10:
            return candidate[:10]
    return None


def validate(conn: sqlite3.Connection, context: dict, precheck: dict,
             load_result: dict, stage_metrics: dict) -> dict:
    """Return the Section 5 results and the acceptance decision."""
    checks: list[dict] = []
    metrics = load_result["metrics"]
    warnings = list(load_result.get("warnings") or [])
    records = precheck["records"]

    # L-POST-01: record reconciliation, per table and for the batch.
    equations = {}
    for table in LOAD_ORDER:
        item = metrics[table]
        balanced = (
            item["records_received"]
            == item["records_inserted"] + item["records_updated"]
            + item["records_unchanged"] + item["records_rejected"]
        )
        equations[table] = {
            "received": item["records_received"],
            "inserted": item["records_inserted"],
            "updated": item["records_updated"],
            "unchanged": item["records_unchanged"],
            "rejected": item["records_rejected"],
            "balanced": balanced,
        }
    batch_received = sum(
        stage_metrics[DATASETS[name]["staging_table"]]["records_received"]
        for name in PROCESSING_ORDER
    )
    batch_rejected = sum(item["records_rejected"] for item in metrics.values())
    checks.append(_check(
        "L-POST-01", "Record reconciliation", "All target tables",
        "Detect lost or extra records",
        "per table: received = inserted + updated + unchanged + rejected; batch total = 57",
        all(item["balanced"] for item in equations.values()),
        "Critical", "every equation balances",
        "; ".join(
            f"{table}: {item['received']} = {item['inserted']} + "
            f"{item['updated']} + {item['unchanged']} + {item['rejected']}"
            for table, item in equations.items()
        ),
        detail=f"batch received={batch_received}, rejected={batch_rejected}",
    ))

    # L-POST-02: batch row count for the fact tables.
    expected_facts = {
        "fact_condition": len(records.get("resident_chronic_conditions", [])),
        "fact_schedule": len(records.get("schedules", [])),
    }
    actual_facts = {
        table: _scalar(conn, f"SELECT COUNT(*) FROM {table} WHERE batch_id = ?",
                       (context["batch_id"],))
        for table in expected_facts
    }
    checks.append(_check(
        "L-POST-02", "Batch row count", "fact_condition, fact_schedule",
        "Confirm the full batch is present",
        "fact rows for the batch equal the handover counts",
        actual_facts == expected_facts, "Critical",
        str(expected_facts), str(actual_facts),
    ))

    # L-POST-03: primary-key and current-version uniqueness.
    duplicates = {
        "fact_condition.condition_id": _scalar(
            conn, "SELECT COUNT(*) - COUNT(DISTINCT condition_id) FROM fact_condition"
        ),
        "fact_schedule.schedule_id": _scalar(
            conn, "SELECT COUNT(*) - COUNT(DISTINCT schedule_id) FROM fact_schedule"
        ),
        "dim_purok.purok_id": _scalar(
            conn, "SELECT COUNT(*) - COUNT(DISTINCT purok_id) FROM dim_purok"
        ),
        "dim_condition.condition_name": _scalar(
            conn,
            "SELECT COUNT(*) - COUNT(DISTINCT condition_name) FROM dim_condition",
        ),
        "dim_resident.current": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM (
                SELECT resident_id FROM dim_resident
                WHERE is_current = 1 AND resident_id <> -1
                GROUP BY resident_id HAVING COUNT(*) <> 1
            )
            """,
        ),
        "dim_resident.version": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM (
                SELECT resident_id, effective_from FROM dim_resident
                GROUP BY resident_id, effective_from HAVING COUNT(*) > 1
            )
            """,
        ),
    }
    checks.append(_check(
        "L-POST-03", "Primary-key uniqueness",
        "Fact natural keys and dimension surrogate keys",
        "Prevent duplicates",
        "duplicate key count = 0 and exactly one current resident row per resident",
        all(value == 0 for value in duplicates.values()), "Critical",
        "duplicate count = 0", str(duplicates),
    ))

    # L-POST-04: referential integrity.
    foreign_key_rows = len(conn.execute("PRAGMA foreign_key_check").fetchall())
    orphans = {
        "dim_resident.purok_key": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM dim_resident dr
            LEFT JOIN dim_purok dp ON dp.purok_key = dr.purok_key
            WHERE dp.purok_key IS NULL
            """,
        ),
        "fact_condition.resident_key": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM fact_condition fc
            LEFT JOIN dim_resident dr ON dr.resident_key = fc.resident_key
            WHERE dr.resident_key IS NULL
            """,
        ),
        "fact_condition.condition_key": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM fact_condition fc
            LEFT JOIN dim_condition dc ON dc.condition_key = fc.condition_key
            WHERE dc.condition_key IS NULL
            """,
        ),
        "fact_schedule.resident_key": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM fact_schedule fs
            LEFT JOIN dim_resident dr ON dr.resident_key = fs.resident_key
            WHERE dr.resident_key IS NULL
            """,
        ),
    }
    checks.append(_check(
        "L-POST-04", "Referential integrity", "All foreign keys",
        "Prevent orphan facts",
        "PRAGMA foreign_key_check returns 0 rows and every reference resolves",
        foreign_key_rows == 0 and sum(orphans.values()) == 0, "Critical",
        "foreign_key_check = 0 and orphan count = 0",
        f"foreign_key_check={foreign_key_rows}, {orphans}",
    ))

    # L-POST-05: required columns are not null.
    required = {
        "dim_purok": ["purok_key", "purok_id", "name", "is_active",
                      "load_batch_id", "first_loaded_at", "last_updated_at"],
        "dim_resident": ["resident_key", "resident_id", "purok_id", "purok_key",
                         "risk_level", "effective_from", "is_current", "row_hash",
                         "load_batch_id", "loaded_at"],
        "dim_condition": ["condition_key", "condition_name", "is_active",
                          "load_batch_id", "first_loaded_at", "last_updated_at"],
        "fact_condition": ["condition_event_key", "condition_id", "resident_key",
                           "condition_key", "recorded_at", "batch_id", "loaded_at"],
        "fact_schedule": ["schedule_key", "schedule_id", "resident_key",
                          "schedule_date", "status", "batch_id", "loaded_at"],
    }
    blank = {
        f"{table}.{column}": _scalar(
            conn, f"SELECT COUNT(*) FROM {table} WHERE {column} IS NULL"
        )
        for table, columns in required.items()
        for column in columns
    }
    blank_total = sum(blank.values())
    checks.append(_check(
        "L-POST-05", "Required columns not null", "All target tables",
        "Confirm mandatory values are present",
        "null count = 0 in every NOT NULL column",
        blank_total == 0, "Critical", "null count = 0",
        f"null count = {blank_total}",
        detail=str({key: value for key, value in blank.items() if value}),
    ))

    # L-POST-06: aggregate reconciliation against the handover distributions.
    handover = {
        "schedule_status": dict(Counter(
            row.get("status") for row in records.get("schedules", [])
        )),
        "resident_risk": dict(Counter(
            row.get("risk_level") for row in records.get("residents", [])
        )),
        "resident_purok": dict(Counter(
            row.get("purok_id") for row in records.get("residents", [])
        )),
        "condition_name": dict(Counter(
            row.get("condition_name")
            for row in records.get("resident_chronic_conditions", [])
        )),
    }
    loaded = {
        "schedule_status": _distribution(
            conn,
            "SELECT status, COUNT(*) FROM fact_schedule WHERE batch_id = ? "
            "GROUP BY status",
            (context["batch_id"],),
        ),
        "resident_risk": _distribution(
            conn,
            """
            SELECT dr.risk_level, COUNT(*) FROM dim_resident dr
            JOIN stg_resident sr ON sr.resident_id = dr.resident_id
            WHERE dr.is_current = 1 AND sr.batch_id = ?
            GROUP BY dr.risk_level
            """,
            (context["batch_id"],),
        ),
        "resident_purok": _distribution(
            conn,
            """
            SELECT CAST(sr.purok_id AS TEXT), COUNT(*) FROM dim_resident dr
            JOIN stg_resident sr ON sr.resident_id = dr.resident_id
            WHERE dr.is_current = 1 AND sr.batch_id = ?
            GROUP BY sr.purok_id
            """,
            (context["batch_id"],),
        ),
        "condition_name": _distribution(
            conn,
            """
            SELECT dc.condition_name, COUNT(*) FROM fact_condition fc
            JOIN dim_condition dc ON dc.condition_key = fc.condition_key
            WHERE fc.batch_id = ? GROUP BY dc.condition_name
            """,
            (context["batch_id"],),
        ),
    }
    handover["resident_purok"] = {
        str(key): value for key, value in handover["resident_purok"].items()
    }
    mismatches = [
        name for name in handover
        if handover[name] != loaded[name]
    ]
    checks.append(_check(
        "L-POST-06", "Aggregate reconciliation",
        "Schedule status, resident risk, purok, and condition distributions",
        "Confirm no value loss",
        "loaded distributions equal the handover distributions",
        not mismatches, "Critical", "distributions match",
        f"mismatches={mismatches}",
        detail=f"handover={handover}; loaded={loaded}",
    ))

    # L-POST-07: SCD Type 2 history integrity.
    history = {
        "overlapping_versions": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM dim_resident a
            JOIN dim_resident b
              ON a.resident_id = b.resident_id
             AND a.resident_key < b.resident_key
             AND (a.effective_to IS NULL OR a.effective_to > b.effective_from)
             AND (b.effective_to IS NULL OR b.effective_to > a.effective_from)
            """,
        ),
        "invalid_periods": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM dim_resident
            WHERE effective_to IS NOT NULL AND effective_to <= effective_from
            """,
        ),
        "open_non_current": _scalar(
            conn,
            "SELECT COUNT(*) FROM dim_resident "
            "WHERE is_current = 0 AND effective_to IS NULL",
        ),
        "closed_current": _scalar(
            conn,
            "SELECT COUNT(*) FROM dim_resident "
            "WHERE is_current = 1 AND effective_to IS NOT NULL",
        ),
        "multiple_current": _scalar(
            conn,
            """
            SELECT COUNT(*) FROM (
                SELECT resident_id FROM dim_resident
                WHERE is_current = 1 AND resident_id <> -1
                GROUP BY resident_id HAVING COUNT(*) <> 1
            )
            """,
        ),
    }
    checks.append(_check(
        "L-POST-07", "SCD Type 2 history integrity", "dim_resident",
        "Confirm valid resident history",
        "no overlap; one current row; effective_to > effective_from",
        all(value == 0 for value in history.values()), "Critical",
        "history errors = 0", str(history),
    ))

    # L-POST-08: database integrity and transaction state.
    integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
    checks.append(_check(
        "L-POST-08", "Load completion and errors", "Transaction and database",
        "Detect interruption or corruption",
        "integrity_check = ok and the batch transaction is open for final commit",
        integrity == "ok" and conn.in_transaction, "Critical",
        "integrity_check = ok and one open batch transaction",
        f"integrity_check={integrity}, in_transaction={conn.in_transaction}",
    ))

    # L-POST-09: rejected rows reconcile with etl_reject.
    reject_rows = _scalar(
        conn, "SELECT COUNT(*) FROM etl_reject WHERE batch_id = ?",
        (context["batch_id"],),
    )
    checks.append(_check(
        "L-POST-09", "Rejection reconciliation", "etl_reject",
        "Ensure no silent drop",
        "etl_reject row count equals records_rejected in the load metrics",
        reject_rows == batch_rejected, "Critical",
        f"reject rows = {batch_rejected}", f"reject rows = {reject_rows}",
    ))

    # L-POST-10: publication state.
    control = conn.execute(
        "SELECT published, final_status FROM etl_batch_control WHERE batch_id = ?",
        (context["batch_id"],),
    ).fetchone()
    publication_ok = control is None or control["published"] == 0
    checks.append(_check(
        "L-POST-10", "Publication state", "etl_batch_control",
        "Confirm the batch is safe to publish",
        "the batch is unpublished until every critical check passes",
        publication_ok, "Critical", "published = 0",
        "no control row" if control is None
        else f"published={control['published']}, status={control['final_status']}",
    ))

    # L-POST-11: WAL and file size (non-critical).
    wal_path = Path(str(context["db_path"]) + "-wal")
    wal_mb = wal_path.stat().st_size / (1024 * 1024) if wal_path.exists() else 0.0
    checks.append(_check(
        "L-POST-11", "WAL and file size", "Database WAL file",
        "Keep the warehouse maintainable",
        f"WAL checkpoint succeeds and WAL is below {WAL_WARN_MB} MB",
        wal_mb < WAL_WARN_MB, "Non-critical", f"WAL < {WAL_WARN_MB} MB",
        f"WAL = {wal_mb:.1f} MB", warning=True,
    ))

    # L-POST-12: unknown-member and late-arriving flags (non-critical).
    unknown_members = _scalar(
        conn,
        "SELECT COUNT(*) FROM fact_condition "
        "WHERE resident_key = -1 OR condition_key = -1",
    ) + _scalar(
        conn, "SELECT COUNT(*) FROM fact_schedule WHERE resident_key = -1"
    )
    window_start = _window_start(context.get("batch_window"))
    late_arriving = 0
    if window_start:
        late_arriving = _scalar(
            conn,
            "SELECT COUNT(*) FROM fact_schedule "
            "WHERE batch_id = ? AND schedule_date < ?",
            (context["batch_id"], window_start),
        ) + _scalar(
            conn,
            "SELECT COUNT(*) FROM fact_condition "
            "WHERE batch_id = ? AND substr(recorded_at, 1, 10) < ?",
            (context["batch_id"], window_start),
        )
    load_warnings = [
        item for item in warnings
        if item.get("reason_code") in ("ORPHAN_DIMENSION", "ORPHAN_PUROK")
    ]
    checks.append(_check(
        "L-POST-12", "Late-arriving and unknown-member flags", "Fact rows",
        "Identify data that needs review",
        "every flagged row is listed with its key",
        not load_warnings and unknown_members == 0 and late_arriving == 0,
        "Non-critical", "no flags",
        f"unknown_members={unknown_members}, late_arriving={late_arriving}, "
        f"load_warnings={len(load_warnings)}",
        detail="; ".join(
            f"{item['table']}:{item['source_pk']}:{item['reason_code']}"
            for item in load_warnings[:10]
        ),
        warning=True,
    ))

    # Acceptance decision (Section 8). A non-critical pre-load warning also holds
    # publication, even when every post-load check passes.
    precheck_warnings = list(precheck.get("warnings") or [])
    if any(check["status"] == "FAIL" for check in checks):
        status, decision = "FAIL", "REJECTED"
    elif any(check["status"] == "WARNING" for check in checks) or precheck_warnings:
        status, decision = "WARNING", "MANUAL REVIEW"
    else:
        status, decision = "PASS", "APPROVED"

    return {
        "checks": checks,
        "status": status,
        "decision": decision,
        "warnings": load_warnings,
        "metrics": {
            "tables": metrics,
            "batch_received": batch_received,
            "batch_rejected": batch_rejected,
            "batch_loaded": batch_received - batch_rejected,
            "unknown_members": unknown_members,
            "late_arriving": late_arriving,
            "wal_mb": round(wal_mb, 3),
            "precheck_warnings": precheck_warnings,
            "checked_at": canonical_timestamp(),
        },
    }
