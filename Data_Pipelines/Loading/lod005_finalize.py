"""LOD-005: record load metadata, publish the batch, and write audit evidence.

Section 6 defines ``etl_load_log`` and ``etl_batch_control``. Section 7 defines
the log, reject, and snapshot locations. Section 8 defines the completion and
publication rules.
"""

from __future__ import annotations

import csv
import sqlite3
from pathlib import Path

from lod000_config import (
    AUDIT_DIR,
    CODE_VERSION,
    DATASETS,
    DEFAULT_DB_PATH,
    LOAD_ORDER,
    LOG_DIR,
    PROCESSING_ORDER,
    REJECT_DIR,
    append_event,
    canonical_timestamp,
    connect,
    write_json,
)

REJECT_COLUMNS = [
    "reject_id", "load_run_id", "batch_id", "table_name", "source_pk",
    "column_name", "raw_value", "reason_code", "reason", "rejected_at",
]


def _table_status(table: str, item: dict, decision: str) -> str:
    if item.get("records_rejected", 0) > 0:
        return "FAILED"
    if decision == "MANUAL REVIEW":
        return "WARNING"
    if decision == "REJECTED":
        return "FAILED"
    return "SUCCESS"


def _log_rows(context: dict, precheck: dict, validation: dict,
              stage_metrics: dict, load_result: dict, now: str) -> list[dict]:
    metrics = load_result["metrics"]
    pre_result = precheck["status"]
    post_result = validation["status"]
    decision = validation["decision"]
    error_code = None
    error_message = None
    failed = [check for check in validation["checks"] if check["status"] == "FAIL"]
    if failed:
        error_code = "VALIDATION_FAILED"
        error_message = f"{failed[0]['id']}: {failed[0]['name']}"

    rows: list[dict] = []
    for table in LOAD_ORDER:
        item = metrics[table]
        rows.append({
            "load_run_id": context["load_run_id"],
            "transformation_run_id": context["transformation_run_id"],
            "parent_extraction_run_id": context.get("parent_extraction_run_id"),
            "batch_id": context["batch_id"],
            "batch_window": context.get("batch_window"),
            "table_name": table,
            "load_type": "INCREMENTAL",
            "load_start_ts": context["started_at"],
            "load_end_ts": now,
            "load_duration_sec": context.get("duration_seconds", 0.0),
            "records_received": item["records_received"],
            "records_inserted": item["records_inserted"],
            "records_updated": item["records_updated"],
            "records_unchanged": item["records_unchanged"],
            "records_versions_inserted": item["records_versions_inserted"],
            "records_rejected": item["records_rejected"],
            "rows_deleted_for_rerun": item["rows_deleted_for_rerun"],
            "status": _table_status(table, item, decision),
            "pre_load_result": pre_result,
            "post_load_result": post_result,
            "error_code": error_code,
            "error_message": error_message,
            "load_code_version": CODE_VERSION,
            "db_path": context["db_path"],
            "snapshot_path": context.get("snapshot_path"),
            "transaction_id": context.get("transaction_id"),
        })

    batch_received = sum(
        stage_metrics[DATASETS[name]["staging_table"]]["records_received"]
        for name in PROCESSING_ORDER
    )
    batch_rejected = validation["metrics"]["batch_rejected"]
    rows.append({
        "load_run_id": context["load_run_id"],
        "transformation_run_id": context["transformation_run_id"],
        "parent_extraction_run_id": context.get("parent_extraction_run_id"),
        "batch_id": context["batch_id"],
        "batch_window": context.get("batch_window"),
        "table_name": "BATCH",
        "load_type": "INCREMENTAL",
        "load_start_ts": context["started_at"],
        "load_end_ts": now,
        "load_duration_sec": context.get("duration_seconds", 0.0),
        "records_received": batch_received,
        "records_inserted": batch_received - batch_rejected,
        "records_updated": 0,
        "records_unchanged": 0,
        "records_versions_inserted": sum(
            item["records_versions_inserted"] for item in metrics.values()
        ),
        "records_rejected": batch_rejected,
        "rows_deleted_for_rerun": sum(
            item["rows_deleted_for_rerun"] for item in metrics.values()
        ),
        "status": (
            "SUCCESS" if decision == "APPROVED"
            else ("WARNING" if decision == "MANUAL REVIEW" else "FAILED")
        ),
        "pre_load_result": pre_result,
        "post_load_result": post_result,
        "error_code": error_code,
        "error_message": error_message,
        "load_code_version": CODE_VERSION,
        "db_path": context["db_path"],
        "snapshot_path": context.get("snapshot_path"),
        "transaction_id": context.get("transaction_id"),
    })
    return rows


def _insert_log_rows(conn: sqlite3.Connection, rows: list[dict]) -> None:
    columns = [
        "load_run_id", "transformation_run_id", "parent_extraction_run_id",
        "batch_id", "batch_window", "table_name", "load_type",
        "load_start_ts", "load_end_ts", "load_duration_sec",
        "records_received", "records_inserted", "records_updated",
        "records_unchanged", "records_versions_inserted", "records_rejected",
        "rows_deleted_for_rerun", "status", "pre_load_result",
        "post_load_result", "error_code", "error_message",
        "load_code_version", "db_path", "snapshot_path", "transaction_id",
    ]
    placeholders = ", ".join("?" for _ in columns)
    conn.executemany(
        f"INSERT OR REPLACE INTO etl_load_log ({', '.join(columns)}) "
        f"VALUES ({placeholders})",
        [tuple(row[column] for column in columns) for row in rows],
    )


def record_success(conn: sqlite3.Connection, context: dict, precheck: dict,
                   validation: dict, stage_metrics: dict,
                   load_result: dict) -> dict:
    """Insert load-log and batch-control rows inside the open transaction."""
    now = canonical_timestamp()
    rows = _log_rows(context, precheck, validation, stage_metrics, load_result, now)
    _insert_log_rows(conn, rows)

    decision = validation["decision"]
    published = 1 if decision == "APPROVED" else 0
    final_status = "APPROVED" if decision == "APPROVED" else decision
    conn.execute(
        """
        INSERT INTO etl_batch_control
            (batch_id, transformation_run_id, parent_extraction_run_id,
             load_run_id, batch_window, final_status, published, published_at,
             received_rows, loaded_rows, rejected_rows, pre_load_result,
             post_load_result, snapshot_path, started_at, finished_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (batch_id) DO UPDATE SET
            transformation_run_id = excluded.transformation_run_id,
            parent_extraction_run_id = excluded.parent_extraction_run_id,
            load_run_id = excluded.load_run_id,
            batch_window = excluded.batch_window,
            final_status = excluded.final_status,
            published = excluded.published,
            published_at = excluded.published_at,
            received_rows = excluded.received_rows,
            loaded_rows = excluded.loaded_rows,
            rejected_rows = excluded.rejected_rows,
            pre_load_result = excluded.pre_load_result,
            post_load_result = excluded.post_load_result,
            snapshot_path = excluded.snapshot_path,
            started_at = excluded.started_at,
            finished_at = excluded.finished_at
        """,
        (
            context["batch_id"], context["transformation_run_id"],
            context.get("parent_extraction_run_id"), context["load_run_id"],
            context.get("batch_window"), final_status, published,
            now if published else None,
            validation["metrics"]["batch_received"],
            validation["metrics"]["batch_loaded"],
            validation["metrics"]["batch_rejected"],
            precheck["status"], validation["status"],
            context.get("snapshot_path"), context["started_at"], now,
        ),
    )
    return {"rows": rows, "final_status": final_status, "published": published}


def record_failure(conn: sqlite3.Connection, context: dict, precheck: dict | None,
                   error_code: str, error_message: str,
                   load_result: dict | None = None) -> None:
    """Record a failed batch and retain any constraint rejects after rollback."""
    now = canonical_timestamp()
    received = 0
    rejected = 0
    if load_result:
        metrics = load_result["metrics"]
        rejected = sum(item["records_rejected"] for item in metrics.values())
        received = sum(item["records_received"] for item in metrics.values())
        conn.execute(
            "DELETE FROM etl_reject WHERE batch_id = ? AND load_run_id = ?",
            (context["batch_id"], context["load_run_id"]),
        )
        for item in load_result.get("warnings", []):
            if item.get("reason_code") != "CONSTRAINT_VIOLATION":
                continue
            conn.execute(
                """
                INSERT INTO etl_reject
                    (load_run_id, batch_id, table_name, source_pk, column_name,
                     raw_value, reason_code, reason, rejected_at)
                VALUES (?, ?, ?, ?, NULL, NULL, ?, ?, ?)
                """,
                (
                    context["load_run_id"], context["batch_id"], item["table"],
                    str(item.get("source_pk", "")), item["reason_code"],
                    item.get("detail", ""), now,
                ),
            )

    conn.execute(
        """
        INSERT OR REPLACE INTO etl_load_log
            (load_run_id, transformation_run_id, parent_extraction_run_id,
             batch_id, batch_window, table_name, load_type,
             load_start_ts, load_end_ts, load_duration_sec,
             records_received, records_inserted, records_updated,
             records_unchanged, records_versions_inserted, records_rejected,
             rows_deleted_for_rerun, status, pre_load_result,
             post_load_result, error_code, error_message,
             load_code_version, db_path, snapshot_path, transaction_id)
        VALUES (?, ?, ?, ?, ?, 'BATCH', 'INCREMENTAL',
                ?, ?, ?, ?, ?, 0, 0, 0, ?, 0, 'FAILED', ?, 'FAIL',
                ?, ?, ?, ?, ?, ?)
        """,
        (
            context["load_run_id"], context["transformation_run_id"],
            context.get("parent_extraction_run_id"), context["batch_id"],
            context.get("batch_window"), context["started_at"], now,
            context.get("duration_seconds", 0.0), received,
            max(0, received - rejected), rejected,
            (precheck or {}).get("status"), error_code, error_message,
            CODE_VERSION, context["db_path"], context.get("snapshot_path"),
            context.get("transaction_id"),
        ),
    )
    conn.execute(
        """
        INSERT INTO etl_batch_control
            (batch_id, transformation_run_id, parent_extraction_run_id,
             load_run_id, batch_window, final_status, published, published_at,
             received_rows, loaded_rows, rejected_rows, pre_load_result,
             post_load_result, snapshot_path, started_at, finished_at)
        VALUES (?, ?, ?, ?, ?, 'FAILED', 0, NULL, ?, ?, ?, ?, 'FAIL', ?, ?, ?)
        ON CONFLICT (batch_id) DO UPDATE SET
            transformation_run_id = excluded.transformation_run_id,
            parent_extraction_run_id = excluded.parent_extraction_run_id,
            load_run_id = excluded.load_run_id,
            batch_window = excluded.batch_window,
            final_status = 'FAILED',
            published = 0,
            published_at = NULL,
            received_rows = excluded.received_rows,
            loaded_rows = excluded.loaded_rows,
            rejected_rows = excluded.rejected_rows,
            pre_load_result = excluded.pre_load_result,
            post_load_result = 'FAIL',
            snapshot_path = excluded.snapshot_path,
            started_at = excluded.started_at,
            finished_at = excluded.finished_at
        WHERE etl_batch_control.published = 0
          AND etl_batch_control.final_status NOT IN ('APPROVED', 'SUCCESS')
        """,
        (
            context["batch_id"], context["transformation_run_id"],
            context.get("parent_extraction_run_id"), context["load_run_id"],
            context.get("batch_window"), received, max(0, received - rejected),
            rejected, (precheck or {}).get("status"),
            context.get("snapshot_path"), context["started_at"], now,
        ),
    )


def _write_reject_csv(db_path: Path | str, batch_id: str) -> Path | None:
    REJECT_DIR.mkdir(parents=True, exist_ok=True)
    conn = connect(db_path, readonly=True)
    try:
        rows = [dict(row) for row in conn.execute(
            "SELECT * FROM etl_reject WHERE batch_id = ? ORDER BY reject_id",
            (batch_id,),
        )]
    finally:
        conn.close()
    if not rows:
        return None
    path = REJECT_DIR / f"{batch_id}_rejects.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=REJECT_COLUMNS, extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        writer.writerows(rows)
    return path


def write_artifacts(context: dict, precheck: dict, validation: dict,
                    stage_metrics: dict, load_result: dict) -> dict:
    """Write audit JSON, reject CSV, and the three operational logs."""
    year = (context["started_at"] or "0000")[:4]
    audit_path = AUDIT_DIR / year / (
        f"LOAD_{context['batch_id']}_{context['load_run_id']}.json"
    )
    reject_path = _write_reject_csv(context["db_path"], context["batch_id"])

    record = {
        "load_run_id": context["load_run_id"],
        "transformation_run_id": context["transformation_run_id"],
        "parent_extraction_run_id": context.get("parent_extraction_run_id"),
        "batch_id": context["batch_id"],
        "batch_window": context.get("batch_window"),
        "started_at": context["started_at"],
        "finished_at": canonical_timestamp(),
        "duration_seconds": context.get("duration_seconds", 0.0),
        "code_version": CODE_VERSION,
        "db_path": context["db_path"],
        "snapshot_path": context.get("snapshot_path"),
        "transaction_id": context.get("transaction_id"),
        "pre_load": {
            "status": precheck["status"],
            "checks": precheck["checks"],
        },
        "stage_metrics": stage_metrics,
        "load_metrics": validation["metrics"],
        "warnings": load_result.get("warnings", []),
        "post_load": {
            "status": validation["status"],
            "decision": validation["decision"],
            "checks": validation["checks"],
        },
        "reject_file": str(reject_path) if reject_path else None,
    }
    write_json(audit_path, record)

    append_event(
        LOG_DIR / "load.log",
        "INFO" if validation["decision"] == "APPROVED" else "WARNING",
        context["load_run_id"], "load", "batch_completed",
        {
            "batch_id": context["batch_id"],
            "transformation_run_id": context["transformation_run_id"],
            "batch_window": context.get("batch_window"),
            "decision": validation["decision"],
            "records_received": validation["metrics"]["batch_received"],
            "records_loaded": validation["metrics"]["batch_loaded"],
            "records_rejected": validation["metrics"]["batch_rejected"],
            "duration_seconds": context.get("duration_seconds", 0.0),
            "snapshot_path": context.get("snapshot_path"),
            "code_version": CODE_VERSION,
        },
    )

    for check in validation["checks"]:
        level = {"PASS": "INFO", "WARNING": "WARNING", "FAIL": "ERROR"}[check["status"]]
        append_event(
            LOG_DIR / "validate.log", level, context["load_run_id"], "validate",
            "check",
            {
                "check_id": check["id"],
                "check_name": check["name"],
                "target": check["target"],
                "check_status": check["status"],
                "severity": check["severity"],
                "expected": check["expected"],
                "actual": check["actual"],
            },
        )
    for check in precheck.get("checks", []):
        if check["status"] != "WARNING":
            continue
        append_event(
            LOG_DIR / "validate.log", "WARNING", context["load_run_id"], "validate",
            "precheck_warning",
            {
                "check_id": check["id"],
                "check_name": check["name"],
                "target": check["target"],
                "check_status": check["status"],
                "severity": check["severity"],
                "expected": check["expected"],
                "actual": check["actual"],
            },
        )
    append_event(
        LOG_DIR / "validate.log",
        "INFO" if validation["status"] == "PASS" else "WARNING",
        context["load_run_id"], "validate", "validation_completed",
        {
            "batch_id": context["batch_id"],
            "validation_status": validation["status"],
            "decision": validation["decision"],
            "check_count": len(validation["checks"]),
            "warning_count": sum(
                1 for check in validation["checks"] if check["status"] == "WARNING"
            ),
            "error_count": sum(
                1 for check in validation["checks"] if check["status"] == "FAIL"
            ),
        },
    )

    approved = validation["decision"] == "APPROVED"
    if approved:
        level, event = "INFO", "data_published"
    elif validation["decision"] == "MANUAL REVIEW":
        level, event = "WARNING", "publication_held"
    else:
        level, event = "ERROR", "load_rejected"
    append_event(
        LOG_DIR / "handover.log", level, context["load_run_id"], "handover", event,
        {
            "batch_id": context["batch_id"],
            "batch_window": context.get("batch_window"),
            "decision": validation["decision"],
            "records_loaded": validation["metrics"]["batch_loaded"],
            "published": approved,
            "snapshot_path": context.get("snapshot_path"),
        },
    )
    return {"audit_path": str(audit_path), "reject_path": str(reject_path) if reject_path else None}


def write_failure_artifacts(context: dict, precheck: dict | None,
                            error_code: str, error_message: str) -> dict:
    """Write audit evidence for a pre-check or execution failure."""
    year = (context.get("started_at") or "0000")[:4]
    audit_path = AUDIT_DIR / year / (
        f"FAILED_{context['batch_id']}_{context['load_run_id']}.json"
    )
    write_json(audit_path, {
        "load_run_id": context["load_run_id"],
        "transformation_run_id": context["transformation_run_id"],
        "parent_extraction_run_id": context.get("parent_extraction_run_id"),
        "batch_id": context["batch_id"],
        "batch_window": context.get("batch_window"),
        "started_at": context.get("started_at"),
        "finished_at": canonical_timestamp(),
        "code_version": CODE_VERSION,
        "db_path": context["db_path"],
        "snapshot_path": context.get("snapshot_path"),
        "error_code": error_code,
        "error_message": error_message,
        "pre_load": precheck,
    })
    append_event(
        LOG_DIR / "load.log", "ERROR", context["load_run_id"], "load",
        "batch_failed",
        {
            "batch_id": context["batch_id"],
            "transformation_run_id": context["transformation_run_id"],
            "error_code": error_code,
            "error_message": error_message,
            "snapshot_path": context.get("snapshot_path"),
            "code_version": CODE_VERSION,
        },
    )
    if precheck:
        for check in precheck.get("checks", []):
            if check["status"] == "PASS":
                continue
            append_event(
                LOG_DIR / "validate.log",
                "ERROR" if check["status"] == "FAIL" else "WARNING",
                context["load_run_id"], "validate", "precheck",
                {
                    "check_id": check["id"],
                    "check_name": check["name"],
                    "target": check["target"],
                    "check_status": check["status"],
                    "severity": check["severity"],
                    "expected": check["expected"],
                    "actual": check["actual"],
                },
            )
    append_event(
        LOG_DIR / "handover.log", "ERROR", context["load_run_id"], "handover",
        "load_rejected",
        {
            "batch_id": context["batch_id"],
            "error_code": error_code,
            "error_message": error_message,
            "published": False,
        },
    )
    return {"audit_path": str(audit_path), "reject_path": None}


def publish_batch(db_path: Path | str, batch_id: str, reviewer: str) -> int:
    """Publish a MANUAL REVIEW batch after authorized review (Section 8.2)."""
    conn = connect(db_path)
    try:
        row = conn.execute(
            "SELECT * FROM etl_batch_control WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if row is None:
            print(f"No load record found for {batch_id}.")
            return 1
        if row["final_status"] != "MANUAL REVIEW":
            print(f"Batch {batch_id} is {row['final_status']}; nothing to publish.")
            return 1
        now = canonical_timestamp()
        conn.execute(
            """
            UPDATE etl_batch_control
            SET final_status = 'APPROVED', published = 1, published_at = ?
            WHERE batch_id = ?
            """,
            (now, batch_id),
        )
        conn.execute(
            """
            UPDATE etl_load_log
            SET status = 'SUCCESS', post_load_result = 'PASS'
            WHERE batch_id = ? AND status = 'WARNING'
            """,
            (batch_id,),
        )
        conn.execute(
            """
            UPDATE etl_load_log
            SET post_load_result = 'PASS'
            WHERE batch_id = ?
            """,
            (batch_id,),
        )
    finally:
        conn.close()

    year = now[:4]
    stamp = now.replace(":", "").replace("-", "")
    write_json(AUDIT_DIR / year / f"PUBLISH_{batch_id}_{stamp}.json", {
        "batch_id": batch_id,
        "reviewer": reviewer,
        "published_at": now,
        "final_status": "APPROVED",
    })
    append_event(
        LOG_DIR / "handover.log", "INFO", row["load_run_id"], "handover",
        "manual_publication",
        {
            "batch_id": batch_id,
            "reviewer": reviewer,
            "published_at": now,
        },
    )
    print(f"Batch {batch_id} published by {reviewer}.")
    return 0


def list_batches(db_path: Path | str = DEFAULT_DB_PATH) -> int:
    if not Path(db_path).is_file():
        print(f"No warehouse found at {db_path}.")
        return 0
    conn = connect(db_path, readonly=True)
    try:
        rows = list(conn.execute(
            """
            SELECT batch_id, batch_window, final_status, published,
                   received_rows, loaded_rows, rejected_rows, finished_at
            FROM etl_batch_control ORDER BY started_at
            """
        ))
    finally:
        conn.close()
    if not rows:
        print("No loaded batches recorded.")
        return 0
    print(f"{'batch_id':<24} {'status':<14} {'pub':<4} {'recv':>5} "
          f"{'loaded':>6} {'rej':>4}  window")
    for row in rows:
        print(f"{row['batch_id']:<24} {row['final_status']:<14} "
              f"{row['published']:<4} {row['received_rows']:>5} "
              f"{row['loaded_rows']:>6} {row['rejected_rows']:>4}  "
              f"{row['batch_window']}")
    return 0
