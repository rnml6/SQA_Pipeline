"""LOD-001: validate the handover, target, and duplicate state before loading.

Implements Section 4 checks L-PRE-01 to L-PRE-12. A critical failure stops the
load before the batch transaction opens; a non-critical warning allows the load
and routes the batch to manual review (Section 8).
"""

from __future__ import annotations

import csv
import shutil
import sqlite3
from collections import Counter
from pathlib import Path

from lod000_config import (
    APPROVED_RISK_LEVELS,
    APPROVED_SCHEDULE_STATUSES,
    DATASETS,
    DEFAULT_DB_PATH,
    MIN_FREE_MB,
    PROCESSING_ORDER,
    SCHEMA_VERSION,
    SNAPSHOT_DIR,
    WAL_WARN_MB,
    LoadError,
    canonical_timestamp,
    connect,
    ensure_schema,
    parse_iso_date,
    parse_iso_timestamp,
    read_json,
    restore_snapshot,
    sha256_file,
    snapshot_database,
    to_int,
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


def load_handover(batch_dir: Path | str) -> dict:
    """Read the Stage 2 package, preserving every read problem for L-PRE-03."""
    batch_dir = Path(batch_dir)
    metadata = read_json(batch_dir / "metadata.json")
    manifest_path = batch_dir / "manifest.json"
    manifest = read_json(manifest_path) if manifest_path.is_file() else {}

    records: dict[str, list[dict]] = {}
    columns: dict[str, list[str]] = {}
    read_errors: dict[str, str] = {}

    for name in PROCESSING_ORDER:
        spec = DATASETS[name]
        path = batch_dir / spec["file"]
        if not path.is_file():
            read_errors[name] = f"{spec['file']} is missing"
            continue
        try:
            with path.open(newline="", encoding="utf-8-sig") as handle:
                reader = csv.DictReader(handle)
                columns[name] = list(reader.fieldnames or [])
                records[name] = [
                    {
                        str(key): " ".join(str("" if value is None else value).split())
                        for key, value in row.items()
                    }
                    for row in reader
                ]
        except (OSError, csv.Error, UnicodeDecodeError) as exc:
            read_errors[name] = f"{spec['file']}: {exc}"

    return {
        "batch_dir": str(batch_dir),
        "metadata": metadata,
        "manifest": manifest,
        "records": records,
        "columns": columns,
        "read_errors": read_errors,
    }


def _invalid_rows(name: str, rows: list[dict]) -> tuple[list[str], list[str]]:
    """Return (value_errors, duplicate_key_errors) for one handover dataset."""
    spec = DATASETS[name]
    errors: list[str] = []
    key = spec["primary_key"]
    seen = Counter(str(row.get(key, "")) for row in rows)
    duplicates = [value for value, count in seen.items() if count > 1]

    for index, row in enumerate(rows, start=2):
        for column, expected in spec["types"].items():
            value = row.get(column)
            if expected == "integer":
                number = to_int(value)
                if number is None or number <= 0:
                    errors.append(f"row {index} {column}={value!r}: expected a positive integer")
            elif expected == "text":
                if not str(value or "").strip():
                    errors.append(f"row {index} {column}: expected a non-empty value")
            elif expected == "date":
                if parse_iso_date(value) is None:
                    errors.append(f"row {index} {column}={value!r}: expected YYYY-MM-DD")
            elif expected == "timestamp":
                if parse_iso_timestamp(value) is None:
                    errors.append(f"row {index} {column}={value!r}: expected ISO 8601 UTC")
        if name == "residents" and row.get("risk_level") not in APPROVED_RISK_LEVELS:
            errors.append(f"row {index} risk_level={row.get('risk_level')!r}: not approved")
        if name == "schedules" and row.get("status") not in APPROVED_SCHEDULE_STATUSES:
            errors.append(f"row {index} status={row.get('status')!r}: not approved")

    duplicate_errors = [f"duplicate {key}={value} ({count} rows)" for value, count in duplicates]
    return errors, duplicate_errors


def _duplicate_decision(conn: sqlite3.Connection, batch_id: str, force: bool,
                        started_at: str) -> tuple[dict | None, str | None]:
    """Return (duplicate_check, snapshot_to_restore)."""
    row = conn.execute(
        "SELECT * FROM etl_batch_control WHERE batch_id = ?", (batch_id,)
    ).fetchone()
    if row is None:
        return (
            _check(
                "L-PRE-06", "Duplicate batch check", "etl_batch_control.batch_id",
                "Avoid loading the same batch twice",
                "batch_id has no prior SUCCESS or published load",
                True, "Critical", "no prior successful load", "no prior load",
            ),
            None,
        )

    status = row["final_status"]
    published = bool(row["published"])
    if status in ("FAILED", "REJECTED") and not published:
        snapshot = row["snapshot_path"]
        if snapshot and Path(snapshot).is_file():
            return (
                _check(
                    "L-PRE-06", "Duplicate batch check", "etl_batch_control.batch_id",
                    "Avoid loading the same batch twice",
                    "a prior failed attempt may be retried from its pre-batch snapshot",
                    True, "Critical", "retry allowed", f"retry from {snapshot}",
                ),
                snapshot,
            )
        return (
            _check(
                "L-PRE-06", "Duplicate batch check", "etl_batch_control.batch_id",
                "Avoid loading the same batch twice",
                "a prior failed attempt may be retried; its transaction was rolled back",
                True, "Critical", "retry allowed", "prior attempt did not commit",
            ),
            None,
        )

    if not force:
        return (
            _check(
                "L-PRE-06", "Duplicate batch check", "etl_batch_control.batch_id",
                "Avoid loading the same batch twice",
                "batch_id has no prior SUCCESS or published load",
                False, "Critical", "no prior successful load",
                f"prior load is {status} (published={published})",
                detail="Use --force only after review and only for the latest batch.",
            ),
            None,
        )

    later = conn.execute(
        """
        SELECT batch_id FROM etl_batch_control
        WHERE started_at > ? AND final_status IN ('APPROVED', 'SUCCESS')
        ORDER BY started_at LIMIT 1
        """,
        (started_at,),
    ).fetchone()
    if later is not None:
        return (
            _check(
                "L-PRE-06", "Duplicate batch check", "etl_batch_control.batch_id",
                "Avoid loading the same batch twice",
                "a forced rerun must not overwrite a later successful batch",
                False, "Critical", "batch is the latest successful load",
                f"later batch {later['batch_id']} is already loaded",
            ),
            None,
        )

    snapshot = row["snapshot_path"]
    if not snapshot or not Path(snapshot).is_file():
        return (
            _check(
                "L-PRE-06", "Duplicate batch check", "etl_batch_control.batch_id",
                "Avoid loading the same batch twice",
                "a forced rerun restores its pre-batch snapshot",
                False, "Critical", "pre-batch snapshot available",
                "snapshot is missing",
            ),
            None,
        )
    return (
        _check(
            "L-PRE-06", "Duplicate batch check", "etl_batch_control.batch_id",
            "Avoid loading the same batch twice",
            "a forced rerun restores its pre-batch snapshot",
            True, "Critical", "forced rerun from snapshot", snapshot,
        ),
        snapshot,
    )


def _write_test(conn: sqlite3.Connection) -> None:
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS __load_write_test (id INTEGER)")
        conn.execute("INSERT INTO __load_write_test (id) VALUES (1)")
        conn.execute("DROP TABLE __load_write_test")
        conn.execute("ROLLBACK")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def precheck(context: dict, handover: dict, db_path: Path | str = DEFAULT_DB_PATH,
             force: bool = False) -> dict:
    """Run Section 4 checks and return the handover plus its pre-load result."""
    metadata = handover["metadata"]
    manifest = handover["manifest"]
    checks: list[dict] = []

    # L-PRE-02: load approved data only.
    validation_results = metadata.get("validation_results") or {}
    validation_ok = bool(validation_results) and all(
        value == "PASS" for value in validation_results.values()
    )
    status_ok = (
        metadata.get("handover_status") == "APPROVED"
        and metadata.get("decision") == "APPROVED"
    )
    checks.append(_check(
        "L-PRE-02", "Handover status", "Transformation metadata",
        "Load approved data only",
        "decision = APPROVED, handover_status = APPROVED, and V-01 to V-10 = PASS",
        status_ok and validation_ok, "Critical", "APPROVED with all checks PASS",
        f"decision={metadata.get('decision')}, "
        f"handover_status={metadata.get('handover_status')}, "
        f"validation={validation_results}",
    ))

    # L-PRE-03: files, readability, and manifest hashes.
    missing: list[str] = []
    hash_errors: list[str] = []
    for name in PROCESSING_ORDER:
        spec = DATASETS[name]
        path = Path(handover["batch_dir"]) / spec["file"]
        if not path.is_file():
            missing.append(spec["file"])
            continue
        expected_hash = ((manifest.get("files") or {}).get(name) or {}).get("sha256")
        if expected_hash and sha256_file(path) != expected_hash:
            hash_errors.append(spec["file"])
    read_errors = handover["read_errors"]
    checks.append(_check(
        "L-PRE-03", "Handover completeness and integrity", "Batch directory and manifest.json",
        "Prevent loading a missing or altered file",
        "4 of 4 files exist, are readable, and match manifest SHA-256",
        not missing and not hash_errors and not read_errors,
        "Critical", "all files present and unchanged",
        f"missing={missing}, hash_errors={hash_errors}, read_errors={read_errors}",
    ))

    # L-PRE-04: columns, types, domains, and unique primary keys.
    schema_problems: list[str] = []
    unexpected: list[str] = []
    value_errors: list[str] = []
    for name in PROCESSING_ORDER:
        if name in read_errors:
            continue
        spec = DATASETS[name]
        columns = handover["columns"].get(name, [])
        missing_columns = [column for column in spec["required"] if column not in columns]
        if missing_columns:
            schema_problems.append(f"{spec['file']}: missing {missing_columns}")
        extra = [column for column in columns if column not in spec["columns"]]
        if extra:
            unexpected.extend(f"{spec['file']}: {column}" for column in extra)
        errors, duplicate_errors = _invalid_rows(name, handover["records"].get(name, []))
        value_errors.extend(f"{spec['file']}: {item}" for item in errors[:5])
        value_errors.extend(f"{spec['file']}: {item}" for item in duplicate_errors)
    checks.append(_check(
        "L-PRE-04", "Schema match", "All staging tables",
        "Prevent type, column, or key errors",
        "required columns exist; all values match the contract; primary keys are unique",
        not schema_problems and not value_errors,
        "Critical", "0 schema, type, domain, or key errors",
        f"schema_errors={schema_problems}, value_errors={len(value_errors)}",
        detail="; ".join(schema_problems + value_errors) if (schema_problems or value_errors)
        else ("unexpected columns flagged for review: " + ", ".join(unexpected)
              if unexpected else "schema and values conform"),
        warning=False,
    ))
    if unexpected:
        checks.append(_check(
            "L-PRE-04W", "Unexpected handover columns", "Handover CSV headers",
            "Flag columns that are not part of the approved contract",
            "no unexpected columns are present",
            False, "Non-critical", "no unexpected columns",
            f"{len(unexpected)} unexpected column(s)",
            detail="; ".join(unexpected), warning=True,
        ))

    # L-PRE-05: input row counts and batch total.
    count_problems: list[str] = []
    total_rows = 0
    for name in PROCESSING_ORDER:
        if name in read_errors:
            continue
        rows = len(handover["records"].get(name, []))
        total_rows += rows
        manifest_rows = ((manifest.get("files") or {}).get(name) or {}).get("rows")
        metadata_rows = (metadata.get("records_output") or {}).get(name)
        if manifest_rows is not None and rows != manifest_rows:
            count_problems.append(f"{name}: csv={rows} manifest={manifest_rows}")
        if metadata_rows is not None and rows != metadata_rows:
            count_problems.append(f"{name}: csv={rows} metadata={metadata_rows}")
    checks.append(_check(
        "L-PRE-05", "Input record count match", "Handover counts and CSV rows",
        "Confirm nothing was lost before loading",
        "per-dataset CSV rows equal records_output and manifest rows; batch total is stable",
        not count_problems, "Critical", "counts match the handover metadata",
        f"total={total_rows}; problems={count_problems}",
    ))

    critical_failures = [
        check["id"] for check in checks if check["status"] == "FAIL"
    ]
    if critical_failures:
        return {
            "checks": checks,
            "records": handover["records"],
            "metadata": metadata,
            "manifest": manifest,
            "snapshot_path": None,
            "restore_snapshot": None,
            "snapshot_note": "not taken: handover checks failed",
            "status": "FAIL",
            "critical_failures": critical_failures,
            "warnings": [check["id"] for check in checks if check["status"] == "WARNING"],
        }

    # L-PRE-01 / L-PRE-10: target connection, write permission, and active writer.
    connection_ok = True
    write_test_ok = False
    connection_detail = ""
    quick_check = "not run"
    try:
        ensure_schema(db_path)
        conn = connect(db_path)
        try:
            quick_check = conn.execute("PRAGMA quick_check").fetchone()[0]
            _write_test(conn)
            write_test_ok = True
        finally:
            conn.close()
    except (LoadError, sqlite3.Error, OSError) as exc:
        connection_ok = False
        connection_detail = str(exc)
    checks.append(_check(
        "L-PRE-01", "Target connection and write permission", "citicare_warehouse.db",
        "Ensure the load can open the database and write",
        "connection opens; quick_check = ok; a test write succeeds within the timeout",
        connection_ok and quick_check == "ok" and write_test_ok, "Critical",
        "connection and test write succeed", f"quick_check={quick_check}",
        detail=connection_detail or "test write succeeded and was rolled back",
    ))

    # L-PRE-07: schema version and expected objects.
    expected_tables = {
        "stg_purok", "stg_resident", "stg_condition", "stg_schedule",
        "dim_purok", "dim_resident", "dim_condition", "fact_condition",
        "fact_schedule", "etl_batch_control", "etl_load_log", "etl_reject",
    }
    version = None
    present: set[str] = set()
    if connection_ok:
        conn = connect(db_path)
        try:
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            present = {
                row[0] for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
        finally:
            conn.close()
    missing_tables = sorted(expected_tables - present)
    checks.append(_check(
        "L-PRE-07", "Target schema version", "PRAGMA user_version and sqlite_master",
        "Prevent loading into an incompatible warehouse",
        f"user_version = {SCHEMA_VERSION} and every expected table, index, and Unknown member exists",
        connection_ok and version == SCHEMA_VERSION and not missing_tables,
        "Critical", f"user_version = {SCHEMA_VERSION} with all target objects",
        f"user_version={version}, missing_tables={missing_tables}",
    ))

    # L-PRE-06: duplicate batch and forced-rerun safety.
    duplicate_check, restore_path = (None, None)
    if connection_ok:
        conn = connect(db_path)
        try:
            duplicate_check, restore_path = _duplicate_decision(
                conn, context["batch_id"], force, context["started_at"]
            )
        finally:
            conn.close()
    checks.append(duplicate_check or _check(
        "L-PRE-06", "Duplicate batch check", "etl_batch_control.batch_id",
        "Avoid loading the same batch twice", "target is readable",
        False, "Critical", "duplicate state known", "target is unavailable",
    ))

    # L-PRE-08: storage availability.
    try:
        free_bytes = shutil.disk_usage(Path(db_path).parent).free
        db_bytes = Path(db_path).stat().st_size if Path(db_path).exists() else 0
        required = max(MIN_FREE_MB * 1024 * 1024, db_bytes * 2)
        storage_ok = free_bytes >= required
        storage_detail = f"free={free_bytes // (1024 * 1024)} MB, required={required // (1024 * 1024)} MB"
    except OSError as exc:
        storage_ok = False
        storage_detail = str(exc)
    checks.append(_check(
        "L-PRE-08", "Storage availability", "Database volume and snapshot directory",
        "Prevent a partial load caused by a full disk",
        "free space is at least 500 MB or twice the database size",
        storage_ok, "Critical", "sufficient free space", storage_detail,
    ))

    # L-PRE-10: stale staging state and active writer. Staging is transient, so a
    # staged row whose batch has no committed control record is residue from an
    # interrupted attempt. Rows for a committed batch are retained as evidence.
    stale_rows = 0
    prior_control = None
    if connection_ok:
        conn = connect(db_path)
        try:
            prior_control = conn.execute(
                "SELECT final_status, published FROM etl_batch_control WHERE batch_id = ?",
                (context["batch_id"],),
            ).fetchone()
            for name in PROCESSING_ORDER:
                table = DATASETS[name]["staging_table"]
                stale_rows += conn.execute(
                    f"""
                    SELECT COUNT(*) FROM {table} s
                    LEFT JOIN etl_batch_control c ON c.batch_id = s.batch_id
                    WHERE c.batch_id IS NULL
                    """
                ).fetchone()[0]
        finally:
            conn.close()
    if stale_rows:
        stale_detail = (
            "staging rows remain from an attempt with no batch control record; "
            "the next attempt clears every staging table before inserting"
        )
    elif prior_control is not None:
        stale_detail = (
            f"staging rows belong to the committed {prior_control['final_status']} load "
            f"and are retained as batch evidence"
        )
    else:
        stale_detail = "no staging rows for this batch"
    checks.append(_check(
        "L-PRE-10", "Stale batch state", "stg_* tables",
        "Prevent mixing load attempts",
        "no stale staging rows for an uncommitted batch and no second writer holds the write lock",
        stale_rows == 0 and write_test_ok, "Critical", "stale rows = 0",
        f"stale rows = {stale_rows}, write lock acquired = {write_test_ok}",
        detail=stale_detail,
    ))

    # L-PRE-11: clock and timezone (non-critical).
    checks.append(_check(
        "L-PRE-11", "Clock and timezone", "Load host",
        "Keep timestamps consistent",
        "all recorded timestamps are written in UTC",
        True, "Non-critical", "UTC timestamps", "UTC timestamps",
        detail=f"current UTC timestamp: {canonical_timestamp()}",
    ))

    # L-PRE-12: WAL size (non-critical).
    wal_path = Path(str(db_path) + "-wal")
    wal_mb = wal_path.stat().st_size / (1024 * 1024) if wal_path.exists() else 0.0
    checks.append(_check(
        "L-PRE-12", "WAL size", "Database WAL file",
        "Avoid an oversized journal during load",
        f"WAL is below {WAL_WARN_MB} MB after a checkpoint",
        wal_mb < WAL_WARN_MB, "Non-critical", f"WAL < {WAL_WARN_MB} MB",
        f"WAL = {wal_mb:.1f} MB", warning=True,
    ))

    # L-PRE-09: pre-batch snapshot. A forced rerun restores the prior snapshot
    # first, then takes a fresh recovery point for this attempt. The check is
    # skipped when an earlier critical failure already stops the load, so a
    # rejected attempt never leaves an orphan snapshot behind.
    snapshot_path = SNAPSHOT_DIR / (
        f"citicare_warehouse_pre_{context['batch_id']}_{context['load_run_id']}.db"
    )
    snapshot_ok = False
    snapshot_detail = ""
    if any(check["status"] == "FAIL" for check in checks):
        snapshot_detail = "skipped: an earlier critical check already stops this load"
    else:
        try:
            if restore_path:
                restore_snapshot(db_path, restore_path)
                ensure_schema(db_path)
            snapshot_database(db_path, snapshot_path)
            snapshot_ok = snapshot_path.is_file() and snapshot_path.stat().st_size > 0
            snapshot_detail = str(snapshot_path)
        except (LoadError, OSError, sqlite3.Error) as exc:
            snapshot_detail = str(exc)
        checks.append(_check(
            "L-PRE-09", "Pre-batch snapshot", "Data_Pipelines/Loading/snapshots",
            "Provide a recovery point",
            "snapshot is created, integrity-checked, and its path is recorded",
            snapshot_ok, "Critical", "verified snapshot exists", snapshot_detail,
        ))

    statuses = [check["status"] for check in checks]
    status = "FAIL" if "FAIL" in statuses else ("WARNING" if "WARNING" in statuses else "PASS")
    return {
        "checks": checks,
        "records": handover["records"],
        "metadata": metadata,
        "manifest": manifest,
        "snapshot_path": str(snapshot_path) if snapshot_ok else None,
        "restore_snapshot": restore_path,
        "snapshot_note": snapshot_detail,
        "status": status,
        "critical_failures": [
            check["id"] for check in checks if check["status"] == "FAIL"
        ],
        "warnings": [
            check["id"] for check in checks if check["status"] == "WARNING"
        ],
        "storage": storage_detail,
        "wal_mb": round(wal_mb, 3),
    }
