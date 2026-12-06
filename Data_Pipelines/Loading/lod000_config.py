"""LOD-000: shared paths, target schema, contract, versions, and helpers.

Everything in this module implements the controlled vocabulary of the CitiCare
Stage 3 Data Load Documentation:

* Section 1.1  approved Transformation handover input
* Section 1.2  SQLite reporting warehouse
* Section 2    target tables and columns
* Section 3    load strategy, load order, and idempotency
* Section 6    load metadata fields and version identifiers
* Section 7    log, reject, snapshot, and access paths
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path

STAGE_DIR = Path(__file__).resolve().parent
PIPELINES_DIR = STAGE_DIR.parent
TRANSFORMATION_DIR = PIPELINES_DIR / "Transformation"
DEFAULT_INPUT_DIR = TRANSFORMATION_DIR / "output"

DATA_DIR = STAGE_DIR / "data"
DEFAULT_DB_PATH = Path(os.getenv("CITICARE_LOAD_DB_PATH", DATA_DIR / "citicare_warehouse.db"))
SNAPSHOT_DIR = Path(os.getenv("CITICARE_LOAD_SNAPSHOT_DIR", STAGE_DIR / "snapshots"))
LOG_DIR = Path(os.getenv("CITICARE_LOAD_LOG_DIR", STAGE_DIR / "logs"))
AUDIT_DIR = LOG_DIR / "audit"
REJECT_DIR = Path(os.getenv("CITICARE_LOAD_REJECT_DIR", STAGE_DIR / "rejects"))

CODE_VERSION = os.getenv("CITICARE_LOAD_CODE_VERSION", "LOD-1.0.0")
SCHEMA_VERSION = 4

BUSY_TIMEOUT_MS = int(os.getenv("CITICARE_LOAD_BUSY_TIMEOUT_MS", "30000"))
MIN_FREE_MB = int(os.getenv("CITICARE_LOAD_MIN_FREE_MB", "500"))
MAX_DURATION_SEC = int(os.getenv("CITICARE_LOAD_MAX_DURATION_SEC", "600"))
MAX_RETRIES = int(os.getenv("CITICARE_LOAD_MAX_RETRIES", "2"))
RETRY_DELAY_SEC = int(os.getenv("CITICARE_LOAD_RETRY_DELAY_SEC", "900"))
COUNT_TOLERANCE = float(os.getenv("CITICARE_LOAD_COUNT_TOLERANCE", "0.005"))
WAL_WARN_MB = int(os.getenv("CITICARE_LOAD_WAL_WARN_MB", "50"))

# Section 1.1 / Stage 2 output contract (Stage 2 Section 6.1).
DATASETS = {
    "puroks": {
        "file": "puroks.csv",
        "primary_key": "purok_id",
        "staging_table": "stg_purok",
        "columns": ["purok_id", "name"],
        "types": {"purok_id": "integer", "name": "text"},
        "required": ["purok_id", "name"],
    },
    "residents": {
        "file": "residents.csv",
        "primary_key": "resident_id",
        "staging_table": "stg_resident",
        "columns": ["resident_id", "purok_id", "risk_level"],
        "types": {"resident_id": "integer", "purok_id": "integer", "risk_level": "text"},
        "required": ["resident_id", "purok_id", "risk_level"],
    },
    "resident_chronic_conditions": {
        "file": "resident_chronic_conditions.csv",
        "primary_key": "condition_id",
        "staging_table": "stg_condition",
        "columns": ["condition_id", "resident_id", "condition_name", "created_at"],
        "types": {
            "condition_id": "integer",
            "resident_id": "integer",
            "condition_name": "text",
            "created_at": "timestamp",
        },
        "required": ["condition_id", "resident_id", "condition_name", "created_at"],
    },
    "schedules": {
        "file": "schedules.csv",
        "primary_key": "schedule_id",
        "staging_table": "stg_schedule",
        "columns": ["schedule_id", "resident_id", "date", "status"],
        "types": {
            "schedule_id": "integer",
            "resident_id": "integer",
            "date": "date",
            "status": "text",
        },
        "required": ["schedule_id", "resident_id", "date", "status"],
    },
}

PROCESSING_ORDER = ["puroks", "residents", "resident_chronic_conditions", "schedules"]
LOAD_ORDER = ["dim_purok", "dim_resident", "dim_condition", "fact_condition", "fact_schedule"]
DIMENSION_TABLES = frozenset({"dim_purok", "dim_resident", "dim_condition"})
FACT_TABLES = frozenset({"fact_condition", "fact_schedule"})

APPROVED_RISK_LEVELS = frozenset({"LOW", "MODERATE", "HIGH", "CRITICAL"})
APPROVED_SCHEDULE_STATUSES = frozenset({"COMPLETED", "MISSED", "CANCELLED"})

ISO_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ISO_TIMESTAMP_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$"
)

UNKNOWN_KEY = -1
UNKNOWN_LABEL = "Unknown"

# Section 2: target schema. ``STRICT`` tables make SQLite enforce declared
# types instead of silently applying type affinity.
DDL = [
    """
    CREATE TABLE IF NOT EXISTS stg_purok (
        purok_id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        batch_id TEXT NOT NULL,
        load_run_id TEXT NOT NULL,
        staged_at TEXT NOT NULL,
        row_hash TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS stg_resident (
        resident_id INTEGER PRIMARY KEY,
        purok_id INTEGER NOT NULL,
        risk_level TEXT NOT NULL,
        batch_id TEXT NOT NULL,
        load_run_id TEXT NOT NULL,
        staged_at TEXT NOT NULL,
        row_hash TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS stg_condition (
        condition_id INTEGER PRIMARY KEY,
        resident_id INTEGER NOT NULL,
        condition_name TEXT NOT NULL,
        created_at TEXT NOT NULL,
        batch_id TEXT NOT NULL,
        load_run_id TEXT NOT NULL,
        staged_at TEXT NOT NULL,
        row_hash TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS stg_schedule (
        schedule_id INTEGER PRIMARY KEY,
        resident_id INTEGER NOT NULL,
        schedule_date TEXT NOT NULL,
        status TEXT NOT NULL,
        batch_id TEXT NOT NULL,
        load_run_id TEXT NOT NULL,
        staged_at TEXT NOT NULL,
        row_hash TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS dim_purok (
        purok_key INTEGER PRIMARY KEY AUTOINCREMENT,
        purok_id INTEGER NOT NULL UNIQUE,
        name TEXT NOT NULL CHECK (length(trim(name)) > 0),
        is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
        load_batch_id TEXT NOT NULL,
        first_loaded_at TEXT NOT NULL,
        last_updated_at TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS dim_resident (
        resident_key INTEGER PRIMARY KEY AUTOINCREMENT,
        resident_id INTEGER NOT NULL,
        purok_id INTEGER NOT NULL,
        purok_key INTEGER NOT NULL REFERENCES dim_purok(purok_key),
        risk_level TEXT NOT NULL
            CHECK (risk_level IN ('LOW', 'MODERATE', 'HIGH', 'CRITICAL')),
        effective_from TEXT NOT NULL,
        effective_to TEXT,
        is_current INTEGER NOT NULL DEFAULT 1 CHECK (is_current IN (0, 1)),
        row_hash TEXT NOT NULL,
        load_batch_id TEXT NOT NULL,
        closed_by_batch_id TEXT,
        loaded_at TEXT NOT NULL,
        CHECK (effective_to IS NULL OR effective_to > effective_from)
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS dim_condition (
        condition_key INTEGER PRIMARY KEY AUTOINCREMENT,
        condition_name TEXT NOT NULL UNIQUE
            CHECK (length(trim(condition_name)) > 0),
        is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
        load_batch_id TEXT NOT NULL,
        first_loaded_at TEXT NOT NULL,
        last_updated_at TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS fact_condition (
        condition_event_key INTEGER PRIMARY KEY AUTOINCREMENT,
        condition_id INTEGER NOT NULL UNIQUE,
        resident_key INTEGER NOT NULL REFERENCES dim_resident(resident_key),
        condition_key INTEGER NOT NULL REFERENCES dim_condition(condition_key),
        recorded_at TEXT NOT NULL,
        batch_id TEXT NOT NULL,
        loaded_at TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS fact_schedule (
        schedule_key INTEGER PRIMARY KEY AUTOINCREMENT,
        schedule_id INTEGER NOT NULL UNIQUE,
        resident_key INTEGER NOT NULL REFERENCES dim_resident(resident_key),
        schedule_date TEXT NOT NULL,
        status TEXT NOT NULL
            CHECK (status IN ('COMPLETED', 'MISSED', 'CANCELLED')),
        batch_id TEXT NOT NULL,
        loaded_at TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS etl_batch_control (
        batch_id TEXT PRIMARY KEY,
        transformation_run_id TEXT NOT NULL,
        parent_extraction_run_id TEXT,
        load_run_id TEXT NOT NULL,
        batch_window TEXT,
        final_status TEXT NOT NULL,
        published INTEGER NOT NULL DEFAULT 0 CHECK (published IN (0, 1)),
        published_at TEXT,
        received_rows INTEGER NOT NULL DEFAULT 0,
        loaded_rows INTEGER NOT NULL DEFAULT 0,
        rejected_rows INTEGER NOT NULL DEFAULT 0,
        pre_load_result TEXT,
        post_load_result TEXT,
        snapshot_path TEXT,
        started_at TEXT NOT NULL,
        finished_at TEXT
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS etl_load_log (
        load_run_id TEXT NOT NULL,
        transformation_run_id TEXT NOT NULL,
        parent_extraction_run_id TEXT,
        batch_id TEXT NOT NULL,
        batch_window TEXT,
        table_name TEXT NOT NULL,
        load_type TEXT NOT NULL,
        load_start_ts TEXT NOT NULL,
        load_end_ts TEXT,
        load_duration_sec REAL,
        records_received INTEGER NOT NULL DEFAULT 0,
        records_inserted INTEGER NOT NULL DEFAULT 0,
        records_updated INTEGER NOT NULL DEFAULT 0,
        records_unchanged INTEGER NOT NULL DEFAULT 0,
        records_versions_inserted INTEGER NOT NULL DEFAULT 0,
        records_rejected INTEGER NOT NULL DEFAULT 0,
        rows_deleted_for_rerun INTEGER NOT NULL DEFAULT 0,
        status TEXT NOT NULL,
        pre_load_result TEXT,
        post_load_result TEXT,
        error_code TEXT,
        error_message TEXT,
        load_code_version TEXT NOT NULL,
        db_path TEXT NOT NULL,
        snapshot_path TEXT,
        transaction_id TEXT,
        PRIMARY KEY (load_run_id, table_name)
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS etl_reject (
        reject_id INTEGER PRIMARY KEY AUTOINCREMENT,
        load_run_id TEXT NOT NULL,
        batch_id TEXT NOT NULL,
        table_name TEXT NOT NULL,
        source_pk TEXT,
        column_name TEXT,
        raw_value TEXT,
        reason_code TEXT NOT NULL,
        reason TEXT,
        rejected_at TEXT NOT NULL
    ) STRICT
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_resident_current "
    "ON dim_resident (resident_id) WHERE is_current = 1",
    "CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_resident_version "
    "ON dim_resident (resident_id, effective_from)",
    "CREATE INDEX IF NOT EXISTS ix_dim_resident_purok "
    "ON dim_resident (purok_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_condition_batch "
    "ON fact_condition (batch_id)",
    "CREATE INDEX IF NOT EXISTS ix_fact_condition_resident "
    "ON fact_condition (resident_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_condition_condition "
    "ON fact_condition (condition_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_schedule_batch "
    "ON fact_schedule (batch_id)",
    "CREATE INDEX IF NOT EXISTS ix_fact_schedule_resident "
    "ON fact_schedule (resident_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_schedule_date_status "
    "ON fact_schedule (schedule_date, status)",
    "CREATE INDEX IF NOT EXISTS ix_etl_reject_batch "
    "ON etl_reject (batch_id)",
    "CREATE INDEX IF NOT EXISTS ix_etl_load_log_batch "
    "ON etl_load_log (batch_id)",
]

VIEWS = [
    """
    CREATE VIEW IF NOT EXISTS vw_current_resident AS
    SELECT dr.resident_key, dr.resident_id, dp.purok_id, dp.name AS purok_name,
           dr.risk_level, dr.effective_from, dr.load_batch_id
    FROM dim_resident dr
    JOIN dim_purok dp ON dp.purok_key = dr.purok_key
    WHERE dr.is_current = 1
    """,
    """
    CREATE VIEW IF NOT EXISTS vw_schedule_detail AS
    SELECT fs.schedule_id, dr.resident_id, dr.risk_level, dr.is_current,
           dp.purok_id, dp.name AS purok_name, fs.schedule_date, fs.status,
           fs.batch_id
    FROM fact_schedule fs
    JOIN dim_resident dr ON dr.resident_key = fs.resident_key
    JOIN dim_purok dp ON dp.purok_key = dr.purok_key
    """,
    """
    CREATE VIEW IF NOT EXISTS vw_condition_detail AS
    SELECT fc.condition_id, dr.resident_id, dr.risk_level, dr.is_current,
           dp.purok_id, dp.name AS purok_name, dc.condition_name,
           fc.recorded_at, fc.batch_id
    FROM fact_condition fc
    JOIN dim_resident dr ON dr.resident_key = fc.resident_key
    JOIN dim_purok dp ON dp.purok_key = dr.purok_key
    JOIN dim_condition dc ON dc.condition_key = fc.condition_key
    """,
]


class LoadError(Exception):
    """A controlled load failure with an approved error code (Section 6)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def canonical_timestamp(value: datetime | None = None) -> str:
    """Return a fixed-width ISO 8601 UTC timestamp (Section 2.4)."""
    value = value or utc_now()
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    value = value.astimezone(timezone.utc)
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def iso_timestamp(value: datetime | None = None) -> str:
    """Alias used by log records; the canonical form is always fixed-width."""
    return canonical_timestamp(value)


def new_load_run_id(batch_id: str) -> str:
    suffix = hashlib.sha256(
        f"{batch_id}|{canonical_timestamp()}|{os.getpid()}".encode("utf-8")
    ).hexdigest()[:8]
    return f"CITICARE_LOAD_{utc_now():%Y%m%d}_{suffix}"


def new_transaction_id(load_run_id: str) -> str:
    return f"TX_{load_run_id.rsplit('_', 1)[-1]}_{utc_now():%H%M%S}"


def normalize_text(value: object) -> str:
    return " ".join(str(value if value is not None else "").split())


def to_int(value: object) -> int | None:
    text = normalize_text(value)
    if text == "":
        return None
    try:
        return int(text)
    except ValueError:
        return None


def parse_iso_date(value: object) -> date | None:
    text = normalize_text(value)
    if not ISO_DATE_PATTERN.match(text):
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def parse_iso_timestamp(value: object) -> datetime | None:
    text = normalize_text(value)
    if not ISO_TIMESTAMP_PATTERN.match(text):
        return None
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        return datetime.fromisoformat(candidate).astimezone(timezone.utc)
    except ValueError:
        return None


def row_hash(*values: object) -> str:
    payload = "|".join("" if value is None else str(value) for value in values)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_json(path: Path) -> dict:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise LoadError("JSON_READ_ERROR", f"{path}: {exc}") from exc


def write_json(path: Path, payload: object) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")


def append_event(path: Path, level: str, run_id: str, process: str, event: str,
                 fields: dict, timestamp: str | None = None) -> None:
    """Append one structured event to a line-oriented audit log (Section 6)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    timestamp = timestamp or iso_timestamp()
    with path.open("a", encoding="utf-8") as handle:
        handle.write(
            f"{timestamp} [{level}] citicare.load "
            f"process={process} run_id={run_id} event={event}\n"
        )
        for key, value in fields.items():
            text = "" if value is None else str(value).replace("\n", " ")
            handle.write(f'  {key}: "{text}"\n')
        handle.write("\n")


def connect(db_path: Path | str = DEFAULT_DB_PATH, readonly: bool = False) -> sqlite3.Connection:
    """Open the warehouse with foreign keys, WAL, and a bounded busy timeout."""
    path = Path(db_path)
    if readonly:
        uri = f"file:{path.as_posix()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=BUSY_TIMEOUT_MS / 1000,
                               isolation_level=None)
        conn.execute("PRAGMA query_only = ON")
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path), timeout=BUSY_TIMEOUT_MS / 1000,
                               isolation_level=None)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = FULL")
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
    return conn


def ensure_schema(db_path: Path | str = DEFAULT_DB_PATH) -> None:
    """Create the documented target schema and seed the Unknown members."""
    if sqlite3.sqlite_version_info < (3, 37, 0):
        raise LoadError(
            "SQLITE_VERSION_UNSUPPORTED",
            f"SQLite {sqlite3.sqlite_version} is too old; STRICT tables require 3.37+.",
        )
    conn = connect(db_path)
    try:
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        if version not in (0, SCHEMA_VERSION):
            raise LoadError(
                "SCHEMA_VERSION_MISMATCH",
                f"Warehouse user_version is {version}; expected {SCHEMA_VERSION}.",
            )
        conn.execute("BEGIN IMMEDIATE")
        for statement in DDL:
            conn.execute(statement)
        for statement in VIEWS:
            conn.execute(statement)
        now = canonical_timestamp()
        conn.execute(
            """
            INSERT OR IGNORE INTO dim_purok
                (purok_key, purok_id, name, is_active, load_batch_id,
                 first_loaded_at, last_updated_at)
            VALUES (?, ?, ?, 0, 'SEED', ?, ?)
            """,
            (UNKNOWN_KEY, UNKNOWN_KEY, UNKNOWN_LABEL, now, now),
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO dim_condition
                (condition_key, condition_name, is_active, load_batch_id,
                 first_loaded_at, last_updated_at)
            VALUES (?, ?, 0, 'SEED', ?, ?)
            """,
            (UNKNOWN_KEY, UNKNOWN_LABEL, now, now),
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO dim_resident
                (resident_key, resident_id, purok_id, purok_key, risk_level,
                 effective_from, effective_to, is_current, row_hash,
                 load_batch_id, closed_by_batch_id, loaded_at)
            VALUES (?, ?, ?, ?, 'LOW', '1900-01-01T00:00:00.000000Z',
                    '9999-12-31T23:59:59.999999Z', 0, ?, 'SEED', NULL, ?)
            """,
            (UNKNOWN_KEY, UNKNOWN_KEY, UNKNOWN_KEY, UNKNOWN_KEY,
             row_hash(UNKNOWN_LABEL), now),
        )
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def snapshot_database(db_path: Path | str, snapshot_path: Path | str) -> Path:
    """Create a verified pre-batch snapshot using the SQLite backup API."""
    db_path = Path(db_path)
    snapshot_path = Path(snapshot_path)
    snapshot_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = snapshot_path.with_suffix(snapshot_path.suffix + ".tmp")
    if temp_path.exists():
        temp_path.unlink()

    source = sqlite3.connect(str(db_path), timeout=BUSY_TIMEOUT_MS / 1000)
    try:
        source.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        destination = sqlite3.connect(str(temp_path))
        try:
            with destination:
                source.backup(destination)
            result = destination.execute("PRAGMA integrity_check").fetchone()[0]
        finally:
            destination.close()
    finally:
        source.close()

    if result != "ok":
        temp_path.unlink(missing_ok=True)
        raise LoadError("SNAPSHOT_INVALID", f"Snapshot integrity check failed: {result}")
    if snapshot_path.exists():
        snapshot_path.unlink()
    temp_path.replace(snapshot_path)
    return snapshot_path


def restore_snapshot(db_path: Path | str, snapshot_path: Path | str) -> None:
    """Restore a pre-batch snapshot. No warehouse connection may be open."""
    db_path = Path(db_path)
    snapshot_path = Path(snapshot_path)
    if not snapshot_path.is_file():
        raise LoadError("SNAPSHOT_MISSING", f"Snapshot not found: {snapshot_path}")
    for suffix in ("-wal", "-shm"):
        sidecar = Path(str(db_path) + suffix)
        sidecar.unlink(missing_ok=True)
    temp_path = Path(str(db_path) + ".restore")
    shutil.copy2(snapshot_path, temp_path)
    temp_path.replace(db_path)


def find_latest_batch(output_dir: Path | str = DEFAULT_INPUT_DIR) -> Path:
    """Return the most recent APPROVED Stage 2 handover directory."""
    output_dir = Path(output_dir)
    candidates: list[tuple[str, Path]] = []
    for path in output_dir.glob("BATCH_*"):
        metadata_path = path / "metadata.json"
        if not path.is_dir() or not metadata_path.is_file():
            continue
        try:
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if metadata.get("handover_status") != "APPROVED":
            continue
        candidates.append((str(metadata.get("end_timestamp") or ""), path))
    if not candidates:
        raise LoadError(
            "HANDOVER_NOT_FOUND",
            f"No APPROVED Stage 2 batch was found in {output_dir}.",
        )
    return max(candidates, key=lambda item: item[0])[1]


def batch_directory(batch_id: str, output_dir: Path | str = DEFAULT_INPUT_DIR) -> Path:
    path = Path(output_dir) / batch_id
    if not (path / "metadata.json").is_file():
        raise LoadError("HANDOVER_NOT_FOUND", f"No handover found for {batch_id} in {output_dir}.")
    return path


def table_counts(conn: sqlite3.Connection) -> dict:
    """Return row counts for the documented business tables."""
    return {
        table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        for table in LOAD_ORDER
    }
