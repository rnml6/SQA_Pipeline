"""Run the CitiCare Stage 3 data load.

Pipeline (Section 1.3):

    1. read and validate the approved Stage 2 handover
    2. run pre-load checks (Section 4)
    3. snapshot the warehouse
    4. stage the four CSV datasets
    5. merge dimensions in parent order
    6. load the two fact tables
    7. validate and reconcile the loaded batch (Section 5)
    8. record metadata, publish, and notify (Sections 6 and 8)

The batch is loaded in one transaction and is idempotent: rerunning the same
batch replaces its fact rows and restores its pre-batch snapshot before the
SCD Type 2 merge is repeated.
"""

from __future__ import annotations

import argparse
import sqlite3
import sys
import time
from pathlib import Path

from lod000_config import (
    CODE_VERSION,
    DEFAULT_DB_PATH,
    DEFAULT_INPUT_DIR,
    LOAD_ORDER,
    MAX_RETRIES,
    RETRY_DELAY_SEC,
    LoadError,
    batch_directory,
    canonical_timestamp,
    connect,
    find_latest_batch,
    new_load_run_id,
    new_transaction_id,
    utc_now,
)
from lod001_precheck import load_handover, precheck
from lod002_stage import stage_all
from lod003_load import load_all
from lod004_validate import validate
from lod005_finalize import (
    list_batches,
    publish_batch,
    record_failure,
    record_success,
    write_artifacts,
    write_failure_artifacts,
)

EXIT_CODES = {
    "APPROVED": 0,
    "MANUAL REVIEW": 1,
    "REJECTED": 2,
    "FAILED": 3,
}


def build_context(metadata: dict, db_path: Path | str) -> dict:
    """Build the Section 6 identity fields from the approved handover."""
    started = utc_now()
    batch_id = metadata.get("batch_id")
    if not batch_id:
        raise LoadError("HANDOVER_METADATA_MISSING", "metadata.json has no batch_id.")
    if not metadata.get("run_id"):
        raise LoadError("HANDOVER_METADATA_MISSING", "metadata.json has no run_id.")
    return {
        "load_run_id": new_load_run_id(batch_id),
        "batch_id": batch_id,
        "transformation_run_id": metadata["run_id"],
        "parent_extraction_run_id": metadata.get("parent_run_id"),
        "batch_window": metadata.get("batch_window"),
        "started_at": canonical_timestamp(started),
        "batch_ts": canonical_timestamp(started),
        "db_path": str(Path(db_path).resolve()),
        "snapshot_path": None,
        "transaction_id": None,
        "duration_seconds": 0.0,
    }


def _fallback_context(batch_dir: Path, db_path: Path | str) -> dict:
    batch_id = Path(batch_dir).name or "UNKNOWN_BATCH"
    return {
        "load_run_id": new_load_run_id(batch_id),
        "batch_id": batch_id,
        "transformation_run_id": "UNKNOWN",
        "parent_extraction_run_id": None,
        "batch_window": None,
        "started_at": canonical_timestamp(),
        "batch_ts": canonical_timestamp(),
        "db_path": str(Path(db_path).resolve()),
        "snapshot_path": None,
        "transaction_id": None,
        "duration_seconds": 0.0,
    }


def _error_code(exc: Exception) -> str:
    if isinstance(exc, LoadError):
        return exc.code
    if isinstance(exc, sqlite3.OperationalError):
        return "SQLITE_ERROR"
    if isinstance(exc, sqlite3.IntegrityError):
        return "SQLITE_CONSTRAINT"
    return "LOAD_ERROR"


def _retryable(exc: Exception) -> bool:
    text = str(exc).lower()
    return isinstance(exc, sqlite3.OperationalError) and any(
        token in text for token in ("locked", "busy", "disk i/o", "unable to open")
    )


def _safe_record_failure(context: dict, precheck_result: dict | None,
                         error_code: str, error_message: str,
                         load_result: dict | None = None) -> None:
    """Record a failed batch without masking the original error."""
    try:
        conn = connect(context["db_path"])
        try:
            conn.execute("BEGIN IMMEDIATE")
            record_failure(
                conn, context, precheck_result, error_code, error_message,
                load_result=load_result,
            )
            conn.execute("COMMIT")
        finally:
            conn.close()
    except Exception:
        pass


def _fail(context: dict, precheck_result: dict | None, exc: Exception,
          load_result: dict | None = None) -> dict:
    code = _error_code(exc)
    message = str(exc)
    _safe_record_failure(context, precheck_result, code, message, load_result)
    write_failure_artifacts(context, precheck_result, code, message)
    return {
        "context": context,
        "precheck": precheck_result,
        "validation": None,
        "stage": None,
        "load": load_result,
        "decision": "FAILED",
        "error_code": code,
        "error_message": message,
        "retryable": _retryable(exc),
    }


def run_once(batch_dir: Path | str, db_path: Path | str = DEFAULT_DB_PATH,
             force: bool = False) -> dict:
    """Execute one load attempt and return its pre-load, load, and post-load result."""
    started = time.perf_counter()
    batch_dir = Path(batch_dir)
    context: dict | None = None
    precheck_result: dict | None = None
    conn: sqlite3.Connection | None = None

    try:
        handover = load_handover(batch_dir)
        context = build_context(handover["metadata"], db_path)
        precheck_result = precheck(context, handover, db_path, force)
    except Exception as exc:
        context = context or _fallback_context(batch_dir, db_path)
        return _fail(context, precheck_result, exc)

    context["snapshot_path"] = precheck_result.get("snapshot_path")
    if precheck_result["critical_failures"]:
        message = (
            "Critical pre-load check(s) failed: "
            + ", ".join(precheck_result["critical_failures"])
        )
        _safe_record_failure(context, precheck_result, "PRECHECK_FAILED", message)
        write_failure_artifacts(
            context, precheck_result, "PRECHECK_FAILED", message
        )
        return {
            "context": context,
            "precheck": precheck_result,
            "validation": None,
            "stage": None,
            "load": None,
            "decision": "REJECTED",
            "error_code": "PRECHECK_FAILED",
            "error_message": message,
            "retryable": False,
        }

    context["transaction_id"] = new_transaction_id(context["load_run_id"])

    try:
        conn = connect(db_path)
        conn.execute("BEGIN IMMEDIATE")
        stage_metrics = stage_all(conn, precheck_result["records"], context)
        load_result = load_all(conn, context)
        validation = validate(
            conn, context, precheck_result, load_result, stage_metrics
        )
        context["duration_seconds"] = round(time.perf_counter() - started, 3)

        if validation["decision"] == "REJECTED":
            conn.execute("ROLLBACK")
            conn.close()
            conn = None
            failed = [
                check for check in validation["checks"] if check["status"] == "FAIL"
            ]
            message = (
                f"{failed[0]['id']}: {failed[0]['name']}" if failed
                else "Post-load validation failed"
            )
            _safe_record_failure(
                context, precheck_result, "VALIDATION_FAILED", message,
                load_result=load_result,
            )
            write_artifacts(
                context, precheck_result, validation, stage_metrics, load_result
            )
            return {
                "context": context,
                "precheck": precheck_result,
                "validation": validation,
                "stage": stage_metrics,
                "load": load_result,
                "decision": "REJECTED",
                "error_code": "VALIDATION_FAILED",
                "error_message": message,
                "retryable": False,
            }

        record_success(
            conn, context, precheck_result, validation, stage_metrics, load_result
        )
        conn.execute("COMMIT")
    except Exception as exc:
        if conn is not None and conn.in_transaction:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
        return _fail(context, precheck_result, exc, locals().get("load_result"))
    finally:
        if conn is not None:
            conn.close()

    write_artifacts(
        context, precheck_result, validation, stage_metrics, load_result
    )
    return {
        "context": context,
        "precheck": precheck_result,
        "validation": validation,
        "stage": stage_metrics,
        "load": load_result,
        "decision": validation["decision"],
        "error_code": None,
        "error_message": None,
        "retryable": False,
    }


def _check_sort_key(check: dict) -> tuple:
    """Order L-PRE-01 .. L-PRE-12 and L-POST-01 .. L-POST-12 numerically."""
    check_id = str(check.get("id", ""))
    prefix, _, suffix = check_id.partition("-")
    family, _, number = suffix.partition("-")
    digits = "".join(character for character in number if character.isdigit())
    extra = "".join(character for character in number if not character.isdigit())
    return (prefix, family, int(digits or 0), extra)


def print_summary(result: dict) -> None:
    context = result["context"]
    print("\nCitiCare Stage 3 - Data Load")
    print(f"batch_id                {context['batch_id']}")
    print(f"load_run_id             {context['load_run_id']}")
    print(f"transformation_run_id   {context['transformation_run_id']}")
    print(f"batch_window            {context.get('batch_window')}")
    print(f"database                {context['db_path']}")
    print(f"code_version            {CODE_VERSION}")

    precheck_result = result.get("precheck")
    if precheck_result:
        print("\nPre-load checks")
        for check in sorted(precheck_result["checks"], key=_check_sort_key):
            print(f"  {check['id']:<10} {check['status']:<8} {check['name']}")

    validation = result.get("validation")
    if validation:
        print("\nPost-load checks")
        for check in sorted(validation["checks"], key=_check_sort_key):
            print(f"  {check['id']:<10} {check['status']:<8} {check['name']}")

        print("\nRecord counts")
        print(f"  {'table':<20} {'recv':>6} {'ins':>6} {'upd':>6} "
              f"{'unch':>6} {'rej':>5}")
        for table in LOAD_ORDER:
            item = validation["metrics"]["tables"][table]
            print(f"  {table:<20} {item['records_received']:>6} "
                  f"{item['records_inserted']:>6} {item['records_updated']:>6} "
                  f"{item['records_unchanged']:>6} {item['records_rejected']:>5}")
        print(f"  {'BATCH':<20} {validation['metrics']['batch_received']:>6} "
              f"{validation['metrics']['batch_loaded']:>6} {0:>6} {0:>6} "
              f"{validation['metrics']['batch_rejected']:>5}")

    print(f"\nSnapshot                {context.get('snapshot_path')}")
    print(f"Decision                {result['decision']}")
    if result.get("error_message"):
        print(f"Error                   {result['error_code']}: {result['error_message']}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="CitiCare Stage 3 data load")
    parser.add_argument("--batch", default=None,
                        help="Approved Stage 2 batch ID (default: latest APPROVED batch)")
    parser.add_argument("--input-dir", default=None,
                        help=f"Stage 2 output directory (default: {DEFAULT_INPUT_DIR})")
    parser.add_argument("--db-path", default=str(DEFAULT_DB_PATH),
                        help="SQLite warehouse path")
    parser.add_argument("--force", action="store_true",
                        help="Rerun the latest already-loaded batch from its snapshot")
    parser.add_argument("--approve", metavar="BATCH_ID", default=None,
                        help="Publish a MANUAL REVIEW batch after review")
    parser.add_argument("--reviewer", default=None,
                        help="Reviewer name for --approve")
    parser.add_argument("--list", action="store_true",
                        help="List loaded batches and their publication state")
    parser.add_argument("--retry-delay", type=int, default=RETRY_DELAY_SEC,
                        help="Seconds between transient-error retries")
    parser.add_argument("--no-retry", action="store_true",
                        help="Disable automatic retries for transient errors")
    args = parser.parse_args(argv)

    if args.list:
        return list_batches(args.db_path)

    if args.approve:
        if not args.reviewer:
            print("--reviewer is required with --approve")
            return 1
        return publish_batch(args.db_path, args.approve, args.reviewer)

    if args.force and not args.batch:
        print("--force requires an explicit --batch.")
        return 2

    input_dir = Path(args.input_dir) if args.input_dir else DEFAULT_INPUT_DIR
    try:
        batch_dir = (
            batch_directory(args.batch, input_dir) if args.batch
            else find_latest_batch(input_dir)
        )
    except LoadError as exc:
        print(f"Load FAILED [{exc.code}]: {exc}")
        return 3

    attempt = 0
    while True:
        result = run_once(batch_dir, args.db_path, force=args.force)
        if (
            result["decision"] == "FAILED"
            and result.get("retryable")
            and not args.no_retry
            and attempt < MAX_RETRIES
        ):
            attempt += 1
            print(
                f"Transient error [{result['error_code']}]; retry "
                f"{attempt}/{MAX_RETRIES} in {args.retry_delay}s."
            )
            if args.retry_delay:
                time.sleep(args.retry_delay)
            continue
        break

    print_summary(result)
    return EXIT_CODES.get(result["decision"], 3)


if __name__ == "__main__":
    sys.exit(main())
