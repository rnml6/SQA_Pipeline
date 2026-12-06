"""Run EXT-001 through EXT-004 with terminal-only results."""

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from ext001_extract import (
    CHECKPOINT_FILE,
    HANDOVER_DIR,
    IMPORT_DIR,
    SourceFileError,
    check_import_folder,
    read_csv_datasets,
)
from ext002_incremental import read_checkpoint, save_checkpoint, select_incremental
from ext003_validate import attach_incremental_checks, attach_reconciliation, validate
from ext004_handover import acceptance, approve_handover, write_result

EXIT_CODES = {
    "APPROVED": 0,
    "MANUAL REVIEW": 1,
    "REJECTED": 2,
    "FAILED": 3,
}


def terminal_summary(result):
    metadata = result.get("metadata", {})
    validation = metadata.get("validation_results", {})
    return {
        "status": result.get("status"),
        "pipeline_run_id": metadata.get("pipeline_run_id"),
        "files": metadata.get("files", []),
        "records_read": metadata.get("records_read", {}),
        "records_extracted": metadata.get("records_extracted", {}),
        "records_rejected": metadata.get("records_rejected", {}),
        "records_excluded": metadata.get("records_excluded", {}),
        "extraction_window": metadata.get("extraction_window", {}),
        "validation_status": validation.get("status"),
        "validation_errors": validation.get("errors", []),
        "validation_warnings": validation.get("warnings", []),
        "error_message": metadata.get("error_message"),
        "extraction_duration_seconds": metadata.get("extraction_duration_seconds"),
        "handover": result.get("handover"),
        "quarantine": metadata.get("quarantine"),
        "exclusions": metadata.get("exclusions"),
        "log_directory": "logs",
    }


def print_terminal_summary(summary):
    sections = {
        "Extraction Summary": [
            "status", "pipeline_run_id", "files", "extraction_window",
        ],
        "Record Counts": [
            "records_read", "records_extracted", "records_rejected", "records_excluded",
        ],
        "Validation Summary": [
            "validation_status", "validation_errors", "validation_warnings",
        ],
        "Handover Summary": [
            "error_message", "extraction_duration_seconds", "handover", "quarantine", "exclusions",
            "log_directory",
        ],
    }

    def rows_for(field, value):
        if isinstance(value, dict):
            return [(f"{field} - {key}", item) for key, item in value.items()] \
                or [(field, "None")]
        if isinstance(value, list):
            return [(field, item) for item in value] or [(field, "None")]
        return [(field, value if value not in (None, "") else "None")]

    for section, fields in sections.items():
        rows = []
        for field in fields:
            rows.extend(rows_for(field, summary.get(field)))
        if not rows:
            rows = [(section, "None")]
        width = max(len(field) for field, _ in rows)
        print(f"\n{section}")
        print("Field".ljust(width) + "  Value")
        for field, value in rows:
            print(str(field).ljust(width) + f"  {value}")


def run(import_dir=IMPORT_DIR, handover_dir=HANDOVER_DIR,
        checkpoint_file=CHECKPOINT_FILE, full_load=False):
    """Read the import folder, validate, and publish the approved handover.

    The user places the required CSV exports in the import folder. The handover
    contains only the incremental records selected by the previous successful
    extraction boundary. ``full_load`` deliberately ignores that boundary for an
    initial load or a controlled full reload.
    """
    started_at = datetime.now(timezone.utc).isoformat()
    records = {}
    rejected_rows = {}
    source_check = None
    try:
        source_check = check_import_folder(import_dir)
        if source_check["status"] != "PASS":
            raise SourceFileError(source_check)
        records = read_csv_datasets(import_dir)
        records_read = {name: len(rows) for name, rows in records.items()}
        validation = validate(records, source_check, rejected_rows)
        exclusions = {}
        incremental_rejections = {}
        previous = None
        if full_load or validation["errors"]:
            incremental, warnings = records, []
        else:
            previous = read_checkpoint(checkpoint_file)
            incremental, warnings = select_incremental(
                records, previous, exclusions, incremental_rejections
            )
            if previous:
                attach_incremental_checks(validation, incremental, previous, warnings)
            rejected_rows.update(incremental_rejections)
        records_extracted = {name: len(rows) for name, rows in incremental.items()}
        if not validation["errors"]:
            validation = attach_reconciliation(
                validation, records_read, records_extracted,
                rejected_rows, exclusions,
            )
        status = acceptance(validation, warnings)
        extraction_window = {
            "previous_successful_extraction": previous,
            "current_extraction": started_at,
            "full_load": full_load,
        }
        path, run_id, metadata = write_result(
            handover_dir, status, records_read, records_extracted, validation,
            started_at, extraction_window,
            records=records, incremental=incremental, import_dir=import_dir,
            rejected_rows=rejected_rows, exclusions=exclusions,
        )
        if status == "APPROVED":
            save_checkpoint(checkpoint_file, metadata["extraction_end_timestamp"], run_id)
        return {"status": status, "handover": str(path), "metadata": metadata}
    except SourceFileError as error:
        records_read = {name: len(rows) for name, rows in records.items()}
        check = error.check
        path, _, metadata = write_result(
            handover_dir, "REJECTED", records_read, {},
            {"status": "FAIL", "checks": [check], "errors": [check["detail"]],
             "warnings": []},
            started_at, {"previous_successful_extraction": None,
                         "current_extraction": started_at, "full_load": full_load},
            "CSV_READ_ERROR", records=records, incremental={}, import_dir=import_dir,
        )
        return {"status": "REJECTED", "handover": str(path), "metadata": metadata}
    except (FileNotFoundError, ValueError) as error:
        records_read = {name: len(rows) for name, rows in records.items()}
        path, _, metadata = write_result(
            handover_dir, "REJECTED", records_read, {},
            {"status": "FAIL", "checks": [], "errors": [str(error)], "warnings": []},
            started_at, {"previous_successful_extraction": None,
                         "current_extraction": started_at, "full_load": full_load},
            str(error), records=records, incremental={}, import_dir=import_dir,
            rejected_rows=rejected_rows,
        )
        return {"status": "REJECTED", "handover": str(path), "metadata": metadata}
    except Exception as error:
        records_read = {name: len(rows) for name, rows in records.items()}
        path, _, metadata = write_result(
            handover_dir, "FAILED", records_read, {},
            {"status": "FAIL", "checks": [], "errors": [str(error)], "warnings": []},
            started_at, {"previous_successful_extraction": None,
                         "current_extraction": started_at, "full_load": full_load},
            str(error), records=records, incremental={}, import_dir=import_dir,
            rejected_rows=rejected_rows,
        )
        return {"status": "FAILED", "handover": str(path), "metadata": metadata}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--import-dir", default=str(IMPORT_DIR),
                        help="Folder containing the required CSV imports (default: import)")
    parser.add_argument("--full", action="store_true",
                        help="Ignore the previous extraction boundary and hand over all validated records")
    parser.add_argument("--handover-dir", default=str(HANDOVER_DIR),
                        help="Approved handover directory (default: data/handover)")
    parser.add_argument("--checkpoint-file", default=str(CHECKPOINT_FILE),
                        help="Extraction boundary file (default: data/checkpoint.json)")
    parser.add_argument("--approve", action="store_true",
                        help="Approve a HELD MANUAL REVIEW handover after review")
    parser.add_argument("--reviewer", default=None,
                        help="Reviewer name required with --approve")
    args = parser.parse_args()
    if args.approve:
        if not args.reviewer:
            print("--reviewer is required with --approve")
            sys.exit(1)
        try:
            metadata = approve_handover(Path(args.handover_dir), args.reviewer)
        except (FileNotFoundError, ValueError) as error:
            print(f"Approval FAILED: {error}")
            sys.exit(3)
        save_checkpoint(
            Path(args.checkpoint_file),
            metadata["extraction_end_timestamp"],
            metadata["pipeline_run_id"],
        )
        print(
            f"Handover {metadata['pipeline_run_id']} approved by {args.reviewer}."
        )
        sys.exit(0)
    result = run(
        import_dir=Path(args.import_dir),
        handover_dir=Path(args.handover_dir),
        checkpoint_file=Path(args.checkpoint_file),
        full_load=args.full,
    )
    print_terminal_summary(terminal_summary(result))
    sys.exit(EXIT_CODES.get(result.get("status"), 3))
