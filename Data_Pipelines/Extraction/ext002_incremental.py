"""EXT-002: retain records newer than the previous successful extraction."""

from datetime import datetime, timezone
import json
from pathlib import Path
from uuid import uuid4

from ext001_extract import TIMESTAMP_COLUMNS


def parse_timestamp(value):
    if not value:
        return None
    value = str(value).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        for fmt in ("%Y-%m-%d", "%Y-%m-%d %H:%M:%S"):
            try:
                parsed = datetime.strptime(value, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


class CheckpointError(RuntimeError):
    """The saved extraction boundary cannot be trusted."""


def read_checkpoint(checkpoint_file):
    path = Path(checkpoint_file)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise CheckpointError(f"Cannot read extraction checkpoint {path}: {exc}") from exc

    previous = payload.get("last_successful_extraction") if isinstance(payload, dict) else None
    if not isinstance(payload, dict) or (
        previous not in (None, "") and (
            not isinstance(previous, str) or parse_timestamp(previous) is None
        )
    ):
        raise CheckpointError(f"Invalid extraction checkpoint boundary in {path}")
    return previous or None


def filter_incremental(records, checkpoint_file, exclusions=None, rejected_rows=None):
    return select_incremental(
        records, read_checkpoint(checkpoint_file), exclusions, rejected_rows,
    )


def select_incremental(records, checkpoint_boundary, exclusions=None, rejected_rows=None):
    previous = parse_timestamp(checkpoint_boundary)
    warnings = []
    if previous is None:
        return records, warnings

    result = {}
    for dataset, rows in records.items():
        column = next((name for name in TIMESTAMP_COLUMNS[dataset] if rows and name in rows[0]), None)
        if not column:
            result[dataset] = rows
            warnings.append(f"{dataset}: no supported timestamp column; full dataset retained")
            continue
        selected = []
        invalid = 0
        for record_number, row in enumerate(rows, start=1):
            timestamp = parse_timestamp(row.get(column))
            if timestamp is None:
                invalid += 1
                if rejected_rows is not None:
                    rejected_rows.setdefault(dataset, []).append(row)
            elif timestamp > previous:
                selected.append(row)
            elif exclusions is not None:
                exclusions.setdefault(dataset, []).append(record_number)
        if invalid:
            warnings.append(f"{dataset}: {invalid} rows have invalid {column} timestamps")
        result[dataset] = selected
    return result, warnings


def save_checkpoint(checkpoint_file, timestamp, run_id):
    path = Path(checkpoint_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        temp.write_text(
            json.dumps({"last_successful_extraction": timestamp, "run_id": run_id}, indent=2),
            encoding="utf-8",
        )
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)
