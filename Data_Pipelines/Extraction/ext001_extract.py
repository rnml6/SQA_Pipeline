"""EXT-001: locate and read the CitiCare CSV datasets placed in the import folder.

The extraction stage no longer connects to Supabase or any other database. The
user supplies the required CSV exports in ``Data_Pipelines/Extraction/import``
and this module verifies that they are present and readable before they are
validated and handed over to the Transformation Stage.
"""

import csv
import os
from pathlib import Path

DATASETS = {
    "residents": ("resident_id", ["resident_id", "purok_id", "risk_level"]),
    "resident_chronic_conditions": ("condition_id", ["condition_id", "resident_id", "condition_name", "created_at"]),
    "schedules": ("schedule_id", ["schedule_id", "resident_id", "date", "status"]),
    "puroks": ("purok_id", ["purok_id", "name"]),
}

TIMESTAMP_COLUMNS = {
    "residents": ("updated_at", "created_at"),
    "resident_chronic_conditions": ("updated_at", "created_at"),
    "schedules": ("updated_at", "created_at", "date"),
    "puroks": ("updated_at", "created_at"),
}


def _load_dotenv():
    """Load simple KEY=VALUE settings without requiring python-dotenv."""
    env_file = Path(__file__).with_name(".env")
    if not env_file.is_file():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_dotenv()

STAGE_DIR = Path(__file__).resolve().parent
DATA_DIR = STAGE_DIR / "data"
QUARANTINE_DIR = STAGE_DIR / "quarantine"
EXCLUSIONS_DIR = STAGE_DIR / "exclusion"
IMPORT_DIR = Path(os.getenv("CITICARE_IMPORT_DIR", str(STAGE_DIR / "import")))
HANDOVER_DIR = Path(os.getenv("CITICARE_HANDOVER_DIR", str(DATA_DIR / "handover")))
CHECKPOINT_FILE = Path(
    os.getenv("CITICARE_CHECKPOINT_FILE", str(DATA_DIR / "checkpoint.json"))
)


def dataset_paths(import_dir=IMPORT_DIR):
    """Return the expected CSV path for every required dataset."""
    import_dir = Path(import_dir)
    return {dataset: import_dir / f"{dataset}.csv" for dataset in DATASETS}


def check_import_folder(import_dir=IMPORT_DIR):
    """Section 3: confirm every required CSV is present and readable.

    Returns a named validation check instead of raising so the failed check is
    recorded in the extraction log and handover metadata.
    """
    check = {
        "id": "source_file_availability",
        "name": "Source File Availability",
        "target": "CSV files in the import folder",
        "purpose": "Verify that all source datasets are available and readable",
        "severity": "Critical",
        "criteria": (
            f"{len(DATASETS)} of {len(DATASETS)} required CSV files exist in the "
            "import folder and each opens as UTF-8 with a readable header"
        ),
        "status": "FAIL",
        "detail": "",
        "failed_files": [],
        "missing_files": [],
    }
    import_dir = Path(import_dir)
    if not import_dir.is_dir():
        check["detail"] = f"Import folder not found: {import_dir}"
        check["missing_files"] = [path.name for path in dataset_paths(import_dir).values()]
        return check

    paths = dataset_paths(import_dir)
    issues = []
    for path in paths.values():
        if not path.is_file():
            check["missing_files"].append(path.name)
            issues.append(f"{path.name}: missing required file")
            continue
        try:
            with path.open(newline="", encoding="utf-8-sig") as source:
                header = next(csv.reader(source, strict=True), None)
                if not header:
                    raise ValueError("empty file or missing header")
        except (OSError, csv.Error, ValueError) as error:
            check["failed_files"].append(path.name)
            issues.append(f"{path.name}: {type(error).__name__}: {error}")
    if issues:
        check["detail"] = "CitiCare CSV source errors:\n- " + "\n- ".join(issues)
        return check

    check["status"] = "PASS"
    check["detail"] = (
        f"All {len(DATASETS)} required CSV files are present and readable in "
        f"{import_dir}."
    )
    return check


class SourceFileError(RuntimeError):
    """Raised when the Section 3 Source File Availability check fails."""

    def __init__(self, check):
        super().__init__(check["detail"])
        self.check = check


def read_csv_datasets(import_dir=IMPORT_DIR):
    """Read the user-supplied CSV datasets from the import folder."""
    import_dir = Path(import_dir)
    missing_files = [
        str(import_dir / f"{dataset}.csv")
        for dataset in DATASETS
        if not (import_dir / f"{dataset}.csv").is_file()
    ]
    if missing_files:
        raise FileNotFoundError(
            "Missing required CitiCare CSV files:\n- " + "\n- ".join(missing_files)
        )
    records = {}
    for dataset, (_, required) in DATASETS.items():
        path = Path(import_dir) / f"{dataset}.csv"
        try:
            with path.open(newline="", encoding="utf-8-sig") as source:
                reader = csv.DictReader(source, strict=True)
                columns = reader.fieldnames or []
                if len(columns) != len(set(columns)):
                    raise ValueError("duplicate column names")
                missing = set(required) - set(columns)
                if missing:
                    raise ValueError(f"missing columns {sorted(missing)}")
                records[dataset] = list(reader)
        except (OSError, csv.Error, ValueError) as error:
            raise SourceFileError({
                "id": "source_file_read",
                "name": "Source File Read",
                "target": path.name,
                "purpose": "Verify the source dataset can be parsed",
                "severity": "Critical",
                "criteria": "Readable CSV with the required columns",
                "status": "FAIL",
                "detail": f"{path.name}: {error}",
                "failed_files": [path.name],
            }) from error
    return records
