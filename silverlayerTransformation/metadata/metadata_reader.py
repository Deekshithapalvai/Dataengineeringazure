
import json
from pathlib import Path


METADATA_PATH = (
    Path(__file__).resolve().parent / "silver_metadata.json"
)


def read_metadata():

    if not METADATA_PATH.exists():
        raise FileNotFoundError(
            f"Metadata file not found: {METADATA_PATH}"
        )

    with open(METADATA_PATH, "r") as file:
        metadata = json.load(file)

    if "tables" not in metadata:
        raise ValueError(
            "Invalid metadata: 'tables' key is missing."
        )

    enabled_tables = [
        table
        for table in metadata["tables"]
        if table.get("enabled", True)
    ]

    return enabled_tables
