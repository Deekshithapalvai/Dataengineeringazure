import json
from pathlib import Path


METADATA_PATH = Path(__file__).resolve().parent / "silver_metadata.json"


def read_metadata():

    with open(METADATA_PATH, "r") as file:
        metadata = json.load(file)

    enabled_tables = [
        table
        for table in metadata["tables"]
        if table["enabled"]
    ]

    return enabled_tables
