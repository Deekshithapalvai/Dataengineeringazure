import os
import glob
from config import RAW_PATH
from schemas import SCHEMAS


def read_rawdata(spark, table_name):

    pattern = os.path.join(
        RAW_PATH,
        f"{table_name}*.csv"
    )

    file_paths = glob.glob(pattern)

    if not file_paths:
        raise FileNotFoundError(
            f"No CSV files found for {table_name} in {RAW_PATH}"
        )

    print(f"Reading {table_name}: {len(file_paths)} file(s)")

    return (
        spark.read
        .schema(SCHEMAS[table_name])
        .option("header", True)
        .csv(file_paths)
    )
