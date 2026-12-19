
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

sys.path.append(str(PROJECT_ROOT / "silverlayerTransformation"))

from spark_session import create_spark_session

spark = create_spark_session()

try:
    path = str(PROJECT_ROOT / "silver_delta" / "FactStream")

    df = spark.read.format("delta").load(path)

    print("\nFACT STREAM SCHEMA")
    df.printSchema()

    print("\nSAMPLE RECORDS")
    df.show(10, truncate=False)

    print("\nTOTAL RECORDS:", df.count())

finally:
    spark.stop()
