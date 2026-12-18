
from delta.tables import DeltaTable
from spark_session import create_spark_session
from config import SILVER_DELTA_PATH


def main():

    spark = create_spark_session()

    try:

        tables = [
            "DimArtist",
            "DimDate",
            "DimTrack",
            "DimUser"
        ]

        for table_name in tables:

            # Define Delta table path
            path = str(SILVER_DELTA_PATH / table_name)

            # Read Delta table
            df = spark.read.format("delta").load(path)

            print(f"\nTable: {table_name}")
            print(f"Record count: {df.count()}")

            df.show(5, truncate=False)

            # Read Delta transaction history
            history = DeltaTable.forPath(
                spark,
                path
            ).history(5)

            print(f"\nDelta history: {table_name}")

            history.select(
                "version",
                "operation",
                "operationMetrics"
            ).show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
