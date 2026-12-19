
from delta.tables import DeltaTable
from config import GOLD_TABLES


def verify_gold_delta(spark):

    print("\n========== GOLD DELTA VALIDATION ==========")

    for table_name, table_path in GOLD_TABLES.items():

        path = str(table_path)

        print(f"\nValidating: {table_name}")

        # Step 1: Check Delta table existence
        if not DeltaTable.isDeltaTable(spark, path):

            print(f"FAILED: {table_name} is not a Delta table.")
            continue

        # Step 2: Read Delta table
        df = (
            spark.read
            .format("delta")
            .load(path)
        )

        # Step 3: Record count
        record_count = df.count()

        print(f"Status: SUCCESS")
        print(f"Records: {record_count}")

        # Step 4: Schema validation
        print("\nSchema:")
        df.printSchema()

        # Step 5: Sample records
        print("\nSample Records:")
        df.show(5, truncate=False)

        # Step 6: Delta transaction history
        print("\nDelta History:")

        delta_table = DeltaTable.forPath(
            spark,
            path
        )

        delta_table.history(5).select(
            "version",
            "timestamp",
            "operation"
        ).show(truncate=False)

    print("\n========== VALIDATION COMPLETED ==========")


if __name__ == "__main__":

    import sys
    from pathlib import Path

    PROJECT_ROOT = Path(__file__).resolve().parent.parent
    SILVER_LAYER_PATH = PROJECT_ROOT / "silverlayerTransformation"

    sys.path.append(str(SILVER_LAYER_PATH))

    from spark_session import create_spark_session

    spark = create_spark_session()

    try:
        verify_gold_delta(spark)

    finally:
        spark.stop()
