
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from spark_session import create_spark_session
from config import SILVER_DELTA_PATH


def verify_table(spark, table_name):

    path = str(SILVER_DELTA_PATH / table_name)

    df = spark.read.format("delta").load(path)

    print(f"\n{'=' * 60}")
    print(f"Table: {table_name}")
    print(f"{'=' * 60}")

    # 1. Record count
    print(f"Record count: {df.count()}")

    # 2. Display sample records
    df.show(5, truncate=False)

    # 3. Null primary key validation
    primary_keys = {
        "DimArtist": "artist_id",
        "DimDate": "date_key",
        "DimTrack": "track_id",
        "DimUser": "user_id",
        "FactStream": "stream_id"
    }

    primary_key = primary_keys[table_name]

    null_count = df.filter(
        F.col(primary_key).isNull()
    ).count()

    print(f"Null primary keys: {null_count}")

    # 4. Duplicate primary key validation
    duplicate_count = (
        df.groupBy(primary_key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"Duplicate primary keys: {duplicate_count}")

    # 5. Delta transaction history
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

    return df


def main():

    spark = create_spark_session()

    try:

        tables = [
            "DimArtist",
            "DimDate",
            "DimTrack",
            "DimUser",
            "FactStream"
        ]

        dataframes = {}

        for table_name in tables:

            dataframes[table_name] = verify_table(
                spark,
                table_name
            )

        # 6. FactStream foreign key validation
        fact_df = dataframes["FactStream"]

        print("\nForeign Key Validation: FactStream")

        foreign_keys = [
            ("user_id", "DimUser"),
            ("track_id", "DimTrack"),
            ("date_key", "DimDate")
        ]

        for fact_column, dimension_name in foreign_keys:

            dimension_df = dataframes[dimension_name]

            invalid_count = (
                fact_df.select(fact_column)
                .distinct()
                .join(
                    dimension_df.select(
                        F.col(
                            {
                                "DimUser": "user_id",
                                "DimTrack": "track_id",
                                "DimDate": "date_key"
                            }[dimension_name]
                        ).alias(fact_column)
                    ).distinct(),
                    on=fact_column,
                    how="left_anti"
                )
                .count()
            )

            print(
                f"Invalid {fact_column} references: "
                f"{invalid_count}"
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
