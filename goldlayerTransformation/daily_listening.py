
from pyspark.sql import functions as F


def transform_daily_listening(date_df):

    # Validate required columns
    required_columns = [
        "date_key",
        "date",
        "year",
        "month",
        "day"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in date_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Daily date-level analytical transformation
    gold_daily_df = (
        date_df
        .filter(F.col("date_key").isNotNull())
        .filter(F.col("date").isNotNull())
        .groupBy(
            "date_key",
            "date",
            "year",
            "month"
        )
        .agg(
            F.countDistinct("date_key").alias("date_count")
        )
        .withColumn(
            "processed_timestamp",
            F.current_timestamp()
        )
        .orderBy("date")
    )

    return gold_daily_df
