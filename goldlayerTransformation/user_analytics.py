
from pyspark.sql import functions as F


def transform_user_analytics(user_df):

    # Validate required columns
    required_columns = [
        "user_id",
        "user_name",
        "country",
        "subscription_type",
        "start_date",
        "end_date"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in user_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # User-level analytical transformation
    gold_user_df = (
        user_df
        .filter(F.col("user_id").isNotNull())
        .filter(F.col("user_name").isNotNull())
        .groupBy(
            "user_id",
            "user_name",
            "country",
            "subscription_type"
        )
        .agg(
            F.min("start_date").alias("subscription_start_date"),
            F.max("end_date").alias("subscription_end_date")
        )
        .withColumn(
            "subscription_status",
            F.when(
                F.col("subscription_end_date").isNull(),
                "ACTIVE"
            ).when(
                F.col("subscription_end_date") >= F.current_date(),
                "ACTIVE"
            ).otherwise("INACTIVE")
        )
        .withColumn(
            "processed_timestamp",
            F.current_timestamp()
        )
    )

    return gold_user_df
