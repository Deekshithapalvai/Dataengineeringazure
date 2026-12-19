
from pyspark.sql import functions as F


def transform_artist_analytics(artist_df):

    # Validate required columns
    required_columns = [
        "artist_id",
        "artist_name",
        "genre",
        "country"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in artist_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Select relevant artist attributes
    gold_artist_df = (
        artist_df
        .filter(F.col("artist_id").isNotNull())
        .filter(F.col("artist_name").isNotNull())
        .groupBy(
            "artist_id",
            "artist_name",
            "genre",
            "country"
        )
        .agg(
            F.countDistinct("artist_id").alias("artist_count")
        )
        .withColumn(
            "processed_timestamp",
            F.current_timestamp()
        )
    )

    return gold_artist_df
