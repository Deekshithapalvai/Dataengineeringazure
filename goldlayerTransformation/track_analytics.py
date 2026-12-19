
from pyspark.sql import functions as F


def transform_track_analytics(track_df):

    # Validate required columns
    required_columns = [
        "track_id",
        "track_name",
        "artist_id",
        "album_name",
        "duration_sec"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in track_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Track-level analytical transformation
    gold_track_df = (
        track_df
        .filter(F.col("track_id").isNotNull())
        .filter(F.col("track_name").isNotNull())
        .groupBy(
            "track_id",
            "track_name",
            "artist_id",
            "album_name"
        )
        .agg(
            F.avg("duration_sec").alias("duration_sec"),
            F.countDistinct("track_id").alias("track_count")
        )
        .withColumn(
            "processed_timestamp",
            F.current_timestamp()
        )
    )

    return gold_track_df
