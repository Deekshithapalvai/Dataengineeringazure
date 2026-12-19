
from pyspark.sql import functions as F


def transform_genre_analytics(artist_df):

    # Validate required columns
    required_columns = [
        "artist_id",
        "artist_name",
        "genre"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in artist_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Genre-level analytical transformation
    gold_genre_df = (
        artist_df
        .filter(F.col("artist_id").isNotNull())
        .filter(F.col("genre").isNotNull())
        .groupBy("genre")
        .agg(
            F.countDistinct("artist_id").alias("total_artists")
        )
        .withColumn(
            "processed_timestamp",
            F.current_timestamp()
        )
        .orderBy(F.desc("total_artists"))
    )

    return gold_genre_df
