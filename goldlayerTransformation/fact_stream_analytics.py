from pyspark.sql import functions as F


def transform_fact_stream_analytics(
    fact_df,
    user_df,
    track_df,
    artist_df,
    date_df
):

    f = fact_df.alias("f")
    u = user_df.alias("u")
    t = track_df.alias("t")
    a = artist_df.alias("a")
    d = date_df.alias("d")

    gold_fact_df = (
        f
        .join(u, F.col("f.user_id") == F.col("u.user_id"), "left")
        .join(t, F.col("f.track_id") == F.col("t.track_id"), "left")
        .join(a, F.col("t.artist_id") == F.col("a.artist_id"), "left")
        .join(d, F.col("f.date_key") == F.col("d.date_key"), "left")

        .select(
            F.col("f.stream_id"),
            F.col("f.user_id"),
            F.col("u.user_name"),
            F.col("u.country").alias("user_country"),
            F.col("u.subscription_type"),
            F.col("f.track_id"),
            F.col("t.track_name"),
            F.col("t.album_name"),
            F.col("t.artist_id"),
            F.col("a.artist_name"),
            F.col("a.genre"),
            F.col("f.date_key"),
            F.col("d.date"),
            F.col("d.year"),
            F.col("d.month"),
            F.col("d.day"),
            F.col("f.listen_duration"),
            F.col("f.device_type"),
            F.col("f.stream_timestamp")
        )

        .withColumn(
            "processed_timestamp",
            F.current_timestamp()
        )
    )

    return gold_fact_df