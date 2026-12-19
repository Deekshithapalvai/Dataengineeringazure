
from pyspark.sql import functions as F

from common_transformations import (
    clean_text_columns,
    remove_duplicates
)


def transform_fact_stream(
    df,
    user_df,
    track_df,
    date_df
):

    # 1. Remove records with null stream IDs
    df = df.filter(
        F.col("stream_id").isNotNull()
    )

    # 2. Clean device type
    df = clean_text_columns(
        df,
        ["device_type"]
    )

    # 3. Validate mandatory columns
    df = df.filter(
        F.col("user_id").isNotNull()
        & F.col("track_id").isNotNull()
        & F.col("date_key").isNotNull()
        & F.col("device_type").isNotNull()
        & F.col("listen_duration").isNotNull()
        & F.col("stream_timestamp").isNotNull()
    )

    # 4. Validate listening duration
    df = df.filter(
        F.col("listen_duration") > 0
    )

    # 5. Standardize device type
    df = df.withColumn(
        "device_type",
        F.initcap(F.trim(F.col("device_type")))
    )

    # 6. Validate timestamp
    df = df.withColumn(
        "stream_timestamp",
        F.to_timestamp(F.col("stream_timestamp"))
    )

    df = df.filter(
        F.col("stream_timestamp").isNotNull()
    )

    # 7. Validate user reference
    valid_users = user_df.select("user_id").distinct()

    df = df.join(
        valid_users,
        on="user_id",
        how="left_semi"
    )

    # 8. Validate track reference
    valid_tracks = track_df.select("track_id").distinct()

    df = df.join(
        valid_tracks,
        on="track_id",
        how="left_semi"
    )

    # 9. Validate date reference
    valid_dates = date_df.select("date_key").distinct()

    df = df.join(
        valid_dates,
        on="date_key",
        how="left_semi"
    )

    # 10. Remove duplicate streaming events
    df = remove_duplicates(
        df,
        "stream_id"
    )

    return df
