
from pyspark.sql import functions as F

from common_transformations import (
    clean_text_columns,
    remove_duplicates
)


def transform_track(df, artist_df=None):
    df = df.filter(F.col("track_id").isNotNull())
    df = clean_text_columns(
        df,
        ["track_name", "album_name"]
    )
    df = df.filter(
        F.col("track_name").isNotNull()
    )
    df = df.filter(
        F.col("duration_sec").isNotNull()
        & (F.col("duration_sec") > 0)
    )
    if artist_df is not None:

        valid_artists = artist_df.select(
            "artist_id"
        ).dropDuplicates()

        df = df.join(
            valid_artists,
            on="artist_id",
            how="left_semi"
        )
    df = remove_duplicates(df, "track_id")

    return df
