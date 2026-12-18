from pyspark.sql import functions as F

from common_transformations import (
    clean_text_columns,
    remove_duplicates
)

def transform_artist(df):

    df = df.filter(F.col("artist_id").isNotNull())

    df = clean_text_columns(
        df,
        ["artist_name", "genre", "country"]
    )

    df = df.filter(F.col("artist_name").isNotNull())

    df = df.withColumn("genre", F.upper("genre"))
    df = df.withColumn("country", F.upper("country"))

    df = remove_duplicates(df, "artist_id")

    return df