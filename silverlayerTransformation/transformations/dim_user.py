
from pyspark.sql import functions as F

from common_transformations import (
    clean_text_columns,
    remove_duplicates
)


def transform_user(df):

    df = df.filter(F.col("user_id").isNotNull())

    df = clean_text_columns(
        df,
        ["user_name", "country", "subscription_type"]
    )

    df = df.filter(
        F.col("user_name").isNotNull()
    )
    df = df.withColumn(
        "country",
        F.upper(F.col("country"))
    )
    df = df.withColumn(
        "subscription_type",
        F.lower(F.col("subscription_type"))
    )
    df = df.withColumn(
        "end_date",
        F.to_date(F.col("end_date"), "yyyy-MM-dd")
    )
    df = df.filter(
        F.col("start_date").isNotNull()
    )

    df = df.filter(
        F.col("end_date").isNull()
        | (F.col("end_date") >= F.col("start_date"))
    )
    df = remove_duplicates(df, "user_id")

    return df
