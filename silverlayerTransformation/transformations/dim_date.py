
from pyspark.sql import functions as F

from common_transformations import (
    clean_text_columns,
    remove_duplicates
)


def transform_date(df):

    df = df.filter(F.col("date_key").isNotNull())
    df = df.filter(F.col("date").isNotNull())
    df = df.filter(
        F.col("month").between(1, 12)
        & F.col("day").between(1, 31)
    )
    df = df.filter(
        (F.col("day") == F.dayofmonth("date"))
        & (F.col("month") == F.month("date"))
        & (F.col("year") == F.year("date"))
    )
    df = clean_text_columns(df, ["weekday"])
    df = df.withColumn(
        "weekday",
        F.initcap(F.col("weekday"))
    )
    df = remove_duplicates(df, "date_key")

    return df
