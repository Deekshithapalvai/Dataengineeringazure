
from pyspark.sql import functions as F

from common_transformations import (
    clean_text_columns,
    remove_duplicates
)


def transform_user(df):

    # 1. Remove records with null primary keys
    df = df.filter(
        F.col("user_id").isNotNull()
    )

    # 2. Clean text columns
    df = clean_text_columns(
        df,
        ["user_name", "country", "subscription_type"]
    )

    # 3. Validate user name
    df = df.filter(
        F.col("user_name").isNotNull()
    )

    # 4. Standardize country
    df = df.withColumn(
        "country",
        F.upper(F.col("country"))
    )

    # 5. Standardize subscription type
    df = df.withColumn(
        "subscription_type",
        F.lower(F.col("subscription_type"))
    )

    # 6. Convert end_date to DateType
    df = df.withColumn(
        "end_date",
        F.to_date(F.col("end_date"), "yyyy-MM-dd")
    )

    # 7. Validate start date
    df = df.filter(
        F.col("start_date").isNotNull()
    )

    # 8. Validate end date
    df = df.filter(
        F.col("end_date").isNull()
        | (F.col("end_date") >= F.col("start_date"))
    )

    # 9. Keep the latest record per user_id
    df = remove_duplicates(df, "user_id")

    return df
