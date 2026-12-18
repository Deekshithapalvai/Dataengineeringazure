from pyspark.sql import functions as F
from pyspark.sql.window import Window

def clean_text_columns(df, columns):

    for column in columns:
        cleaned = F.trim(F.col(column))
        df = df.withColumn(
            column,
            F.when(cleaned == "", None).otherwise(cleaned)
        )
    return df

def remove_duplicates(df, primary_key):

    if "updated_at" in df.columns:

        window = (
            Window
            .partitionBy(primary_key)
            .orderBy(F.col("updated_at").desc_nulls_last())
        )

        df = (
            df.withColumn("rn", F.row_number().over(window))
            .filter(F.col("rn") == 1)
            .drop("rn")
        )

    else:
        df = df.dropDuplicates([primary_key])

    return df