
from delta.tables import DeltaTable
from config import SILVER_DELTA_PATH


def write_silver(df, table_name, primary_key):

    output_path = str(SILVER_DELTA_PATH / table_name)

    # Validate primary key
    if primary_key not in df.columns:
        raise ValueError(
            f"Primary key '{primary_key}' not found in {table_name}"
        )

    # Remove null primary keys
    df = df.filter(df[primary_key].isNotNull())

    # Remove duplicate primary keys
    df = df.dropDuplicates([primary_key])

    # Initial Delta load
    if not DeltaTable.isDeltaTable(df.sparkSession, output_path):

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .save(output_path)
        )

        print(f"{table_name}: Initial Delta load completed.")

    # Incremental insert-only load
    else:

        delta_table = DeltaTable.forPath(
            df.sparkSession,
            output_path
        )

        (
            delta_table.alias("existing")
            .merge(
                df.alias("new"),
                f"existing.{primary_key} = new.{primary_key}"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"{table_name}: Incremental Delta load completed.")
