
from delta.tables import DeltaTable
from config import GOLD_TABLES


def write_gold(df, table_name):

    # Validate Gold table name
    if table_name not in GOLD_TABLES:
        raise ValueError(
            f"Invalid Gold table name: {table_name}"
        )

    output_path = str(GOLD_TABLES[table_name])

    # Validate DataFrame
    if df is None:
        raise ValueError(
            f"DataFrame is empty or None for {table_name}"
        )

    if not df.columns:
        raise ValueError(
            f"No columns found in DataFrame: {table_name}"
        )

    # Write Gold Delta table
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(output_path)
    )

    print(
        f"Gold Delta table written successfully: {table_name}"
    )
