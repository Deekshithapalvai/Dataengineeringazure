
from config import SILVER_TABLES
from delta.tables import DeltaTable


def read_silver(spark):

    silver_data = {}

    for table_name, table_path in SILVER_TABLES.items():

        path = str(table_path)

        # Check whether Silver Delta table exists
        if not DeltaTable.isDeltaTable(spark, path):
            raise ValueError(
                f"Silver Delta table does not exist: {table_name} "
                f"at {path}"
            )

        # Read Silver Delta table
        df = (
            spark.read
            .format("delta")
            .load(path)
        )

        # Store DataFrame
        silver_data[table_name] = df

        print(f"Successfully loaded Silver table: {table_name}")

    return silver_data
