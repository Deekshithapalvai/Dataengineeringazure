
from delta.tables import DeltaTable
from config import SILVER_DELTA_PATH


def write_silver(df, table_name, primary_key, load_strategy="upsert"):

    output_path = str(SILVER_DELTA_PATH / table_name)

    # 1. Validate load strategy
    if load_strategy not in ["upsert", "insert_only"]:
        raise ValueError(
            f"Invalid load strategy: {load_strategy}"
        )

    # 2. Validate primary key
    if primary_key not in df.columns:
        raise ValueError(
            f"Primary key '{primary_key}' not found in {table_name}"
        )

    # 3. Validate null primary keys
    if df.filter(
        df[primary_key].isNull()
    ).limit(1).count() > 0:

        raise ValueError(
            f"Null primary keys found in {table_name}"
        )

    # 4. Validate duplicate primary keys
    duplicate_exists = (
        df.groupBy(primary_key)
        .count()
        .filter("count > 1")
        .limit(1)
        .count()
    )

    if duplicate_exists:
        raise ValueError(
            f"Duplicate primary keys found in {table_name}"
        )

    # 5. Initial Delta load
    if not DeltaTable.isDeltaTable(
        df.sparkSession,
        output_path
    ):

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .save(output_path)
        )

        print(f"{table_name}: Initial Delta load completed.")

    # 6. Incremental Delta load
    else:

        delta_table = DeltaTable.forPath(
            df.sparkSession,
            output_path
        )

        merge_builder = (
            delta_table.alias("existing")
            .merge(
                df.alias("new"),
                f"existing.{primary_key} = new.{primary_key}"
            )
        )

        # Insert-only strategy: never update existing events
        if load_strategy == "insert_only":

            (
                merge_builder
                .whenNotMatchedInsertAll()
                .execute()
            )

        # Upsert strategy: insert new and update existing records
        else:

            if "updated_at" in df.columns:

                merge_builder = (
                    merge_builder.whenMatchedUpdateAll(
                        condition="""
                            new.updated_at > existing.updated_at
                            OR existing.updated_at IS NULL
                        """
                    )
                )

            else:

                merge_builder = (
                    merge_builder.whenMatchedUpdateAll()
                )

            (
                merge_builder
                .whenNotMatchedInsertAll()
                .execute()
            )

        print(
            f"{table_name}: Incremental Delta MERGE completed."
        )
