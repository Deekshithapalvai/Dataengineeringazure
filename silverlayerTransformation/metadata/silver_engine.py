
from metadata.metadata_reader import read_metadata
from metadata.transformation_registry import get_transformation

from readRawdata import read_rawdata
from write_silver import write_silver


def run_silver_pipeline(spark):
    metadata = read_metadata()


    processed_data = {}

    for table_config in metadata:

        table_name = table_config["table_name"]
        primary_key = table_config["primary_key"]
        transformation_name = table_config["transformation"]
        dependencies = table_config.get("dependencies", {})

        print(f"\nProcessing: {table_name}")


        df = read_rawdata(spark, table_name)

        transformation = get_transformation(
            transformation_name
        )

        dependency_dfs = {}

        for parameter_name, dependency_table in dependencies.items():

            if dependency_table not in processed_data:
                raise ValueError(
                    f"Dependency '{dependency_table}' "
                    f"required by '{table_name}' "
                    f"has not been processed."
                )

            dependency_dfs[parameter_name] = processed_data[
                dependency_table
            ]


        df = transformation(
            df,
            **dependency_dfs
        )

        write_silver(
            df,
            table_name,
            primary_key
        )

        processed_data[table_name] = df

        print(f"Completed: {table_name}")

    print("\nAll metadata-driven Silver Delta transformations completed!")
