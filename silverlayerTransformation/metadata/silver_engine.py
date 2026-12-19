
import logging

from metadata.metadata_reader import read_metadata
from metadata.transformation_registry import get_transformation
from readRawdata import read_rawdata
from write_silver import write_silver


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


def run_silver_pipeline(spark):

    # 1. Read metadata
    metadata = read_metadata()

    if not metadata:
        raise ValueError("Silver metadata is empty.")

    processed_data = {}

    # 2. Process tables dynamically
    for table_config in metadata:

        # Skip disabled tables
        if not table_config.get("enabled", True):
            logger.info(
                "Skipping disabled table: %s",
                table_config.get("table_name")
            )
            continue

        table_name = table_config["table_name"]
        primary_key = table_config["primary_key"]
        transformation_name = table_config["transformation"]

        dependencies = table_config.get(
            "dependencies", {}
        )

        load_strategy = table_config.get(
            "load_strategy", "upsert"
        )

        logger.info("Processing table: %s", table_name)

        try:

            # 3. Read raw data
            df = read_rawdata(
                spark,
                table_name
            )

            # 4. Get transformation function
            transformation = get_transformation(
                transformation_name
            )

            # 5. Resolve dependencies
            dependency_dfs = {}

            for parameter_name, dependency_table in dependencies.items():

                if dependency_table not in processed_data:
                    raise ValueError(
                        f"Dependency '{dependency_table}' "
                        f"required by '{table_name}' "
                        "has not been processed."
                    )

                dependency_dfs[parameter_name] = (
                    processed_data[dependency_table]
                )

            # 6. Apply transformation
            transformed_df = transformation(
                df,
                **dependency_dfs
            )

            # 7. Write to Silver Delta
            write_silver(
                transformed_df,
                table_name,
                primary_key,
                load_strategy
            )

            # 8. Store transformed data for dependencies
            processed_data[table_name] = transformed_df

            logger.info(
                "Successfully processed table: %s",
                table_name
            )

        except Exception:

            logger.exception(
                "Failed processing table: %s",
                table_name
            )

            raise

    logger.info(
        "All Silver Delta transformations completed successfully."
    )
