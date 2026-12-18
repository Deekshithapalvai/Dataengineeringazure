from spark_session import create_spark_session
from metadata.silver_engine import run_silver_pipeline


def main():

    spark = create_spark_session()

    try:
        run_silver_pipeline(spark)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()