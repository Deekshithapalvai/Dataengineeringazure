
import sys
from pathlib import Path

# Project root
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Silver Layer path
SILVER_LAYER_PATH = PROJECT_ROOT / "silverlayerTransformation"

# Add Silver path at the END
# This prevents conflicts with Gold config.py
sys.path.append(str(SILVER_LAYER_PATH))

# Import Silver Spark session
from spark_session import create_spark_session

# Import Gold pipeline
from gold_engine import run_gold_pipeline


def main():

    spark = create_spark_session()

    try:
        print("\n========== GOLD LAYER STARTED ==========")

        run_gold_pipeline(spark)

        print("\n========== GOLD LAYER COMPLETED ==========")

    except Exception as e:
        print(f"\nGold Layer Pipeline Failed: {e}")
        raise

    finally:
        spark.stop()
        print("\nSpark Session Stopped.")


if __name__ == "__main__":
    main()
