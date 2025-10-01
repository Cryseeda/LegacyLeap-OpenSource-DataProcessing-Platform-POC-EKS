#!/usr/bin/env python3
"""
Minimal PySpark job: Read → Filter → Write (Parquet)
Spark Version: 3.4.1
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import logging
import sys
import time

# Configure logging
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)


def create_spark_session():
    return (
        SparkSession.builder
        .appName("FlightDataReadFilterWrite")
        .getOrCreate()
    )


def main():
    SOURCE_PATH = "source_data/"
    OUTPUT_PATH = "curated_data_simple/"

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("INFO")

    try:
        logger.info("Reading parquet data from %s", SOURCE_PATH)
        df = spark.read.parquet(SOURCE_PATH)

        # total_rows = df.count()
        # logger.info("Loaded %d rows", total_rows)

        # Basic transformation: filter out non-positive distances (keeps valid flights)
        logger.info("Applying basic filter: DISTANCE > 0")
        if "DISTANCE" in df.columns:
            df_filtered = df.filter(col("DISTANCE") > 0)
        else:
            logger.warning("DISTANCE column not found. Skipping filter.")
            df_filtered = df

        # kept_rows = df_filtered.count()
        # logger.info("Rows after filter: %d (removed %d)", kept_rows, total_rows - kept_rows)

        # logger.info("Sample of filtered data:")
        # df_filtered.show(5, truncate=False)

        logger.info("Writing parquet data to %s", OUTPUT_PATH)
        (
            df_filtered
            .write
            .mode("overwrite")
            .parquet(OUTPUT_PATH)
        )

        # wait
        time.sleep(10000)

        logger.info("Write completed successfully.")

    except Exception as e:
        logger.error("Job failed: %s", str(e))
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()


