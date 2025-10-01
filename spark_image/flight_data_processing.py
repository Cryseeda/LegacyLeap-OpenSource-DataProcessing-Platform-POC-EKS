#!/usr/bin/env python3
"""
Simple PySpark Flight Data Processing Pipeline
Spark Version: 3.4.1
Description: Minimal transformations on flight data with schema enforcement
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, isnan, isnull, avg, count, 
    year, month, dayofmonth, round,
    current_timestamp, monotonically_increasing_id,
    lit
)
from pyspark.sql.types import *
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

def get_flight_data_schema():
    """Define the expected schema for flight data"""
    return StructType([
        StructField("FL_DATE", DateType(), True),
        StructField("DEP_DELAY", ShortType(), True),
        StructField("ARR_DELAY", ShortType(), True),
        StructField("AIR_TIME", ShortType(), True),
        StructField("DISTANCE", ShortType(), True),
        StructField("DEP_TIME", FloatType(), True),
        StructField("ARR_TIME", FloatType(), True)
    ])

def create_spark_session():
    """Create and configure Spark session"""
    return SparkSession.builder \
        .appName("SimpleFlightDataProcessing") \
        .getOrCreate()

def load_flight_data(spark, source_path):
    """Load flight data from parquet file with enforced schema"""
    try:
        # Define and enforce schema
        flight_schema = get_flight_data_schema()
        
        # Read parquet with schema enforcement
        df = spark.read \
            .schema(flight_schema) \
            .option("mergeSchema", "false") \
            .option("enforceSchema", "true") \
            .parquet(source_path)
        
        logger.info("Enforced Schema:")
        df.printSchema()
        
        row_count = df.count()
        logger.info(f"Successfully loaded {row_count} rows from {source_path}")
        
        return df
        
    except Exception as e:
        logger.error(f"Error loading data from {source_path}: {str(e)}")
        raise

def basic_data_quality_check(df):
    """Basic data quality assessment"""
    logger.info("Performing basic data quality check...")
    
    total_rows = df.count()
    logger.info(f"Total rows: {total_rows}")
    
    # Check for nulls in key columns
    null_counts = df.select([
        count(when(col(c).isNull(), c)).alias(f"null_{c}")
        for c in df.columns
    ]).collect()[0].asDict()
    
    for col_name, null_count in null_counts.items():
        if null_count > 0:
            logger.info(f"{col_name}: {null_count} nulls ({null_count/total_rows*100:.2f}%)")
    
    return df

def simple_transformations(df):
    """Apply minimal transformations"""
    logger.info("Applying simple transformations...")
    
    # 1. Extract basic date components
    df = df.withColumn("year", year(col("FL_DATE"))) \
           .withColumn("month", month(col("FL_DATE"))) \
           .withColumn("day", dayofmonth(col("FL_DATE")))
    
    # 2. Create delay flags (flights delayed more than 15 minutes)
    df = df.withColumn("dep_delayed", 
                      when(col("DEP_DELAY") > 15, 1).otherwise(0)) \
           .withColumn("arr_delayed", 
                      when(col("ARR_DELAY") > 15, 1).otherwise(0))
    
    # 3. Calculate total delay
    df = df.withColumn("total_delay", 
                      when(col("DEP_DELAY").isNull() | col("ARR_DELAY").isNull(), lit(None))
                      .otherwise(col("DEP_DELAY") + col("ARR_DELAY")))
    
    # 4. Calculate flight speed in mph
    df = df.withColumn("speed_mph",
                      when((col("AIR_TIME").isNull()) | (col("AIR_TIME") <= 0) | 
                           (col("DISTANCE").isNull()), lit(None))
                      .otherwise(round((col("DISTANCE") / col("AIR_TIME")) * 60, 2)))
    
    # 5. Categorize flights by distance
    df = df.withColumn("flight_type",
                      when(col("DISTANCE") < 500, "Short")
                      .when(col("DISTANCE") <= 1500, "Medium")
                      .otherwise("Long"))
    
    logger.info("Simple transformations completed")
    return df

def basic_data_cleaning(df):
    """Apply basic data cleaning"""
    logger.info("Applying basic data cleaning...")
    
    initial_count = df.count()
    
    # Remove obviously invalid records
    df = df.filter(
        col("DISTANCE").isNotNull() & (col("DISTANCE") > 0) &
        col("AIR_TIME").isNotNull() & (col("AIR_TIME") > 0) &
        col("FL_DATE").isNotNull()
    )
    
    # Cap extreme delays (more than 24 hours is likely data error)
    df = df.withColumn("DEP_DELAY",
                      when(col("DEP_DELAY") > 1440, 1440)
                      .when(col("DEP_DELAY") < -180, -180)
                      .otherwise(col("DEP_DELAY"))) \
           .withColumn("ARR_DELAY",
                      when(col("ARR_DELAY") > 1440, 1440)
                      .when(col("ARR_DELAY") < -180, -180)
                      .otherwise(col("ARR_DELAY")))
    
    final_count = df.count()
    removed_count = initial_count - final_count
    logger.info(f"Removed {removed_count} invalid records ({removed_count/initial_count*100:.2f}%)")
    
    return df

def add_metadata(df):
    """Add processing metadata"""
    logger.info("Adding metadata...")
    
    df = df.withColumn("record_id", monotonically_increasing_id()) \
           .withColumn("processed_at", current_timestamp()) \
           .withColumn("processing_version", lit("simple_v1.0"))
    
    return df

def save_data(df, output_path):
    """Save the processed dataset"""
    try:
        logger.info(f"Saving processed data to {output_path}...")
        
        # Show sample of final data
        logger.info("Sample of processed data:")
        df.select("FL_DATE", "DEP_DELAY", "ARR_DELAY", "total_delay", 
                 "speed_mph", "flight_type", "dep_delayed", "arr_delayed").show(5)
        
        # Save with basic partitioning
        df.coalesce(4) \
          .write \
          .format("noop") \
          .mode("append") \
          .partitionBy("year", "month") \
          .parquet(output_path)
        
        final_count = df.count()
        logger.info(f"Successfully saved {final_count} rows to {output_path}")
        
        # Show basic statistics
        logger.info("Final dataset statistics:")
        df.select("total_delay", "speed_mph", "dep_delayed", "arr_delayed").describe().show()
        
    except Exception as e:
        logger.error(f"Error saving data to {output_path}: {str(e)}")
        raise

def main():
    """Main processing pipeline"""
    # Configuration - use GCS paths
    SOURCE_PATH = "gs://spark-poc-data/source_data/"
    OUTPUT_PATH = "gs://spark-poc-data/curated_data/"
    
    # Initialize Spark
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        logger.info("Starting Simple Flight Data Processing Pipeline")
        
        # Load data with schema enforcement
        df = load_flight_data(spark, SOURCE_PATH)
        
        # Basic quality check
        df = basic_data_quality_check(df)
        
        # Apply minimal transformations
        df = simple_transformations(df)
        
        # Basic data cleaning
        df = basic_data_cleaning(df)
        
        # Add metadata
        df = add_metadata(df)
        
        # Cache for final operations
        df.cache()
        
        # Save results
        save_data(df, OUTPUT_PATH)

        # wait
        time.sleep(60)
        
        logger.info("Simple Flight Data Processing Pipeline completed successfully!")
        
    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}")
        raise
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()