package com.spark.flightdata;

import org.apache.spark.sql.*;
import org.apache.spark.sql.types.*;
import static org.apache.spark.sql.functions.*;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Simple Java Spark Flight Data Processing Pipeline
 * Spark Version: 3.4.1
 * Description: Minimal transformations on flight data with schema enforcement
 */
public class FlightDataProcessing {
    
    private static final Logger logger = LoggerFactory.getLogger(FlightDataProcessing.class);
    
    // Configuration
    private static final String SOURCE_PATH = "s3a://legacyleap-data-platform/spark-poc-data/source_data/";
    private static final String OUTPUT_PATH = "s3a://legacyleap-data-platform/spark-poc-data/curated_data/";

    /**
     * Define the expected schema for flight data
     */
    public static StructType getFlightDataSchema() {
        return new StructType()
            .add("FL_DATE", DataTypes.DateType, true)
            .add("DEP_DELAY", DataTypes.ShortType, true)
            .add("ARR_DELAY", DataTypes.ShortType, true)
            .add("AIR_TIME", DataTypes.ShortType, true)
            .add("DISTANCE", DataTypes.ShortType, true)
            .add("DEP_TIME", DataTypes.FloatType, true)
            .add("ARR_TIME", DataTypes.FloatType, true);
    }
    
    /**
     * Create and configure Spark session
     */
    public static SparkSession createSparkSession() {
        return SparkSession.builder()
            .appName("SimpleFlightDataProcessing")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .getOrCreate();
    }
    
    /**
     * Load flight data from parquet file with enforced schema
     */
    public static Dataset<Row> loadFlightData(SparkSession spark, String sourcePath) {
        try {
            // Define and enforce schema
            StructType flightSchema = getFlightDataSchema();
            
            // Read parquet with schema enforcement
            Dataset<Row> df = spark.read()
                .schema(flightSchema)
                .option("mergeSchema", "false")
                .option("enforceSchema", "true")
                .parquet(sourcePath);
            
            logger.info("Enforced Schema:");
            df.printSchema();
            
            // long rowCount = df.count();
            // logger.info("Successfully loaded {} rows from {}", rowCount, sourcePath);
            
            return df;
            
        } catch (Exception e) {
            logger.error("Error loading data from {}: {}", sourcePath, e.getMessage());
            throw new RuntimeException(e);
        }
    }
    
    /**
     * Basic data quality assessment
     */
    public static Dataset<Row> basicDataQualityCheck(Dataset<Row> df) {
        logger.info("Performing basic data quality check...");
        
        long totalRows = df.count();
        logger.info("Total rows: {}", totalRows);
        
        // Check for nulls in key columns
        String[] columns = df.columns();
        for (String column : columns) {
            long nullCount = df.filter(col(column).isNull()).count();
            if (nullCount > 0) {
                double percentage = (double) nullCount / totalRows * 100;
                logger.info("{}: {} nulls ({:.2f}%)", column, nullCount, percentage);
            }
        }
        
        return df;
    }
    
    /**
     * Apply minimal transformations
     */
    public static Dataset<Row> simpleTransformations(Dataset<Row> df) {
        logger.info("Applying simple transformations...");
        
        // 1. Extract basic date components
        // df = df.withColumn("year", year(col("FL_DATE")))
        //        .withColumn("month", month(col("FL_DATE")))
        //        .withColumn("day", dayofmonth(col("FL_DATE")));
        
        // // 2. Create delay flags (flights delayed more than 15 minutes)
        // df = df.withColumn("dep_delayed", 
        //                   when(col("DEP_DELAY").$greater(15), 1).otherwise(0))
        //        .withColumn("arr_delayed", 
        //                   when(col("ARR_DELAY").$greater(15), 1).otherwise(0));
        
        // // 3. Calculate total delay
        // df = df.withColumn("total_delay", 
        //                   when(col("DEP_DELAY").isNull().or(col("ARR_DELAY").isNull()), 
        //                        lit(null))
        //                   .otherwise(col("DEP_DELAY").plus(col("ARR_DELAY"))));
        
        // // 4. Calculate flight speed in mph
        // df = df.withColumn("speed_mph",
        //                   when(col("AIR_TIME").isNull()
        //                        .or(col("AIR_TIME").$less$eq(0))
        //                        .or(col("DISTANCE").isNull()), 
        //                        lit(null))
        //                   .otherwise(round(col("DISTANCE").divide(col("AIR_TIME")).multiply(60), 2)));
        
        // // 5. Categorize flights by distance
        df = df.withColumn("flight_type",
                          when(col("DISTANCE").$less(500), "Short")
                          .when(col("DISTANCE").$less$eq(1500), "Medium")
                          .otherwise("Long"));

        df = df.filter(col("flight_type").eqNullSafe("Short"));
        
        logger.info("Simple transformations completed");
        return df;
    }
    
    /**
     * Apply basic data cleaning
     */
    public static Dataset<Row> basicDataCleaning(Dataset<Row> df) {
        logger.info("Applying basic data cleaning...");
        
        long initialCount = df.count();
        
        // Remove obviously invalid records
        df = df.filter(
            col("DISTANCE").isNotNull().and(col("DISTANCE").$greater(0))
            .and(col("AIR_TIME").isNotNull().and(col("AIR_TIME").$greater(0)))
            .and(col("FL_DATE").isNotNull())
        );
        
        // Cap extreme delays (more than 24 hours is likely data error)
        df = df.withColumn("DEP_DELAY",
                          when(col("DEP_DELAY").$greater(1440), 1440)
                          .when(col("DEP_DELAY").$less(-180), -180)
                          .otherwise(col("DEP_DELAY")))
               .withColumn("ARR_DELAY",
                          when(col("ARR_DELAY").$greater(1440), 1440)
                          .when(col("ARR_DELAY").$less(-180), -180)
                          .otherwise(col("ARR_DELAY")));
        
        long finalCount = df.count();
        long removedCount = initialCount - finalCount;
        double percentage = (double) removedCount / initialCount * 100;
        logger.info("Removed {} invalid records ({:.2f}%)", removedCount, percentage);
        
        return df;
    }
    
    /**
     * Add processing metadata
     */
    public static Dataset<Row> addMetadata(Dataset<Row> df) {
        logger.info("Adding metadata...");
        
        // Create a monotonically increasing ID using row_number
        WindowSpec windowSpec = Window.orderBy(col("FL_DATE"));
        df = df.withColumn("record_id", row_number().over(windowSpec))
               .withColumn("processed_at", current_timestamp())
               .withColumn("processing_version", lit("simple_v1.0"));
        
        return df;
    }
    
    /**
     * Save the processed dataset
     */
    public static void saveData(Dataset<Row> df, String outputPath) {
        try {
            logger.info("Saving processed data to {}...", outputPath);
            
            // Show sample of final data
            logger.info("Sample of processed data:");
            // df.select("FL_DATE", "DEP_DELAY", "ARR_DELAY", "total_delay", 
            //          "speed_mph", "flight_type", "dep_delayed", "arr_delayed")
            //   .show(5);
            
            // Save with basic partitioning
            df.coalesce(4)
              .write()
              .format("noop") // Changed from parquet to noop for testing
              .mode(SaveMode.Append)
            //   .partitionBy("year", "month")
              .parquet(outputPath);
            
            // long finalCount = df.count();
            logger.info("Successfully saved !");
            
            // Show basic statistics
            // logger.info("Final dataset statistics:");
            // df.select("total_delay", "speed_mph", "dep_delayed", "arr_delayed")
            //   .describe()
            //   .show();
            
        } catch (Exception e) {
            logger.error("Error saving data to {}: {}", outputPath, e.getMessage());
            throw new RuntimeException(e);
        }
    }
    
    /**
     * Main processing pipeline
     */
    public static void main(String[] args) {
        // Initialize Spark
        SparkSession spark = createSparkSession();
        spark.sparkContext().setLogLevel("INFO");
        
        try {
            logger.info("Starting Simple Flight Data Processing Pipeline");
            
            // Load data with schema enforcement
            Dataset<Row> df = loadFlightData(spark, SOURCE_PATH);
            
            // Basic quality check
            // df = basicDataQualityCheck(df);
            
            // Apply minimal transformations
            df = simpleTransformations(df);
            
            // Basic data cleaning
            // df = basicDataCleaning(df);
            
            // Add metadata
            // df = addMetadata(df);
            
            // Cache for final operations
            // df.cache();
            
            // Save results
            saveData(df, OUTPUT_PATH);
            
            // Wait
            try {
                TimeUnit.SECONDS.sleep(30);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            logger.info("Simple Flight Data Processing Pipeline completed successfully!");
        } catch (Exception e) {
            logger.error("Pipeline failed: {}", e.getMessage());
            throw new RuntimeException(e);
        } finally {
            spark.stop();
        }
    }
}