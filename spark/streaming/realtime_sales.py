"""
Real-Time Sales Analytics with Spark Streaming
Purpose: Process real-time sales events and calculate metrics
Author: Data Engineering Team
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# Define event schema
event_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("timestamp", TimestampType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("device", StringType(), True),
    StructField("location", StructType([
        StructField("city", StringType(), True),
        StructField("country", StringType(), True)
    ]), True)
])


def create_spark_session():
    """Create Spark session with required configurations"""
    return SparkSession.builder \
        .appName("RealTimeSalesAnalytics") \
        .config("spark.sql.streaming.checkpointLocation", "s3://your-bucket/checkpoints/sales/") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()


def read_kafka_stream(spark, bootstrap_servers, topic):
    """
    Read streaming data from Kafka
    
    Args:
        spark: SparkSession
        bootstrap_servers: Kafka broker addresses
        topic: Kafka topic name
        
    Returns:
        DataFrame with streaming data
    """
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Parse JSON data
    parsed_df = df.select(
        from_json(col("value").cast("string"), event_schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).select("data.*", "kafka_timestamp")
    
    return parsed_df


def calculate_realtime_sales_metrics(df):
    """
    Calculate real-time sales metrics with windowed aggregations
    
    Args:
        df: Input streaming DataFrame
        
    Returns:
        DataFrame with sales metrics
    """
    # Filter only purchase events
    purchases = df.filter(col("event_type") == "purchase_completed")
    
    # Add window columns
    purchases_with_windows = purchases.withWatermark("timestamp", "10 minutes")
    
    # 5-minute window aggregations
    sales_5min = purchases_with_windows \
        .groupBy(
            window(col("timestamp"), "5 minutes"),
            col("category"),
            col("location.country")
        ).agg(
            count("*").alias("transaction_count"),
            sum("total_amount").alias("total_revenue"),
            avg("total_amount").alias("avg_transaction_value"),
            countDistinct("user_id").alias("unique_customers"),
            sum("quantity").alias("units_sold")
        ).select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("category"),
            col("country"),
            col("transaction_count"),
            col("total_revenue"),
            col("avg_transaction_value"),
            col("unique_customers"),
            col("units_sold"),
            current_timestamp().alias("processed_at")
        )
    
    return sales_5min


def calculate_product_performance(df):
    """Calculate product-level performance metrics"""
    purchases = df.filter(col("event_type") == "purchase_completed")
    
    product_metrics = purchases \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
            window(col("timestamp"), "15 minutes"),
            col("product_id"),
            col("product_name"),
            col("category")
        ).agg(
            sum("total_amount").alias("revenue"),
            sum("quantity").alias("units_sold"),
            countDistinct("user_id").alias("unique_buyers"),
            avg("price").alias("avg_price")
        ).select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("product_id"),
            col("product_name"),
            col("category"),
            col("revenue"),
            col("units_sold"),
            col("unique_buyers"),
            col("avg_price")
        ).orderBy(col("revenue").desc())
    
    return product_metrics


def calculate_hourly_trends(df):
    """Calculate hourly sales trends"""
    purchases = df.filter(col("event_type") == "purchase_completed")
    
    hourly_trends = purchases \
        .withWatermark("timestamp", "2 hours") \
        .groupBy(
            window(col("timestamp"), "1 hour"),
            hour(col("timestamp")).alias("hour_of_day")
        ).agg(
            count("*").alias("transactions"),
            sum("total_amount").alias("revenue"),
            avg("total_amount").alias("avg_transaction_value")
        ).select(
            col("window.start").alias("hour_start"),
            col("hour_of_day"),
            col("transactions"),
            col("revenue"),
            col("avg_transaction_value")
        )
    
    return hourly_trends


def write_to_dynamodb(df, table_name, output_mode="append"):
    """
    Write streaming data to DynamoDB
    
    Args:
        df: Streaming DataFrame
        table_name: DynamoDB table name
        output_mode: Streaming output mode
    """
    return df.writeStream \
        .format("org.apache.spark.sql.dynamodb") \
        .option("tableName", table_name) \
        .option("region", "us-east-1") \
        .outputMode(output_mode) \
        .option("checkpointLocation", f"s3://your-bucket/checkpoints/{table_name}/") \
        .start()


def write_to_s3(df, path, output_mode="append", partition_cols=None):
    """
    Write streaming data to S3 in Parquet format
    
    Args:
        df: Streaming DataFrame
        path: S3 path
        output_mode: Streaming output mode
        partition_cols: Columns to partition by
    """
    writer = df.writeStream \
        .format("parquet") \
        .option("path", path) \
        .outputMode(output_mode) \
        .option("checkpointLocation", f"{path}/_checkpoints/")
    
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    
    return writer.start()


def write_to_console(df, output_mode="append", truncate=False):
    """Write to console for debugging"""
    return df.writeStream \
        .format("console") \
        .outputMode(output_mode) \
        .option("truncate", truncate) \
        .option("numRows", 20) \
        .start()


def main():
    """Main execution function"""
    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info("Starting Real-Time Sales Analytics")
    
    # Kafka configuration
    KAFKA_SERVERS = "your-msk-bootstrap-servers:9092"
    TOPIC = "ecommerce-events"
    
    # Read streaming data
    events_stream = read_kafka_stream(spark, KAFKA_SERVERS, TOPIC)
    
    logger.info("Connected to Kafka stream")
    
    # Calculate metrics
    sales_metrics_5min = calculate_realtime_sales_metrics(events_stream)
    product_performance = calculate_product_performance(events_stream)
    hourly_trends = calculate_hourly_trends(events_stream)
    
    # Write to S3 Data Lake
    query1 = write_to_s3(
        sales_metrics_5min,
        "s3://your-bucket/analytics/sales-metrics/",
        partition_cols=["category", "country"]
    )
    
    query2 = write_to_s3(
        product_performance,
        "s3://your-bucket/analytics/product-performance/",
        partition_cols=["category"]
    )
    
    query3 = write_to_s3(
        hourly_trends,
        "s3://your-bucket/analytics/hourly-trends/"
    )
    
    # Write to DynamoDB for real-time queries
    query4 = write_to_dynamodb(
        sales_metrics_5min.select(
            concat(col("category"), lit("|"), col("country"), lit("|"), 
                   col("window_start").cast("string")).alias("id"),
            "*"
        ),
        "realtime_sales_metrics"
    )
    
    # Write to console for monitoring (optional)
    query5 = write_to_console(
        sales_metrics_5min.select("window_start", "category", "total_revenue", "transaction_count"),
        truncate=False
    )
    
    logger.info("All streaming queries started")
    
    # Wait for termination
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
