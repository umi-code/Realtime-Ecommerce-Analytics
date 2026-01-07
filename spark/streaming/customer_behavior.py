"""
Customer Behavior Analytics with Spark Streaming
Purpose: Analyze customer behavior patterns in real-time
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window


def create_spark_session():
    """Create Spark session"""
    return SparkSession.builder \
        .appName("CustomerBehaviorAnalytics") \
        .config("spark.sql.streaming.checkpointLocation", "s3://your-bucket/checkpoints/behavior/") \
        .getOrCreate()


def analyze_cart_abandonment(df):
    """
    Detect cart abandonment patterns
    
    Cart abandonment = add_to_cart events without checkout within 30 minutes
    """
    # Window by session
    session_window = Window.partitionBy("session_id").orderBy("timestamp")
    
    # Track cart and checkout events
    behavior = df.filter(
        col("event_type").isin(["add_to_cart", "checkout_initiated", "purchase_completed"])
    ).withColumn(
        "next_event_type",
        lead("event_type", 1).over(session_window)
    ).withColumn(
        "time_to_next_event",
        unix_timestamp(lead("timestamp", 1).over(session_window)) - unix_timestamp("timestamp")
    )
    
    # Identify abandoned carts (add_to_cart with no checkout within 30 min)
    abandoned_carts = behavior.filter(
        (col("event_type") == "add_to_cart") &
        ((col("next_event_type").isNull()) | 
         (col("time_to_next_event") > 1800))  # 30 minutes
    ).groupBy(
        window(col("timestamp"), "15 minutes"),
        "category",
        "device"
    ).agg(
        count("*").alias("abandoned_carts"),
        sum("price").alias("abandoned_value"),
        countDistinct("user_id").alias("unique_users")
    )
    
    return abandoned_carts


def calculate_conversion_funnel(df):
    """Calculate conversion funnel metrics"""
    
    funnel_events = df.filter(
        col("event_type").isin([
            "page_view", "add_to_cart", "checkout_initiated", "purchase_completed"
        ])
    )
    
    # Aggregate by window
    funnel_metrics = funnel_events \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
            window(col("timestamp"), "5 minutes"),
            "event_type"
        ).agg(
            count("*").alias("event_count"),
            countDistinct("user_id").alias("unique_users"),
            countDistinct("session_id").alias("unique_sessions")
        )
    
    return funnel_metrics


def analyze_session_duration(df):
    """Analyze average session duration"""
    
    session_stats = df \
        .withWatermark("timestamp", "30 minutes") \
        .groupBy(
            window(col("timestamp"), "10 minutes"),
            "session_id",
            "device",
            "location.country"
        ).agg(
            min("timestamp").alias("session_start"),
            max("timestamp").alias("session_end"),
            count("*").alias("events_in_session")
        ).select(
            col("window.start").alias("window_start"),
            col("device"),
            col("country"),
            (unix_timestamp("session_end") - unix_timestamp("session_start")).alias("session_duration"),
            col("events_in_session")
        )
    
    # Aggregate session metrics
    avg_session_metrics = session_stats.groupBy(
        "window_start",
        "device",
        "country"
    ).agg(
        avg("session_duration").alias("avg_session_duration"),
        avg("events_in_session").alias("avg_events_per_session"),
        count("*").alias("total_sessions")
    )
    
    return avg_session_metrics


def detect_high_value_customers(df):
    """Detect high-value customers in real-time"""
    
    # Calculate customer metrics in rolling window
    customer_metrics = df.filter(col("event_type") == "purchase_completed") \
        .withWatermark("timestamp", "1 hour") \
        .groupBy(
            window(col("timestamp"), "1 hour", "15 minutes"),
            "user_id"
        ).agg(
            sum("total_amount").alias("total_spent"),
            count("*").alias("purchase_count"),
            avg("total_amount").alias("avg_order_value")
        )
    
    # Flag high-value customers (>$500 spend or >5 purchases in window)
    high_value = customer_metrics.filter(
        (col("total_spent") > 500) | (col("purchase_count") > 5)
    ).select(
        col("window.start").alias("window_start"),
        col("user_id"),
        col("total_spent"),
        col("purchase_count"),
        col("avg_order_value"),
        lit("HIGH_VALUE").alias("customer_segment")
    )
    
    return high_value


def main():
    """Main execution"""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    # Read from Kafka
    events_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "your-msk-servers:9092") \
        .option("subscribe", "ecommerce-events") \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse JSON (use schema from realtime_sales.py)
    # ... parse events_df ...
    
    # Run analytics
    abandoned_carts = analyze_cart_abandonment(events_df)
    conversion_funnel = calculate_conversion_funnel(events_df)
    session_metrics = analyze_session_duration(events_df)
    high_value_customers = detect_high_value_customers(events_df)
    
    # Write results to S3
    query1 = abandoned_carts.writeStream \
        .format("parquet") \
        .option("path", "s3://your-bucket/analytics/abandoned-carts/") \
        .option("checkpointLocation", "s3://your-bucket/checkpoints/abandoned-carts/") \
        .outputMode("append") \
        .start()
    
    query2 = session_metrics.writeStream \
        .format("parquet") \
        .option("path", "s3://your-bucket/analytics/session-metrics/") \
        .option("checkpointLocation", "s3://your-bucket/checkpoints/session-metrics/") \
        .outputMode("append") \
        .start()
    
    query3 = high_value_customers.writeStream \
        .format("console") \
        .outputMode("append") \
        .start()
    
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
