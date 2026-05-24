"""Real-time clickstream processing with Structured Streaming.

Demonstrates:
- Watermarks for handling late-arriving data
- Tumbling and sliding window aggregations
- Trigger modes (processingTime, availableNow)
- Output modes (append, update, complete)
"""
import click
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, DoubleType,
)
from src.utils.spark_session import create_spark_session

CLICK_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("event_timestamp", TimestampType(), False),
    StructField("product_id", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("country", StringType(), True),
    StructField("referrer", StringType(), True),
])


def create_streaming_source(spark: SparkSession, input_path: str) -> DataFrame:
    """Create streaming source from JSON files (simulates Kafka)."""
    return spark.readStream.schema(CLICK_SCHEMA).option("maxFilesPerTrigger", 5).json(input_path)


def tumbling_window_aggregation(stream_df: DataFrame) -> DataFrame:
    """1-minute tumbling windows with 5-minute watermark."""
    return (
        stream_df.withWatermark("event_timestamp", "5 minutes")
        .groupBy(F.window("event_timestamp", "1 minute"), "event_type")
        .agg(
            F.count("event_id").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.sum(F.when(F.col("price").isNotNull(), F.col("price")).otherwise(0)).alias("total_value"),
        )
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "event_type", "event_count", "unique_users", "total_value")
    )


def sliding_window_aggregation(stream_df: DataFrame) -> DataFrame:
    """5-min sliding windows, 1-min slide, by country."""
    return (
        stream_df.withWatermark("event_timestamp", "10 minutes")
        .groupBy(F.window("event_timestamp", "5 minutes", "1 minute"), "country")
        .agg(F.count("event_id").alias("event_count"), F.countDistinct("user_id").alias("unique_users"))
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "country", "event_count", "unique_users")
    )


def realtime_conversion_rate(stream_df: DataFrame) -> DataFrame:
    """10-minute conversion rate tracking."""
    return (
        stream_df.withWatermark("event_timestamp", "5 minutes")
        .groupBy(F.window("event_timestamp", "10 minutes"))
        .agg(
            F.count("event_id").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)).alias("revenue"),
        )
        .withColumn("conversion_rate", F.round(F.col("purchases") / F.col("total_events"), 4))
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "total_events", "purchases", "revenue", "conversion_rate")
    )


@click.command()
@click.option("--master", default="local[*]")
@click.option("--input-path", default="./data/streaming/clicks/")
@click.option("--output-path", default="./output/streaming/clicks/")
@click.option("--checkpoint-path", default="./checkpoints/clicks/")
@click.option("--trigger-interval", default="10 seconds")
def main(master, input_path, output_path, checkpoint_path, trigger_interval):
    """Start real-time clickstream processing."""
    spark = create_spark_session(app_name="realtime-clicks", master=master, enable_delta=True)
    print("Starting streaming clickstream pipeline...")
    stream_df = create_streaming_source(spark, input_path)
    tumbling = tumbling_window_aggregation(stream_df)
    tumbling.writeStream.outputMode("append").format("parquet") \
        .option("path", f"{output_path}/tumbling/") \
        .option("checkpointLocation", f"{checkpoint_path}/tumbling/") \
        .trigger(processingTime=trigger_interval).queryName("tumbling_clicks").start()
    sliding = sliding_window_aggregation(stream_df)
    sliding.writeStream.outputMode("update").format("console") \
        .option("truncate", "false").trigger(processingTime=trigger_interval) \
        .queryName("sliding_clicks").start()
    conversion = realtime_conversion_rate(stream_df)
    conversion.writeStream.outputMode("update").format("memory") \
        .queryName("conversion_rate").trigger(processingTime=trigger_interval).start()
    print("Streaming queries started.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
