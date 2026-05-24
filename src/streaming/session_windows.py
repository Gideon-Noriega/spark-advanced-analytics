"""Session window streaming for user session analytics.

Demonstrates session windows (gap-based) in Structured Streaming,
stateful aggregations, and Delta Lake streaming sink.
"""
import click
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from src.utils.spark_session import create_spark_session

CLICK_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("event_timestamp", TimestampType(), False),
    StructField("product_id", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("country", StringType(), True),
])


def session_window_aggregation(stream_df: DataFrame) -> DataFrame:
    """Aggregate events into user sessions. Session closes after 15-min gap."""
    return (
        stream_df.withWatermark("event_timestamp", "30 minutes")
        .groupBy(F.session_window("event_timestamp", "15 minutes"), "user_id")
        .agg(
            F.count("event_id").alias("events_in_session"),
            F.countDistinct("event_type").alias("unique_event_types"),
            F.countDistinct("product_id").alias("products_viewed"),
            F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)).alias("session_revenue"),
            F.max(F.when(F.col("event_type") == "purchase", True).otherwise(False)).alias("converted"),
            F.first("country").alias("country"),
            F.collect_set("event_type").alias("event_types_in_session"),
        )
        .select("user_id", F.col("session_window.start").alias("session_start"),
                F.col("session_window.end").alias("session_end"),
                "events_in_session", "unique_event_types", "products_viewed",
                "session_revenue", "converted", "country", "event_types_in_session")
        .withColumn("session_duration_seconds",
            F.unix_timestamp("session_end") - F.unix_timestamp("session_start"))
    )


@click.command()
@click.option("--master", default="local[*]")
@click.option("--input-path", default="./data/streaming/clicks/")
@click.option("--output-path", default="./output/streaming/sessions/")
@click.option("--checkpoint-path", default="./checkpoints/sessions/")
def main(master, input_path, output_path, checkpoint_path):
    """Start session window streaming pipeline."""
    spark = create_spark_session(app_name="session-windows", master=master, enable_delta=True)
    stream_df = spark.readStream.schema(CLICK_SCHEMA).option("maxFilesPerTrigger", 3).json(input_path)
    sessions = session_window_aggregation(stream_df)
    query = (sessions.writeStream.outputMode("append").format("delta")
        .option("path", output_path).option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="30 seconds").queryName("session_windows").start())
    print("Session window streaming started. Writing to Delta Lake.")
    query.awaitTermination()

if __name__ == "__main__":
    main()
