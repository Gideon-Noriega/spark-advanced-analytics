"""Real-time order alerting with streaming deduplication and fraud detection."""
import click
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from src.utils.spark_session import create_spark_session

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("order_timestamp", TimestampType(), False),
    StructField("total_amount", DoubleType(), False),
    StructField("status", StringType(), False),
    StructField("payment_method", StringType(), True),
    StructField("shipping_country", StringType(), True),
])


def deduplicate_orders(stream_df: DataFrame) -> DataFrame:
    """Deduplicate orders within the watermark window."""
    return stream_df.withWatermark("order_timestamp", "10 minutes").dropDuplicatesWithinWatermark(["order_id"])


def detect_high_value_orders(stream_df: DataFrame, threshold: float) -> DataFrame:
    """Flag orders exceeding high-value threshold."""
    return (stream_df.filter(F.col("total_amount") >= threshold)
        .withColumn("alert_type", F.lit("high_value_order"))
        .withColumn("alert_timestamp", F.current_timestamp()))


def detect_fraud_signals(stream_df: DataFrame) -> DataFrame:
    """Detect multiple orders from same user within 1 minute."""
    return (stream_df.withWatermark("order_timestamp", "5 minutes")
        .groupBy(F.window("order_timestamp", "1 minute"), "user_id")
        .agg(F.count("order_id").alias("orders_in_window"),
             F.sum("total_amount").alias("total_in_window"),
             F.collect_set("payment_method").alias("payment_methods_used"))
        .filter(F.col("orders_in_window") > 2)
        .withColumn("alert_type", F.lit("potential_fraud")))


@click.command()
@click.option("--master", default="local[*]")
@click.option("--input-path", default="./data/streaming/orders/")
@click.option("--output-path", default="./output/streaming/alerts/")
@click.option("--checkpoint-path", default="./checkpoints/alerts/")
@click.option("--high-value-threshold", default=500.0)
def main(master, input_path, output_path, checkpoint_path, high_value_threshold):
    """Start order alerting streaming pipeline."""
    spark = create_spark_session(app_name="order-alerts", master=master)
    orders_stream = spark.readStream.schema(ORDER_SCHEMA).option("maxFilesPerTrigger", 2).json(input_path)
    deduped = deduplicate_orders(orders_stream)
    high_value = detect_high_value_orders(deduped, high_value_threshold)
    high_value.writeStream.outputMode("append").format("json") \
        .option("path", f"{output_path}/high_value/") \
        .option("checkpointLocation", f"{checkpoint_path}/high_value/") \
        .trigger(processingTime="5 seconds").queryName("high_value_alerts").start()
    fraud = detect_fraud_signals(deduped)
    fraud.writeStream.outputMode("update").format("console") \
        .option("truncate", "false").trigger(processingTime="10 seconds") \
        .queryName("fraud_alerts").start()
    print("Alert streams started.")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
