"""Partition strategy optimization for reads and writes.

Demonstrates partition pruning, bucketing, and file size optimization.
"""
import time
import click
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.utils.spark_session import create_spark_session


def demonstrate_partition_pruning(spark, data_path: str) -> None:
    """Write partitioned data, then compare pruned vs full scan reads."""
    df = (spark.range(1_000_000)
        .withColumn("event_date", F.date_add(F.lit("2024-01-01"), (F.rand() * 365).cast("int")))
        .withColumn("year", F.year("event_date"))
        .withColumn("month", F.month("event_date"))
        .withColumn("country", F.concat(F.lit("country_"), (F.rand() * 20).cast("int").cast("string")))
        .withColumn("value", F.rand() * 1000))
    print("  Writing partitioned data (year/month/country)...")
    df.write.mode("overwrite").partitionBy("year", "month", "country").parquet(f"{data_path}/partitioned/")

    print("  Reading with partition pruning (month=6, country=country_5)...")
    start = time.time()
    pruned = spark.read.parquet(f"{data_path}/partitioned/").filter(
        (F.col("month") == 6) & (F.col("country") == "country_5"))
    pruned_count = pruned.count()
    pruned_time = time.time() - start
    print(f"    Rows: {pruned_count:,}, Time: {pruned_time:.3f}s")

    print("  Full scan (no pruning)...")
    start = time.time()
    full_count = spark.read.parquet(f"{data_path}/partitioned/").count()
    full_time = time.time() - start
    print(f"    Rows: {full_count:,}, Time: {full_time:.3f}s")
    print(f"    Pruning speedup: {full_time / max(pruned_time, 0.001):.1f}x")


def demonstrate_bucketing(spark, data_path: str) -> None:
    """Show bucketing for pre-shuffled joins."""
    orders = (spark.range(1_000_000)
        .withColumn("customer_id", (F.rand() * 10000).cast("int"))
        .withColumn("amount", F.round(F.rand() * 500, 2)))
    customers = spark.range(10000).select(
        F.col("id").alias("customer_id"),
        F.concat(F.lit("Customer_"), F.col("id")).alias("name"))
    print("  Writing bucketed tables (16 buckets on customer_id)...")
    orders.write.mode("overwrite").bucketBy(16, "customer_id").sortBy("customer_id").saveAsTable("bucketed_orders")
    customers.write.mode("overwrite").bucketBy(16, "customer_id").sortBy("customer_id").saveAsTable("bucketed_customers")
    start = time.time()
    spark.table("bucketed_orders").join(spark.table("bucketed_customers"), "customer_id").count()
    print(f"  Bucketed join time: {time.time() - start:.2f}s")


@click.command()
@click.option("--master", default="local[*]")
@click.option("--data-path", default="./output/partition_demo/")
def main(master, data_path):
    """Run partition strategy demonstrations."""
    spark = create_spark_session(app_name="partition-strategies", master=master)
    print("=== Partition Pruning Demo ===")
    demonstrate_partition_pruning(spark, data_path)
    print("\n=== Bucketing Demo ===")
    demonstrate_bucketing(spark, data_path)
    spark.stop()
    print("\nPartition strategy demo complete.")

if __name__ == "__main__":
    main()
