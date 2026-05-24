"""Adaptive Query Execution (AQE) demonstration.

Demonstrates runtime partition coalescing, skew join optimization,
and dynamic plan switching.
"""
import time
import click
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.utils.spark_session import create_spark_session


def create_test_data(spark: SparkSession, num_rows: int) -> tuple:
    """Create test data with partition skew."""
    large_df = (spark.range(num_rows)
        .withColumn("key",
            F.when(F.rand() < 0.3, F.lit("hot_key_1"))
            .when(F.rand() < 0.5, F.lit("hot_key_2"))
            .otherwise(F.concat(F.lit("key_"), (F.rand() * 10000).cast("int").cast("string"))))
        .withColumn("value", F.rand() * 1000)
        .withColumn("category", F.concat(F.lit("cat_"), (F.rand() * 50).cast("int").cast("string"))))
    small_df = spark.range(10000).select(
        F.concat(F.lit("key_"), F.col("id").cast("string")).alias("key"),
        (F.rand() * 100).alias("dimension_value"))
    hot_keys = spark.createDataFrame([("hot_key_1", 99.9), ("hot_key_2", 88.8)], ["key", "dimension_value"])
    small_df = small_df.union(hot_keys)
    return large_df, small_df


def run_with_aqe(spark, large_df: DataFrame, small_df: DataFrame) -> float:
    """Run complex query with AQE enabled."""
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    start = time.time()
    (large_df.join(small_df, "key")
        .groupBy("category")
        .agg(F.sum("value").alias("total_value"), F.count("*").alias("row_count"))
        .filter(F.col("row_count") > 100)
        .orderBy(F.desc("total_value"))
        .count())
    return time.time() - start


def run_without_aqe(spark, large_df: DataFrame, small_df: DataFrame) -> float:
    """Run same query with AQE disabled."""
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    start = time.time()
    (large_df.join(small_df, "key")
        .groupBy("category")
        .agg(F.sum("value").alias("total_value"), F.count("*").alias("row_count"))
        .filter(F.col("row_count") > 100)
        .orderBy(F.desc("total_value"))
        .count())
    return time.time() - start


def demonstrate_partition_coalescing(spark, df: DataFrame) -> None:
    """Show how AQE coalesces small partitions after shuffle."""
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    result = df.groupBy("category").agg(F.count("*").alias("cnt"))
    print(f"  Configured: 200 partitions, Actual after AQE: {result.rdd.getNumPartitions()}")


@click.command()
@click.option("--master", default="local[*]")
@click.option("--num-rows", default=5_000_000)
def main(master, num_rows):
    """Run AQE demonstration."""
    spark = create_spark_session(app_name="aqe-demo", master=master)
    print(f"Creating test data ({num_rows:,} rows)...")
    large_df, small_df = create_test_data(spark, num_rows)
    large_df.cache()
    small_df.cache()
    large_df.count()

    print("\n--- Without AQE ---")
    no_aqe_time = run_without_aqe(spark, large_df, small_df)
    print(f"  Time: {no_aqe_time:.2f}s")

    print("\n--- With AQE ---")
    aqe_time = run_with_aqe(spark, large_df, small_df)
    print(f"  Time: {aqe_time:.2f}s")
    print(f"  Speedup: {no_aqe_time / aqe_time:.1f}x")

    print("\n--- Partition Coalescing ---")
    demonstrate_partition_coalescing(spark, large_df)

    large_df.unpersist()
    small_df.unpersist()
    spark.stop()

if __name__ == "__main__":
    main()
