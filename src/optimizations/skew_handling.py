"""Data skew handling techniques for large-scale joins and aggregations.

Demonstrates:
- Key salting for skewed joins
- Two-phase aggregation for hot keys
- Isolated skew handling (separate processing for hot keys)
"""
import time
import click
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.utils.spark_session import create_spark_session


def create_skewed_data(spark: SparkSession, num_rows: int) -> tuple:
    """Generate skewed test data. 1% of keys account for 50% of rows."""
    fact_df = spark.range(num_rows).withColumn(
        "join_key",
        F.when(F.rand() < 0.5, (F.rand() * 10).cast("int").cast("string"))
        .otherwise((F.rand() * 10000).cast("int").cast("string")),
    ).withColumn("value", F.rand() * 1000).withColumn("timestamp", F.current_timestamp())

    dim_df = spark.range(10000).select(
        F.col("id").cast("string").alias("join_key"),
        F.concat(F.lit("product_"), F.col("id")).alias("product_name"),
        (F.rand() * 100).alias("weight"),
    )
    return fact_df, dim_df


def naive_join(fact_df: DataFrame, dim_df: DataFrame) -> tuple:
    """Standard join (suffers from skew)."""
    start = time.time()
    result = fact_df.join(dim_df, "join_key", "inner")
    count = result.count()
    return result, time.time() - start


def salted_join(fact_df: DataFrame, dim_df: DataFrame, num_salts: int = 10) -> tuple:
    """Salted join: distribute hot keys across partitions via random salt.

    1. Add random salt to fact table join key
    2. Explode dimension table with all salt values
    3. Join on (original_key + salt) to distribute skew
    """
    start = time.time()
    salted_fact = fact_df.withColumn("salt", (F.rand() * num_salts).cast("int")).withColumn(
        "salted_key", F.concat(F.col("join_key"), F.lit("_"), F.col("salt")))

    salt_array = F.array([F.lit(s) for s in range(num_salts)])
    salted_dim = (dim_df.withColumn("salt", F.explode(salt_array))
        .withColumn("salted_key", F.concat(F.col("join_key"), F.lit("_"), F.col("salt"))))

    result = salted_fact.join(salted_dim, "salted_key", "inner").drop("salt", "salted_key")
    count = result.count()
    return result, time.time() - start


def two_phase_aggregation(df: DataFrame, group_col: str, agg_col: str) -> DataFrame:
    """Two-phase aggregation: partial agg with salt, then final combine.

    Phase 1: Group by (key + salt) for distributed partial aggregation
    Phase 2: Group by key only to combine partial results
    """
    num_salts = 20
    partial = (df.withColumn("salt", (F.rand() * num_salts).cast("int"))
        .groupBy(group_col, "salt")
        .agg(F.sum(agg_col).alias("partial_sum"),
             F.count("*").alias("partial_count"),
             F.min(agg_col).alias("partial_min"),
             F.max(agg_col).alias("partial_max")))
    return partial.groupBy(group_col).agg(
        F.sum("partial_sum").alias("total_sum"),
        F.sum("partial_count").alias("total_count"),
        F.min("partial_min").alias("min_value"),
        F.max("partial_max").alias("max_value"),
    ).withColumn("avg_value", F.col("total_sum") / F.col("total_count"))


def isolated_skew_handling(spark, fact_df: DataFrame, dim_df: DataFrame, hot_keys: list) -> DataFrame:
    """Isolate hot keys for broadcast join, normal join for the rest."""
    hot_fact = fact_df.filter(F.col("join_key").isin(hot_keys))
    cold_fact = fact_df.filter(~F.col("join_key").isin(hot_keys))
    hot_dim = dim_df.filter(F.col("join_key").isin(hot_keys))
    hot_result = hot_fact.join(F.broadcast(hot_dim), "join_key", "inner")
    cold_result = cold_fact.join(dim_df, "join_key", "inner")
    return hot_result.unionByName(cold_result)


@click.command()
@click.option("--master", default="local[*]")
@click.option("--num-rows", default=10_000_000)
@click.option("--num-salts", default=10)
def main(master, num_rows, num_salts):
    """Run skew handling demonstrations."""
    spark = create_spark_session(app_name="skew-handling-demo", master=master, enable_aqe=False)
    print(f"Generating skewed data ({num_rows:,} rows)...")
    fact_df, dim_df = create_skewed_data(spark, num_rows)
    fact_df.cache()
    dim_df.cache()
    fact_df.count()

    print("\n--- Naive Join ---")
    _, naive_time = naive_join(fact_df, dim_df)
    print(f"  Time: {naive_time:.2f}s")

    print(f"\n--- Salted Join ({num_salts} salts) ---")
    _, salted_time = salted_join(fact_df, dim_df, num_salts)
    print(f"  Time: {salted_time:.2f}s")
    print(f"  Speedup: {naive_time / salted_time:.1f}x")

    print("\n--- Two-Phase Aggregation ---")
    start = time.time()
    two_phase_aggregation(fact_df, "join_key", "value").count()
    print(f"  Time: {time.time() - start:.2f}s")

    print("\n--- Isolated Skew Handling ---")
    hot_keys = [str(i) for i in range(10)]
    start = time.time()
    isolated_skew_handling(spark, fact_df, dim_df, hot_keys).count()
    print(f"  Time: {time.time() - start:.2f}s")

    fact_df.unpersist()
    dim_df.unpersist()
    spark.stop()

if __name__ == "__main__":
    main()
