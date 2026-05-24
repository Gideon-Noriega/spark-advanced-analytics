"""Broadcast join optimization patterns.

Demonstrates:
- Explicit broadcast hints for star schema joins
- Auto-broadcast threshold configuration
- Broadcast variable usage for lookup enrichment
"""
import time
import click
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.utils.spark_session import create_spark_session


def create_star_schema_data(spark: SparkSession, fact_rows: int) -> dict:
    """Create a star schema with fact + dimension tables."""
    fact_df = (spark.range(fact_rows)
        .withColumn("product_id", (F.rand() * 500).cast("int"))
        .withColumn("store_id", (F.rand() * 100).cast("int"))
        .withColumn("date_id", (F.rand() * 365).cast("int"))
        .withColumn("customer_id", (F.rand() * 50000).cast("int"))
        .withColumn("quantity", (F.rand() * 10 + 1).cast("int"))
        .withColumn("amount", F.round(F.rand() * 500, 2)))
    products = spark.range(500).select(
        F.col("id").alias("product_id"),
        F.concat(F.lit("Product_"), F.col("id")).alias("product_name"),
        (F.rand() * 10).cast("int").alias("category_id"))
    stores = spark.range(100).select(
        F.col("id").alias("store_id"),
        F.concat(F.lit("Store_"), F.col("id")).alias("store_name"),
        F.concat(F.lit("Region_"), (F.col("id") % 10).cast("string")).alias("region"))
    dates = spark.range(365).select(
        F.col("id").alias("date_id"),
        F.date_add(F.lit("2024-01-01"), F.col("id").cast("int")).alias("full_date"),
        F.quarter(F.date_add(F.lit("2024-01-01"), F.col("id").cast("int"))).alias("quarter"))
    return {"fact": fact_df, "products": products, "stores": stores, "dates": dates}


def join_without_broadcast(tables: dict) -> tuple:
    """Sort-merge join (no broadcast)."""
    start = time.time()
    result = (tables["fact"]
        .join(tables["products"], "product_id")
        .join(tables["stores"], "store_id")
        .join(tables["dates"], "date_id")
        .groupBy("region", "quarter", "product_name")
        .agg(F.sum("amount").alias("total_sales")))
    count = result.count()
    return count, time.time() - start


def join_with_broadcast(tables: dict) -> tuple:
    """Broadcast hash join for dimension tables."""
    start = time.time()
    result = (tables["fact"]
        .join(F.broadcast(tables["products"]), "product_id")
        .join(F.broadcast(tables["stores"]), "store_id")
        .join(F.broadcast(tables["dates"]), "date_id")
        .groupBy("region", "quarter", "product_name")
        .agg(F.sum("amount").alias("total_sales")))
    count = result.count()
    return count, time.time() - start


def broadcast_variable_lookup(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Use broadcast variables for UDF-based lookups (avoids join entirely)."""
    region_config = {f"Region_{i}": {"tax_rate": 0.06 + i * 0.01} for i in range(10)}
    bc_config = spark.sparkContext.broadcast(region_config)

    @F.udf("double")
    def get_tax_rate(region):
        config = bc_config.value
        return config.get(region, {}).get("tax_rate", 0.0)

    return df.withColumn("tax_rate", get_tax_rate(F.col("region"))).withColumn(
        "tax_amount", F.round(F.col("amount") * F.col("tax_rate"), 2))


@click.command()
@click.option("--master", default="local[*]")
@click.option("--fact-rows", default=10_000_000)
def main(master, fact_rows):
    """Run broadcast join optimization demo."""
    spark = create_spark_session(app_name="broadcast-joins-demo", master=master, enable_aqe=False)
    print(f"Creating star schema ({fact_rows:,} fact rows)...")
    tables = create_star_schema_data(spark, fact_rows)
    tables["fact"].cache()
    tables["fact"].count()

    print("\n--- Sort-Merge Join ---")
    count, smj_time = join_without_broadcast(tables)
    print(f"  Rows: {count:,}, Time: {smj_time:.2f}s")

    print("\n--- Broadcast Hash Join ---")
    count, bhj_time = join_with_broadcast(tables)
    print(f"  Rows: {count:,}, Time: {bhj_time:.2f}s")
    print(f"  Speedup: {smj_time / bhj_time:.1f}x")

    print("\n--- Broadcast Variable Lookup ---")
    joined = tables["fact"].join(F.broadcast(tables["stores"]), "store_id")
    start = time.time()
    broadcast_variable_lookup(spark, joined).count()
    print(f"  Time: {time.time() - start:.2f}s")

    tables["fact"].unpersist()
    spark.stop()

if __name__ == "__main__":
    main()
