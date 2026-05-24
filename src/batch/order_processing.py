"""Order processing pipeline with Delta Lake integration.

Demonstrates:
- Delta Lake MERGE (upsert) operations
- Schema evolution with automatic merge
- Z-ordering for query optimization
- Time travel queries
- Exploding nested arrays for line-item analysis
"""
import click
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta import DeltaTable

from src.utils.spark_session import create_spark_session


def explode_order_items(orders_df: DataFrame) -> DataFrame:
    """Flatten nested order items into individual line-item rows."""
    return (
        orders_df.withColumn("item", F.explode("items"))
        .select(
            "order_id", "user_id", "order_timestamp", "status",
            "total_amount", "payment_method", "shipping_country",
            F.col("item.product_id").alias("product_id"),
            F.col("item.category").alias("category"),
            F.col("item.price").alias("item_price"),
            F.col("item.quantity").alias("item_quantity"),
        )
        .withColumn("line_total", F.col("item_price") * F.col("item_quantity"))
    )


def compute_customer_lifetime_value(line_items_df: DataFrame) -> DataFrame:
    """Calculate CLV with cumulative spend, order frequency, inter-purchase intervals."""
    customer_orders = (
        line_items_df.filter(F.col("status") == "completed")
        .groupBy("user_id", "order_id", "order_timestamp")
        .agg(F.sum("line_total").alias("order_total"))
    )
    user_window = Window.partitionBy("user_id").orderBy("order_timestamp")
    cumulative_window = Window.partitionBy("user_id").orderBy(
        "order_timestamp"
    ).rowsBetween(Window.unboundedPreceding, Window.currentRow)

    return (
        customer_orders
        .withColumn("cumulative_spend", F.sum("order_total").over(cumulative_window))
        .withColumn("order_number", F.row_number().over(user_window))
        .withColumn("prev_order_date", F.lag("order_timestamp").over(user_window))
        .withColumn(
            "days_between_orders",
            F.datediff(F.col("order_timestamp"), F.col("prev_order_date")),
        )
        .withColumn(
            "running_avg_order_value",
            F.round(F.avg("order_total").over(cumulative_window), 2),
        )
    )


def revenue_by_category(line_items_df: DataFrame) -> DataFrame:
    """Revenue analysis by product category with ranking."""
    category_revenue = (
        line_items_df.filter(F.col("status") == "completed")
        .groupBy("category")
        .agg(
            F.sum("line_total").alias("total_revenue"),
            F.count("order_id").alias("num_orders"),
            F.countDistinct("user_id").alias("unique_customers"),
            F.avg("item_price").alias("avg_item_price"),
            F.sum("item_quantity").alias("total_units_sold"),
        )
    )
    return category_revenue.withColumn(
        "revenue_rank", F.dense_rank().over(Window.orderBy(F.desc("total_revenue")))
    ).withColumn(
        "revenue_pct",
        F.round(F.col("total_revenue") / F.sum("total_revenue").over(Window.partitionBy()), 4),
    )


def upsert_to_delta(spark, new_data: DataFrame, delta_path: str) -> None:
    """Perform MERGE (upsert) into Delta table."""
    if DeltaTable.isDeltaTable(spark, delta_path):
        delta_table = DeltaTable.forPath(spark, delta_path)
        (
            delta_table.alias("target")
            .merge(new_data.alias("source"), "target.order_id = source.order_id")
            .whenMatchedUpdate(
                condition="target.status != source.status",
                set={"status": "source.status", "total_amount": "source.total_amount"},
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        print(f"  MERGE complete on {delta_path}")
        delta_table.optimize().executeZOrderBy("user_id", "order_timestamp")
        print("  Z-ORDER optimization complete")
    else:
        new_data.write.format("delta").mode("overwrite").save(delta_path)
        print(f"  Initial Delta table created at {delta_path}")


@click.command()
@click.option("--master", default="local[*]")
@click.option("--input-path", default="./data/orders.json")
@click.option("--output-path", default="./output/orders/")
@click.option("--delta-path", default="./output/delta/orders/")
def main(master, input_path, output_path, delta_path):
    """Run order processing pipeline with Delta Lake."""
    spark = create_spark_session(app_name="order-processing", master=master, enable_delta=True)
    print("Loading orders...")
    orders_df = spark.read.json(input_path)
    orders_df = orders_df.withColumn("order_timestamp", F.to_timestamp("order_timestamp"))
    print(f"  Loaded {orders_df.count():,} orders")
    print("Exploding line items...")
    line_items = explode_order_items(orders_df)
    line_items.cache()
    print("Computing CLV metrics...")
    clv = compute_customer_lifetime_value(line_items)
    clv.write.mode("overwrite").parquet(f"{output_path}/clv/")
    print("Analyzing revenue by category...")
    rev_by_cat = revenue_by_category(line_items)
    rev_by_cat.show(10, truncate=False)
    rev_by_cat.write.mode("overwrite").parquet(f"{output_path}/category_revenue/")
    print("Upserting to Delta Lake...")
    upsert_to_delta(spark, orders_df.drop("items"), delta_path)
    print("Delta Lake history:")
    DeltaTable.forPath(spark, delta_path).history().select("version", "timestamp", "operation").show(5)
    line_items.unpersist()
    spark.stop()
    print("Order processing complete.")


if __name__ == "__main__":
    main()
