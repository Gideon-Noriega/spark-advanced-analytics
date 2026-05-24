"""Customer segmentation using RFM analysis and behavioral clustering.

Demonstrates:
- RFM (Recency, Frequency, Monetary) scoring
- Percentile-based bucketing with ntile()
- Broadcast variables for dimension enrichment
- Complex CASE expressions for segment labeling
"""
import click
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.spark_session import create_spark_session


def compute_rfm_scores(orders_df: DataFrame, reference_date: str) -> DataFrame:
    """Compute RFM scores using quintile bucketing."""
    rfm_raw = orders_df.filter(F.col("status") == "completed").groupBy("user_id").agg(
        F.datediff(F.lit(reference_date), F.max("order_timestamp")).alias("recency_days"),
        F.countDistinct("order_id").alias("frequency"),
        F.sum("total_amount").alias("monetary"),
    )
    return (
        rfm_raw
        .withColumn("r_score", F.ntile(5).over(Window.orderBy("recency_days")))
        .withColumn("f_score", F.ntile(5).over(Window.orderBy(F.desc("frequency"))))
        .withColumn("m_score", F.ntile(5).over(Window.orderBy(F.desc("monetary"))))
        .withColumn("rfm_score", F.col("r_score") + F.col("f_score") + F.col("m_score"))
    )


def assign_segments(rfm_df: DataFrame) -> DataFrame:
    """Assign customer segments based on RFM scores."""
    return rfm_df.withColumn(
        "segment",
        F.when((F.col("r_score") >= 4) & (F.col("f_score") >= 4) & (F.col("m_score") >= 4), "champions")
        .when((F.col("r_score") >= 3) & (F.col("f_score") >= 3), "loyal_customers")
        .when((F.col("r_score") >= 4) & (F.col("f_score") <= 2), "new_customers")
        .when((F.col("r_score") <= 2) & (F.col("f_score") >= 3), "at_risk")
        .when((F.col("r_score") <= 2) & (F.col("f_score") <= 2) & (F.col("m_score") >= 3), "cant_lose_them")
        .when((F.col("r_score") <= 2) & (F.col("f_score") <= 2), "lost")
        .otherwise("potential_loyalists"),
    )


@click.command()
@click.option("--master", default="local[*]")
@click.option("--input-path", default="./data/orders.json")
@click.option("--output-path", default="./output/segmentation/")
@click.option("--reference-date", default="2024-12-31")
def main(master, input_path, output_path, reference_date):
    """Run customer segmentation pipeline."""
    spark = create_spark_session(app_name="customer-segmentation", master=master)
    print("Loading order data...")
    orders_df = spark.read.json(input_path)
    orders_df = orders_df.withColumn("order_timestamp", F.to_timestamp("order_timestamp"))
    print("Computing RFM scores...")
    rfm = compute_rfm_scores(orders_df, reference_date)
    print("Assigning customer segments...")
    segmented = assign_segments(rfm)
    segmented.cache()
    print("Segment distribution:")
    segmented.groupBy("segment").agg(
        F.count("*").alias("customers"),
        F.round(F.avg("monetary"), 2).alias("avg_monetary"),
        F.round(F.avg("frequency"), 2).alias("avg_frequency"),
    ).orderBy(F.desc("customers")).show(truncate=False)
    segmented.write.mode("overwrite").parquet(f"{output_path}/rfm_segments/")
    segmented.unpersist()
    spark.stop()
    print("Customer segmentation complete.")


if __name__ == "__main__":
    main()
