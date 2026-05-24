"""Clickstream analytics with window functions, UDFs, and complex aggregations.

Demonstrates:
- Session detection using window functions with gap-based sessionization
- Funnel analysis with lead/lag operations
- User engagement scoring with custom UDFs
- Multi-level aggregations (cube/rollup)
- Approximate distinct counts for cardinality estimation
"""
import click
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    DoubleType, IntegerType,
)

from src.utils.spark_session import create_spark_session
from src.utils.udfs import classify_device_udf, time_period_udf
from src.utils.accumulators import create_pipeline_accumulators, report_metrics


CLICKSTREAM_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("event_timestamp", StringType(), False),
    StructField("session_id", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("user_agent", StringType(), True),
    StructField("country", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("search_query", StringType(), True),
])

FUNNEL_STEPS = ["page_view", "product_view", "add_to_cart", "begin_checkout", "purchase"]


def detect_sessions(df: DataFrame, gap_minutes: int = 30) -> DataFrame:
    """Detect user sessions using gap-based sessionization.

    A new session starts when the time between consecutive events
    for the same user exceeds the specified gap threshold.
    """
    user_window = Window.partitionBy("user_id").orderBy("event_timestamp")

    return (
        df.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        .withColumn("prev_timestamp", F.lag("event_timestamp").over(user_window))
        .withColumn(
            "time_gap_seconds",
            F.unix_timestamp("event_timestamp") - F.unix_timestamp("prev_timestamp"),
        )
        .withColumn(
            "new_session",
            F.when(
                (F.col("time_gap_seconds") > gap_minutes * 60)
                | F.col("prev_timestamp").isNull(),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
        .withColumn(
            "detected_session_id",
            F.concat(
                F.col("user_id"),
                F.lit("_sess_"),
                F.sum("new_session").over(user_window).cast(StringType()),
            ),
        )
        .drop("prev_timestamp", "time_gap_seconds", "new_session")
    )


def compute_funnel_metrics(df: DataFrame) -> DataFrame:
    """Compute conversion funnel metrics with step-over-step drop-off."""
    funnel_df = (
        df.filter(F.col("event_type").isin(FUNNEL_STEPS))
        .withColumn(
            "step_number",
            F.when(F.col("event_type") == "page_view", 0)
            .when(F.col("event_type") == "product_view", 1)
            .when(F.col("event_type") == "add_to_cart", 2)
            .when(F.col("event_type") == "begin_checkout", 3)
            .when(F.col("event_type") == "purchase", 4),
        )
    )
    session_window = Window.partitionBy("detected_session_id")
    user_max_step = (
        funnel_df.withColumn("max_step", F.max("step_number").over(session_window))
        .select("detected_session_id", "max_step")
        .distinct()
    )
    funnel_counts = (
        user_max_step.groupBy("max_step")
        .agg(F.countDistinct("detected_session_id").alias("sessions_at_step"))
        .orderBy("max_step")
    )
    step_window = Window.orderBy("max_step").rowsBetween(
        Window.currentRow, Window.unboundedFollowing
    )
    return funnel_counts.withColumn(
        "sessions_reached", F.sum("sessions_at_step").over(step_window)
    )


def compute_user_engagement(df: DataFrame) -> DataFrame:
    """Compute per-user engagement metrics with percentile ranking."""
    user_metrics = df.groupBy("user_id").agg(
        F.count("event_id").alias("total_events"),
        F.countDistinct("detected_session_id").alias("unique_sessions"),
        F.countDistinct(F.to_date("event_timestamp")).alias("active_days"),
        F.max("event_timestamp").alias("last_event"),
        F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)).alias("total_spend"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
        F.approx_count_distinct("product_id").alias("unique_products_viewed"),
    )
    user_metrics = (
        user_metrics.withColumn(
            "events_per_day",
            F.round(F.col("total_events") / F.greatest(F.col("active_days"), F.lit(1)), 2),
        )
        .withColumn(
            "conversion_rate",
            F.round(F.col("purchases") / F.greatest(F.col("unique_sessions"), F.lit(1)), 4),
        )
    )
    rank_window = Window.orderBy(F.desc("total_events"))
    return (
        user_metrics.withColumn("engagement_percentile", F.percent_rank().over(rank_window))
        .withColumn(
            "engagement_tier",
            F.when(F.col("engagement_percentile") <= 0.1, "power_user")
            .when(F.col("engagement_percentile") <= 0.3, "active")
            .when(F.col("engagement_percentile") <= 0.6, "casual")
            .otherwise("dormant"),
        )
    )


def hourly_traffic_analysis(df: DataFrame) -> DataFrame:
    """Analyze traffic by hour with 7-day rolling averages."""
    hourly_counts = (
        df.withColumn("hour", F.hour("event_timestamp"))
        .withColumn("date", F.to_date("event_timestamp"))
        .groupBy("date", "hour")
        .agg(
            F.count("event_id").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)).alias("revenue"),
        )
    )
    time_window = Window.partitionBy("hour").orderBy("date").rowsBetween(-6, 0)
    return hourly_counts.withColumn(
        "rolling_7d_avg_events", F.round(F.avg("event_count").over(time_window), 2)
    ).withColumn(
        "rolling_7d_avg_revenue", F.round(F.avg("revenue").over(time_window), 2)
    )


def cube_aggregation(df: DataFrame) -> DataFrame:
    """Multi-dimensional CUBE aggregation for slice-and-dice analysis."""
    enriched = (
        df.withColumn("device_type", classify_device_udf(F.col("user_agent")))
        .withColumn("time_period", time_period_udf(F.hour("event_timestamp")))
    )
    return (
        enriched.cube("country", "device_type", "time_period")
        .agg(
            F.count("event_id").alias("total_events"),
            F.countDistinct("user_id").alias("unique_users"),
            F.approx_count_distinct("detected_session_id").alias("approx_sessions"),
            F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)).alias("revenue"),
        )
        .withColumn("grouping_id", F.grouping_id("country", "device_type", "time_period"))
        .orderBy(F.desc("total_events"))
    )


@click.command()
@click.option("--master", default="local[*]", help="Spark master URL")
@click.option("--input-path", default="./data/clickstream.json")
@click.option("--output-path", default="./output/clickstream/")
def main(master, input_path, output_path):
    """Run clickstream analytics batch pipeline."""
    spark = create_spark_session(app_name="clickstream-analytics", master=master)
    accumulators = create_pipeline_accumulators(spark)
    print("Loading clickstream data...")
    df = spark.read.json(input_path, schema=CLICKSTREAM_SCHEMA)
    print(f"  Loaded {df.count():,} events")
    print("Detecting sessions...")
    df = detect_sessions(df, gap_minutes=30)
    df.cache()
    print("Computing funnel metrics...")
    funnel = compute_funnel_metrics(df)
    funnel.show(10, truncate=False)
    funnel.coalesce(1).write.mode("overwrite").json(f"{output_path}/funnel/")
    print("Computing user engagement scores...")
    engagement = compute_user_engagement(df)
    engagement.write.mode("overwrite").parquet(f"{output_path}/engagement/")
    engagement.groupBy("engagement_tier").count().show()
    print("Running hourly traffic analysis...")
    hourly = hourly_traffic_analysis(df)
    hourly.write.mode("overwrite").parquet(f"{output_path}/hourly/")
    print("Running CUBE aggregation...")
    cube_result = cube_aggregation(df)
    cube_result.write.mode("overwrite").parquet(f"{output_path}/cube/")
    df.unpersist()
    print(f"Pipeline complete. Metrics: {report_metrics(accumulators)}")
    spark.stop()


if __name__ == "__main__":
    main()
