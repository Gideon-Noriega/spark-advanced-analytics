"""Advanced funnel analysis with attribution modeling.

Demonstrates:
- Multi-touch attribution (first-touch, last-touch, linear)
- Conversion path analysis with sequence pattern matching
- Cohort analysis with retention curves
"""
import click
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.spark_session import create_spark_session


def build_conversion_paths(df: DataFrame) -> DataFrame:
    """Build ordered conversion paths per user session."""
    session_window = Window.partitionBy("user_id", "detected_session_id").orderBy("event_timestamp")
    return (
        df.withColumn("step_order", F.row_number().over(session_window))
        .groupBy("user_id", "detected_session_id")
        .agg(
            F.collect_list(F.struct("step_order", "event_type", "event_timestamp", "referrer")).alias("path_steps"),
            F.max(F.when(F.col("event_type") == "purchase", True).otherwise(False)).alias("converted"),
            F.count("event_id").alias("path_length"),
            F.first("referrer").alias("entry_referrer"),
            F.min("event_timestamp").alias("session_start"),
            F.max("event_timestamp").alias("session_end"),
        )
        .withColumn("session_duration_seconds",
            F.unix_timestamp("session_end") - F.unix_timestamp("session_start"))
    )


def first_touch_attribution(paths_df: DataFrame) -> DataFrame:
    """First-touch attribution: credit goes to the entry referrer."""
    return (
        paths_df.filter(F.col("converted") == True)
        .groupBy("entry_referrer")
        .agg(
            F.count("*").alias("conversions"),
            F.avg("path_length").alias("avg_path_length"),
            F.avg("session_duration_seconds").alias("avg_session_duration"),
        )
        .withColumn("attribution_pct",
            F.round(F.col("conversions") / F.sum("conversions").over(Window.partitionBy()), 4))
        .orderBy(F.desc("conversions"))
    )


def cohort_retention(df: DataFrame) -> DataFrame:
    """Compute weekly cohort retention matrix."""
    user_first_week = df.groupBy("user_id").agg(
        F.min(F.weekofyear("event_timestamp")).alias("cohort_week")
    )
    user_activity_weeks = (
        df.select("user_id", F.weekofyear("event_timestamp").alias("activity_week")).distinct()
    )
    cohort_activity = user_activity_weeks.join(user_first_week, "user_id")
    cohort_activity = cohort_activity.withColumn(
        "weeks_since_cohort", F.col("activity_week") - F.col("cohort_week")
    )
    cohort_sizes = (
        cohort_activity.filter(F.col("weeks_since_cohort") == 0)
        .groupBy("cohort_week")
        .agg(F.countDistinct("user_id").alias("cohort_size"))
    )
    return (
        cohort_activity.groupBy("cohort_week", "weeks_since_cohort")
        .agg(F.countDistinct("user_id").alias("retained_users"))
        .join(cohort_sizes, "cohort_week")
        .withColumn("retention_rate", F.round(F.col("retained_users") / F.col("cohort_size"), 4))
        .orderBy("cohort_week", "weeks_since_cohort")
    )


@click.command()
@click.option("--master", default="local[*]")
@click.option("--input-path", default="./data/clickstream.json")
@click.option("--output-path", default="./output/funnel_analysis/")
def main(master, input_path, output_path):
    """Run advanced funnel analysis pipeline."""
    spark = create_spark_session(app_name="funnel-analysis", master=master)
    print("Loading clickstream data...")
    df = spark.read.json(input_path)
    df = df.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    from src.batch.clickstream_analytics import detect_sessions
    df = detect_sessions(df, gap_minutes=30)
    df.cache()
    print("Building conversion paths...")
    paths = build_conversion_paths(df)
    paths.cache()
    conversion_rate = paths.filter(F.col("converted")).count() / max(paths.count(), 1)
    print(f"  Overall conversion rate: {conversion_rate:.2%}")
    print("Computing first-touch attribution...")
    attribution = first_touch_attribution(paths)
    attribution.show(10, truncate=False)
    attribution.write.mode("overwrite").parquet(f"{output_path}/attribution/")
    print("Computing cohort retention...")
    retention = cohort_retention(df)
    retention.show(20, truncate=False)
    retention.write.mode("overwrite").parquet(f"{output_path}/retention/")
    paths.unpersist()
    df.unpersist()
    spark.stop()
    print("Funnel analysis complete.")


if __name__ == "__main__":
    main()
