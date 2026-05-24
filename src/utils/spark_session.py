"""Spark session factory with optimized configuration."""

from pyspark.sql import SparkSession
from src.utils.config import Settings, get_settings


def create_spark_session(
    app_name: str | None = None,
    master: str | None = None,
    settings: Settings | None = None,
    enable_delta: bool = True,
    enable_iceberg: bool = False,
    enable_aqe: bool = True,
    enable_s3: bool = True,
) -> SparkSession:
    """Create a configured SparkSession with production-grade settings."""
    if settings is None:
        settings = get_settings()

    builder = SparkSession.builder.appName(
        app_name or settings.spark_app_name
    ).master(master or settings.spark_master)

    builder = (
        builder.config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.executor.memory", settings.spark_executor_memory)
        .config("spark.executor.cores", settings.spark_executor_cores)
        .config("spark.sql.shuffle.partitions", settings.spark_sql_shuffle_partitions)
    )

    if enable_aqe:
        builder = (
            builder.config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1MB")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
            .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB")
        )

    builder = (
        builder.config("spark.sql.autoBroadcastJoinThreshold", "50MB")
        .config("spark.sql.broadcastTimeout", "300")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryoserializer.buffer.max", "1024m")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.files.maxPartitionBytes", "128MB")
        .config("spark.sql.join.preferSortMergeJoin", "false")
    )

    builder = (
        builder.config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
        .config("spark.sql.optimizer.dynamicPartitionPruning.useStats", "true")
        .config("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio", "0.5")
    )

    if enable_s3:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", settings.minio_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", settings.minio_access_key)
            .config("spark.hadoop.fs.s3a.secret.key", settings.minio_secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        )

    if enable_delta:
        builder = (
            builder.config(
                "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        )

    if enable_iceberg:
        builder = (
            builder.config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.iceberg.type", "hadoop")
            .config(
                "spark.sql.catalog.iceberg.warehouse", settings.warehouse_path + "iceberg/"
            )
        )

    return builder.getOrCreate()
