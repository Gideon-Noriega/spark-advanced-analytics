"""Application configuration using Pydantic settings."""

from pydantic_settings import BaseSettings
from pydantic import Field


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    spark_master: str = Field(default="local[*]", description="Spark master URL")
    spark_app_name: str = Field(default="spark-advanced-analytics")
    spark_driver_memory: str = Field(default="4g")
    spark_executor_memory: str = Field(default="4g")
    spark_executor_cores: int = Field(default=4)
    spark_sql_shuffle_partitions: int = Field(default=200)

    minio_endpoint: str = Field(default="http://localhost:9000")
    minio_access_key: str = Field(default="minioadmin")
    minio_secret_key: str = Field(default="minioadmin")
    warehouse_path: str = Field(default="s3a://warehouse/")
    checkpoint_path: str = Field(default="s3a://checkpoints/")

    delta_table_path: str = Field(default="s3a://warehouse/delta/")

    data_output_dir: str = Field(default="./data")
    num_users: int = Field(default=10000)
    num_click_events: int = Field(default=1_000_000)
    num_orders: int = Field(default=100_000)

    streaming_trigger_interval: str = Field(default="10 seconds")
    watermark_delay: str = Field(default="5 minutes")

    log_level: str = Field(default="INFO")

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}


def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
