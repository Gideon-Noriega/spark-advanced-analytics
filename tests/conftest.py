"""Shared test fixtures for Spark test suite."""
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Create a SparkSession for testing."""
    session = (
        SparkSession.builder.master("local[2]")
        .appName("spark-analytics-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    yield session
    session.stop()


@pytest.fixture
def sample_clickstream(spark):
    """Create sample clickstream data for testing."""
    data = [
        ("e1", "u1", "page_view", "2024-01-01 10:00:00", "s1", "google.com", "US", None, None, None),
        ("e2", "u1", "product_view", "2024-01-01 10:05:00", "s1", "google.com", "US", "P1", "Electronics", None),
        ("e3", "u1", "add_to_cart", "2024-01-01 10:10:00", "s1", "google.com", "US", "P1", "Electronics", 99.99),
        ("e4", "u1", "purchase", "2024-01-01 10:15:00", "s1", "google.com", "US", "P1", "Electronics", 99.99),
        ("e5", "u2", "page_view", "2024-01-01 11:00:00", "s2", "facebook.com", "UK", None, None, None),
        ("e6", "u2", "product_view", "2024-01-01 11:03:00", "s2", "facebook.com", "UK", "P2", "Clothing", None),
        ("e7", "u2", "page_view", "2024-01-01 14:00:00", "s3", "direct", "UK", None, None, None),
        ("e8", "u3", "page_view", "2024-01-01 09:00:00", "s4", "email", "DE", None, None, None),
        ("e9", "u3", "search", "2024-01-01 09:02:00", "s4", "email", "DE", None, None, None),
    ]
    columns = ["event_id", "user_id", "event_type", "event_timestamp",
               "session_id", "referrer", "country", "product_id", "category", "price"]
    return spark.createDataFrame(data, columns)


@pytest.fixture
def sample_orders(spark):
    """Create sample order data for testing."""
    data = [
        ("o1", "u1", "2024-01-01 10:15:00", "completed", 99.99, "credit_card", "US"),
        ("o2", "u1", "2024-01-15 14:30:00", "completed", 249.50, "paypal", "US"),
        ("o3", "u2", "2024-01-05 09:00:00", "completed", 49.99, "credit_card", "UK"),
        ("o4", "u2", "2024-01-20 16:45:00", "cancelled", 150.00, "apple_pay", "UK"),
        ("o5", "u3", "2024-02-01 11:00:00", "completed", 599.99, "credit_card", "DE"),
    ]
    columns = ["order_id", "user_id", "order_timestamp", "status",
               "total_amount", "payment_method", "shipping_country"]
    return spark.createDataFrame(data, columns)
