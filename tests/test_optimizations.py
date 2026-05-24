"""Tests for optimization modules."""
import pytest
from pyspark.sql import functions as F
from src.optimizations.skew_handling import create_skewed_data, salted_join, two_phase_aggregation


@pytest.mark.integration
class TestSkewHandling:
    def test_salted_join_correctness(self, spark):
        """Salted join should produce same count as naive join."""
        fact, dim = create_skewed_data(spark, 10000)
        naive_count = fact.join(dim, "join_key", "inner").count()
        salted_result, _ = salted_join(fact, dim, num_salts=5)
        assert salted_result.count() == naive_count

    def test_two_phase_aggregation(self, spark):
        """Two-phase agg should match single-phase totals."""
        df = spark.range(10000).withColumn(
            "key", (F.rand() * 10).cast("int").cast("string")
        ).withColumn("value", F.rand() * 100)
        expected = df.groupBy("key").agg(F.sum("value").alias("total_sum"))
        result = two_phase_aggregation(df, "key", "value")
        exp_total = expected.agg(F.sum("total_sum")).collect()[0][0]
        res_total = result.agg(F.sum("total_sum")).collect()[0][0]
        assert abs(exp_total - res_total) < 0.01
