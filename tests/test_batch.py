"""Tests for batch processing modules."""
import pytest
from pyspark.sql import functions as F
from src.batch.clickstream_analytics import detect_sessions, compute_funnel_metrics, compute_user_engagement


@pytest.mark.integration
class TestSessionDetection:
    def test_same_session_within_gap(self, spark, sample_clickstream):
        """Events within 30-min gap should be in the same session."""
        df = sample_clickstream.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        result = detect_sessions(df, gap_minutes=30)
        u1_sessions = result.filter(F.col("user_id") == "u1").select("detected_session_id").distinct().count()
        assert u1_sessions == 1

    def test_new_session_after_gap(self, spark, sample_clickstream):
        """Events separated by >30min should be different sessions."""
        df = sample_clickstream.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        result = detect_sessions(df, gap_minutes=30)
        u2_sessions = result.filter(F.col("user_id") == "u2").select("detected_session_id").distinct().count()
        assert u2_sessions == 2

    def test_session_id_format(self, spark, sample_clickstream):
        """Session IDs should contain _sess_."""
        df = sample_clickstream.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        result = detect_sessions(df, gap_minutes=30)
        for row in result.select("detected_session_id").distinct().collect():
            assert "_sess_" in row.detected_session_id


@pytest.mark.integration
class TestFunnelMetrics:
    def test_funnel_has_results(self, spark, sample_clickstream):
        df = sample_clickstream.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        df = detect_sessions(df, gap_minutes=30)
        funnel = compute_funnel_metrics(df)
        assert funnel.count() > 0

    def test_funnel_monotonic_decrease(self, spark, sample_clickstream):
        """Sessions reached should decrease at each step."""
        df = sample_clickstream.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        df = detect_sessions(df, gap_minutes=30)
        funnel = compute_funnel_metrics(df)
        rows = funnel.orderBy("max_step").collect()
        for i in range(len(rows) - 1):
            assert rows[i].sessions_reached >= rows[i + 1].sessions_reached


@pytest.mark.integration
class TestUserEngagement:
    def test_engagement_tiers_assigned(self, spark, sample_clickstream):
        df = sample_clickstream.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        df = detect_sessions(df, gap_minutes=30)
        engagement = compute_user_engagement(df)
        assert engagement.filter(F.col("engagement_tier").isNull()).count() == 0

    def test_metrics_positive(self, spark, sample_clickstream):
        df = sample_clickstream.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        df = detect_sessions(df, gap_minutes=30)
        engagement = compute_user_engagement(df)
        assert engagement.filter(F.col("total_events") < 0).count() == 0
