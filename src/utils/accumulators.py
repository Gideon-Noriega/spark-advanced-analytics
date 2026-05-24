"""Custom accumulators for pipeline monitoring and metrics."""
from pyspark import AccumulatorParam
from pyspark.sql import SparkSession
from dataclasses import dataclass, field


class DictAccumulatorParam(AccumulatorParam):
    """Accumulator that merges dictionaries with numeric values."""

    def zero(self, value):
        return {}

    def addInPlace(self, acc1, acc2):
        for key, val in acc2.items():
            acc1[key] = acc1.get(key, 0) + val
        return acc1


class ListAccumulatorParam(AccumulatorParam):
    """Accumulator that collects items into a list (bounded)."""

    def __init__(self, max_size=1000):
        self.max_size = max_size

    def zero(self, value):
        return []

    def addInPlace(self, acc1, acc2):
        combined = acc1 + acc2
        return combined[-self.max_size:]


class StatsAccumulatorParam(AccumulatorParam):
    """Accumulator for running statistics (count, sum, min, max)."""

    def zero(self, value):
        return {"count": 0, "sum": 0.0, "min": float("inf"), "max": float("-inf")}

    def addInPlace(self, acc1, acc2):
        return {
            "count": acc1["count"] + acc2["count"],
            "sum": acc1["sum"] + acc2["sum"],
            "min": min(acc1["min"], acc2["min"]),
            "max": max(acc1["max"], acc2["max"]),
        }


@dataclass
class PipelineMetrics:
    """Container for pipeline monitoring accumulators."""

    records_processed: int = 0
    records_failed: int = 0
    records_by_type: dict = field(default_factory=dict)
    processing_errors: list = field(default_factory=list)
    latency_stats: dict = field(default_factory=dict)


def create_pipeline_accumulators(spark: SparkSession) -> dict:
    """Create a set of accumulators for pipeline monitoring.

    Returns dict with keys:
        - records_processed: simple counter
        - records_failed: simple counter
        - records_by_type: dict accumulator {event_type: count}
        - processing_errors: list accumulator of error messages
        - latency_stats: stats accumulator for processing latency
    """
    sc = spark.sparkContext

    return {
        "records_processed": sc.accumulator(0),
        "records_failed": sc.accumulator(0),
        "records_by_type": sc.accumulator({}, DictAccumulatorParam()),
        "processing_errors": sc.accumulator([], ListAccumulatorParam(max_size=100)),
        "latency_stats": sc.accumulator(
            {"count": 0, "sum": 0.0, "min": float("inf"), "max": float("-inf")},
            StatsAccumulatorParam(),
        ),
    }


def report_metrics(accumulators: dict) -> dict:
    """Generate a metrics report from accumulators."""
    stats = accumulators["latency_stats"].value
    avg_latency = stats["sum"] / stats["count"] if stats["count"] > 0 else 0

    return {
        "total_processed": accumulators["records_processed"].value,
        "total_failed": accumulators["records_failed"].value,
        "failure_rate": (
            accumulators["records_failed"].value
            / max(accumulators["records_processed"].value, 1)
            * 100
        ),
        "records_by_type": accumulators["records_by_type"].value,
        "avg_latency_ms": round(avg_latency, 2),
        "min_latency_ms": stats["min"] if stats["min"] != float("inf") else 0,
        "max_latency_ms": stats["max"] if stats["max"] != float("-inf") else 0,
        "recent_errors": accumulators["processing_errors"].value[-10:],
    }
