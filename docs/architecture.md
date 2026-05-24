# Architecture

## System Overview

Production-grade Spark analytics processing e-commerce clickstream and order data.

## Data Flow

```
Raw Events (JSON/Kafka) -> [Bronze] Raw ingestion -> [Silver] Cleaned/enriched -> [Gold] Aggregated metrics
```

## Batch Processing
- Clickstream: session detection, funnel analysis, engagement scoring, CUBE aggregation
- Orders: line-item explosion, CLV computation, Delta Lake MERGE, Z-ordering
- Segmentation: RFM scoring with ntile(), segment assignment

## Streaming
- Real-time clicks: tumbling/sliding windows, watermarks, multi-output
- Session windows: gap-based sessions, Delta Lake sink
- Order alerts: deduplication, fraud detection, threshold alerting

## Optimization Strategies
- **Skew**: key salting, two-phase aggregation, isolated hot key handling
- **Broadcast**: star schema joins, broadcast variables for lookups
- **AQE**: partition coalescing, skew join handling, dynamic plan switching
- **Partitioning**: pruning, bucketing, file size optimization

## Stack
| Component | Technology |
|-----------|------------|
| Compute | Apache Spark 3.5 |
| Storage | Delta Lake, Iceberg |
| Object Store | MinIO (S3-compatible) |
| Serialization | Kryo + ZSTD |
| Config | Pydantic Settings |
| Testing | pytest + chispa |
