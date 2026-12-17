# StreamLake - Real-Time Event Lakehouse

**Status: Planned.** This repository contains the project proposal only. Implementation has not started.

## Objective

Make incoming events available for near-real-time analysis while preserving raw data for replay.

## Proposed technology stack

Kafka, Spark Structured Streaming, Apache Iceberg, MinIO and Trino

## Planned architecture

Streaming jobs will append Kafka records to raw Iceberg tables in object storage. A second stage will validate schemas, deduplicate events and publish curated tables for SQL queries.

## Planned features

- Quarantine malformed payloads with rejection reasons.
- Handle late events with event-time windows.
- Resume from checkpoints and compare replayed aggregates.
