# Granular DLQ and Data Lineage Architecture

Author: Imam Syauqi Achmad
Date: 2026-08-11
Status: Proposed
Source of truth:
  - Implementation: `DCIM_SRV_DATA_COLLECTION` (private, actual running code)
  - Architecture reference: `dcim-wiki` Block 2 Data Ingestion & Integration

---

## 1. Purpose

This document outlines the generic architectural pattern for handling pipeline failures (Dead Letter Queues) and tracking end-to-end event lineage across the DCIM platform. It translates patterns established in the actual implementation to a public-safe reference design.

---

## 2. Granular Dead Letter Queue (DLQ) Architecture

Instead of a single monolithic DLQ topic, the pipeline routes failed events to specific DLQ topics based on the exact phase of failure. This facilitates specialized retry logic and easier debugging.

### 2.1 DLQ Topic Structure

| Topic Name | Trigger Condition | Content Payload | Consumer Action |
|---|---|---|---|
| `dcim.dlq.parse-failure` | Malformed JSON, Avro schema mismatch, validation quarantine | Original unparsed byte array + error reason | Human intervention / Schema update |
| `dcim.dlq.enrichment-failure` | Cache miss, CMDB timeout | Normalized Avro envelope + error | Auto-retry with backoff |
| `dcim.dlq.delivery-failure` | Target store (ES/PostgreSQL/Timescale) connection timeout | Enriched Avro envelope + error | Auto-retry with backoff |

### 2.2 DLQ Consumer & Retry Pattern

The unified DLQ consumer subscribes to all `dcim.dlq.*` topics and performs the following:
1. **Log & Alert**: Records the failure to the `dlq_records` PostgreSQL table.
2. **Backoff Calculation**: Uses decorrelated jitter: `delay = min(30s, random(1s, last_delay * 3))`.
3. **Replay**: If the error is transient (e.g., delivery failure), it pushes the message back to the appropriate pipeline topic after the backoff period.
4. **Archive**: After maximum retries, the message is permanently archived and marked for human operator review.

---

## 3. Data Lineage Tracking

Data lineage traces the path of an event from source ingestion to final persistence, ensuring auditability and measuring stage-by-stage latency.

### 3.1 Lineage Stages

Lineage records 4 distinct stages. Unlike inline metadata appending, the actual implementation uses an **out-of-band, asynchronous batch writer** to minimize pipeline latency overhead.

1. **`ingested`**: Event successfully parsed by the orchestrator (NiFi) and produced to a raw topic.
2. **`validated`**: Event processed by the Normalizer and Validation Engine (yields `accepted`, `quarantined`, or `duplicate`).
3. **`enriched`**: Event augmented with CMDB and Asset context.
4. **`routed`**: Event successfully delivered to downstream stores (TimescaleDB, Elasticsearch, etc.).

### 3.2 Out-of-Band Persistence Model

```text
Pipeline Component (e.g., Normalizer)
       │
       ▼
 ┌───────────┐    Async Queue    ┌──────────────────────┐
 │ Lineage   │──────────────────►│ Lineage Batch Writer │
 │ Tracker   │                   │ (Max 500/flush)      │
 └───────────┘                   └──────────┬───────────┘
                                            │
                                            ▼
                                   ┌────────────────┐
                                   │ PostgreSQL     │
                                   │ event_lineage  │
                                   └────────────────┘
```

### 3.3 Relational Schema (Reference)

```sql
-- Generic representation of actual schema
CREATE TABLE event_lineage (
    lineage_id          UUID PRIMARY KEY,
    event_id            TEXT NOT NULL,
    source_system       VARCHAR(100),

    -- Stage 1
    ingested_at         TIMESTAMPTZ,

    -- Stage 2
    validation_status   VARCHAR(20),
    validated_at        TIMESTAMPTZ,
    validation_error    TEXT,

    -- Stage 3
    enrichment_status   VARCHAR(20),
    enriched_at         TIMESTAMPTZ,
    enrichment_error    TEXT,

    -- Stage 4
    routing_status      VARCHAR(20),
    routed_at           TIMESTAMPTZ,
    target_store        VARCHAR(50),
    target_id           VARCHAR(100),

    -- Latency
    processing_ms_total INTEGER
);

CREATE INDEX idx_lineage_event_id ON event_lineage(event_id);
CREATE INDEX idx_lineage_source ON event_lineage(source_system);
CREATE INDEX idx_lineage_status ON event_lineage(validation_status, enrichment_status, routing_status);
```

By partitioning this table monthly, the platform maintains a highly performant audit trail for data quality SLA validation without degrading message broker throughput.
