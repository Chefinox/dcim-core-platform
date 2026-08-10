# Multi-Source Data Ingestion Pipeline — Reference Architecture Pattern

Author: Imam Syauqi Achmad
Date: 2026-08-10
Status: Proposed
References:
  - `dcim-wiki` Block 2 Data Ingestion & Integration Reference Design
  - ADR-0023 (Connector Polling & Source-Impact Controls)
  - ADR-0004 (Read-Only Integration Plane)
  - ADR-0024 (Python/FastAPI Service Language Baseline)

---

## 1. Purpose

This document describes the **generic architecture pattern** for a multi-source
data ingestion pipeline used to collect telemetry, health, and inventory data
from heterogeneous DCIM infrastructure sources.

This is a design reference — it contains no credential, endpoint, IP, hostname,
topology, or operational data from any live environment. All examples use
synthetic identifiers and reserved domains/IPs per DATA-HANDLING.md.

---

## 2. Pipeline Overview

```text
┌─────────────────────────────────────────────────────────────────────────┐
│                     Data Ingestion Pipeline                             │
│                                                                         │
│  ┌────────────┐  ┌────────────┐  ┌────────────┐  ┌────────────┐      │
│  │ Connector  │  │ Connector  │  │ Connector  │  │ Connector  │      │
│  │ (Redfish)  │  │ (SNMPv3)   │  │ (REST API) │  │ (ONVIF)    │      │
│  └─────┬──────┘  └─────┬──────┘  └─────┬──────┘  └─────┬──────┘      │
│        │               │               │               │               │
│  ┌─────┴───────────────┴───────────────┴───────────────┴──────────┐   │
│  │              Message Broker (KRaft Cluster, TLS)                │   │
│  │              Topics: raw / normalized / enriched / dlq          │   │
│  └──────────────────────────┬─────────────────────────────────────┘   │
│                             │                                          │
│  ┌──────────────────────────┴─────────────────────────────────────┐   │
│  │                   Normalizer Service                            │   │
│  │         Schema mapping · Field resolution · Type coercion       │   │
│  └──────────────────────────┬─────────────────────────────────────┘   │
│                             │                                          │
│  ┌──────────────────────────┴─────────────────────────────────────┐   │
│  │                  Validation Processor                           │   │
│  │     Schema · Range · Format · Freshness · Dedup · Source        │   │
│  └──────────┬───────────────────────────────────┬─────────────────┘   │
│             │ accepted                          │ quarantined          │
│  ┌──────────┴──────────┐             ┌──────────┴──────────┐         │
│  │  Enrichment Service │             │    DLQ Consumer      │         │
│  │  (CMDB/Asset Lookup │             │  (Retry + Archive)   │         │
│  │   + Redis Cache)    │             └─────────────────────┘         │
│  └──────────┬──────────┘                                              │
│             │                                                          │
│  ┌──────────┴──────────────────────────────────────────────────────┐  │
│  │                    Target Stores                                 │  │
│  │  PostgreSQL (SoT) · Elasticsearch (Search) · CMDB · Analytics   │  │
│  └──────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Source Connectors

Each source class has a dedicated connector that implements the fixture-replay
adapter pattern (ADR-0023). All connectors are **read-only** — write, control,
power, reset, firmware, and configuration methods are unavailable by design.

### 3.1 Connector Classes

| Source Class | Transport | Protocol | Example Sources |
|---|---|---|---|
| Server BMC | Redfish | HTTPS REST | Health, thermal, power, inventory |
| Network Equipment | SNMPv3 | UDP | Interface utilization, errors, status |
| Power (UPS/PDU) | SNMPv3 | UDP | Input/output voltage, battery, load |
| Storage (NAS) | REST API | HTTPS | Volume capacity, health, disk status |
| Surveillance (NVR) | ONVIF/REST | HTTPS | Channel status, recording, storage |

### 3.2 Polling Controls (per ADR-0023)

Every connector enforces:

- **Minimum poll interval** — 30–300 s depending on source class and criticality
- **Connect/read timeouts** — 3–10 s
- **Max concurrent requests** — 1–4 per source
- **Circuit breaker** — 3-state (closed → open → half-open), threshold-based
- **Kill switch** — 3-tier (config flag, stop file, SIGTERM)
- **Rate ceiling** — registered in authorization entry, violation = policy breach

### 3.3 Circuit Breaker Pattern

```text
                    ┌─────────┐
         success    │         │  failure count
      ┌────────────►│ CLOSED  ├──────────────┐
      │             │         │              │
      │             └─────────┘              ▼
      │                               ┌───────────┐
      │                               │           │
      │            cooldown timer      │   OPEN    │
      │         ┌─────────────────────►│           │
      │         │                      └─────┬─────┘
      │         │                            │
      │   ┌─────┴──────┐            timer    │
      │   │            │◄────────────────────┘
      └───┤ HALF-OPEN  │
          │            │
          └────────────┘
```

**Trigger conditions:**
- N consecutive failures (default: 3–5 depending on source class)
- Error rate exceeding threshold within sliding window (50%/60 s)
- Explicit resource-unavailable response (HTTP 429, SNMP `resourceUnavailable`)

**Cooldown:** 60–120 s depending on source class. Half-open sends a single probe
before closing the circuit.

---

## 4. Message Broker Architecture

### 4.1 Cluster Configuration

| Parameter | Development | Production Target |
|---|---|---|
| Cluster mode | KRaft (no ZooKeeper) | KRaft |
| Broker count | 1 (dev) / 3 (reference) | 3+ |
| Replication factor | 1 (dev) / 3 (reference) | 3 |
| Min in-sync replicas | 1 (dev) / 2 (reference) | 2 |
| Transport | TLS 1.2+ | TLS 1.2+ mutual |
| Authentication | SASL/PLAIN (dev) | SASL/SCRAM-SHA-512 |

### 4.2 Topic Architecture

```text
                 ┌─────────────────────────────┐
                 │    Per-Source Raw Topics      │
                 │  dcim.raw.<class>.<subtype>   │
                 └──────────────┬────────────────┘
                                │
                 ┌──────────────┴────────────────┐
                 │   dcim.normalized.events       │
                 └──────────────┬────────────────┘
                                │
                 ┌──────────────┴────────────────┐
                 │   dcim.enriched.events         │
                 └──────────────┬────────────────┘
                                │
            ┌───────────────────┼───────────────────┐
            ▼                   ▼                   ▼
   ┌────────────────┐ ┌────────────────┐ ┌────────────────┐
   │  Target Store   │ │  Analytics     │ │  SIEM/SOAR     │
   │  Consumers      │ │  Bridge        │ │  Consumer      │
   └────────────────┘ └────────────────┘ └────────────────┘
```

### 4.3 DLQ Topics (Granular)

Three dedicated DLQ topics by failure stage:

| DLQ Topic | Trigger | Content |
|---|---|---|
| `dcim.dlq.parse-failure` | Unparseable raw message, schema mismatch | Original bytes + error reason |
| `dcim.dlq.enrichment-failure` | CMDB/asset lookup failure, timeout | Normalized envelope + error |
| `dcim.dlq.delivery-failure` | Target store write failure after retries | Enriched envelope + error |

DLQ consumer provides configurable retry with decorrelated jitter backoff
(`delay = min(30s, random(1s, last × 3))`).

### 4.4 Schema Strategy

| Layer | Format | Registry |
|---|---|---|
| External/API contracts | JSON Schema | Repository (`schemas/`) |
| Broker internal (optional) | Avro | Confluent Schema Registry |
| Canonical envelope | JSON Schema `event-envelope.schema.json` | Repository |

Schema versioning follows semver. Breaking changes require:
1. New schema version
2. Dual-consumer support during migration window
3. ADR documenting migration path

---

## 5. Validation Processor

The validation processor applies a configurable rule chain to each normalized
event before it can proceed to enrichment. Events failing validation are
quarantined (routed to DLQ with reason).

### 5.1 Validation Rules

| Rule | Input | Check | Quarantine Reason |
|---|---|---|---|
| Schema compliance | Full envelope | JSON Schema `event-envelope.schema.json` | `schema_invalid` |
| Mandatory fields | `event_id`, `occurred_at`, `source`, `event_type`, `payload` | Non-null, non-empty | `mandatory_field_missing` |
| Data type | Payload fields per metric mapping | Expected type matches actual | `type_mismatch` |
| Range | Numeric payload values | Within configured min/max bounds | `value_out_of_range` |
| Format | String payload values | Regex pattern match | `format_invalid` |
| Duplicate detection | `event_id` + content hash | Windowed dedup (configurable TTL) | `duplicate` |
| Freshness | `occurred_at` vs current time | Within max staleness window | `stale_event` |
| Source allowlist | `source.system` + `source.connector` | Registered in authorization | `source_rejected` |

### 5.2 Validation Result

Each event receives a `validation_status` in its `enrichment` envelope:

- `accepted` — all rules passed, proceed to enrichment
- `quarantined` — one or more rules failed, routed to DLQ
- `duplicate` — content-identical event already processed within dedup window

### 5.3 Quality Flags

Non-blocking quality observations attached as `quality_flags` array:

- `near_range_boundary` — value within 10% of configured range limit
- `clock_skew_detected` — `occurred_at` differs from `observed_at` by >60 s
- `low_confidence_source` — source system not in high-confidence tier

---

## 6. Enrichment Service

### 6.1 Enrichment Flow

```text
Normalized + Validated Event
        │
        ▼
┌───────────────────┐     ┌──────────────────┐
│  Redis Cache       │◄───│  CMDB Sync Job    │
│  (TTL: 300s)       │    │  (Periodic async) │
└────────┬──────────┘     └──────────────────┘
         │ cache hit?
    ┌────┴────┐
    │ yes     │ no → lookup via REST API
    ▼         ▼
┌────────────────────────┐
│  Enrich envelope with: │
│  - CI identity          │
│  - Asset identity       │
│  - Location (site/rack) │
│  - Criticality tier     │
│  - SLA classification   │
│  - Maintenance window   │
│  - Owner/team           │
│  - Business service     │
└────────────────────────┘
```

### 6.2 Enrichment Fields

| Field | Source | Description |
|---|---|---|
| `ci_identity` | CMDB | Configuration Item primary identifier |
| `asset_identity` | Asset Repository | `<manufacturer>:<serial>` |
| `site_id` | CMDB/Asset | Logical site identifier |
| `rack_id` | CMDB/Asset | Rack/location identifier |
| `criticality` | CMDB | P1/P2/P3 business criticality |
| `sla_class` | CMDB | SLA tier for response targets |
| `owner_team` | CMDB | Responsible operations team |
| `business_service` | CMDB | Parent business service |

---

## 7. Data Lineage Tracking

Every event carries an ordered `lineage` array recording each processing step:

```json
{
  "enrichment": {
    "lineage": [
      {"step": "connector-ingest", "at": "2026-01-01T00:00:00Z", "result": "ok"},
      {"step": "normalize", "at": "2026-01-01T00:00:01Z", "result": "ok"},
      {"step": "validate", "at": "2026-01-01T00:00:01Z", "result": "accepted"},
      {"step": "enrich", "at": "2026-01-01T00:00:02Z", "result": "ok"},
      {"step": "persist-sot", "at": "2026-01-01T00:00:02Z", "result": "ok"}
    ]
  }
}
```

### 7.1 Lineage Stages

| Stage | Description | Recorded Fields |
|---|---|---|
| `connector-ingest` | Raw data received from source | Timestamp, source system |
| `normalize` | Field mapping and type coercion | Timestamp, mapping version |
| `validate` | Rule chain evaluation | Timestamp, pass/fail per rule |
| `enrich` | CMDB/asset context attached | Timestamp, enrichment source |
| `persist-*` | Written to target store | Timestamp, target identifier |

### 7.2 Persistent Lineage Table

Lineage is also persisted to a relational table for audit and debugging:

```sql
-- Generic schema, not connected to any live database
CREATE TABLE event_lineage (
    event_id        UUID PRIMARY KEY,
    source_system   TEXT NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL,
    validated_at    TIMESTAMPTZ,
    validation_status TEXT,
    enriched_at     TIMESTAMPTZ,
    persisted_at    TIMESTAMPTZ,
    dlq_reason      TEXT,
    processing_ms   INTEGER
);
```

Partitioned by month for retention management.

---

## 8. Data Classification Matrix

All data flowing through the pipeline is classified according to
`DATA-HANDLING.md` boundaries:

| Classification | Description | Pipeline Example | Allowed in Git? |
|---|---|---|---|
| **Public** | Generic code, schema, synthetic fixture | Adapter code, JSON Schema, test events | ✅ |
| **Internal** | Non-sensitive planning, unsigned evidence | Capacity planning drafts | ❌ (controlled workspace) |
| **Confidential** | Business context, authorization metadata | Source authorization register | ❌ (private system) |
| **Restricted** | Credential, endpoint, topology, raw data | Vault tokens, BMC IPs, SNMP communities | ❌ (never) |

---

## 9. Observability

### 9.1 Connector Metrics (per ADR-0023)

| Metric | Type | Labels |
|---|---|---|
| `connector_poll_duration_seconds` | Histogram | connector, source |
| `connector_poll_total` | Counter | connector, source, status |
| `connector_poll_failures_total` | Counter | connector, source, error_type |
| `connector_circuit_state` | Gauge | connector, source |
| `connector_last_success_timestamp` | Gauge | connector, source |

### 9.2 Pipeline Metrics

| Metric | Type | Description |
|---|---|---|
| `pipeline_events_received_total` | Counter | Events entering normalization |
| `pipeline_events_validated_total` | Counter | Events passing validation (by status) |
| `pipeline_events_enriched_total` | Counter | Events successfully enriched |
| `pipeline_events_persisted_total` | Counter | Events written to target stores |
| `pipeline_dlq_total` | Counter | Events routed to DLQ (by reason) |
| `pipeline_processing_duration_seconds` | Histogram | End-to-end latency |

---

## 10. Alignment with Reference Design

This architecture addresses the following gaps identified in the
`dcim-wiki` Block 2 alignment analysis:

| Gap ID | Description | Coverage |
|---|---|---|
| G-2 | Formal validation processor | Addressed (§5 — 8-rule validation engine) |
| G-3 | Prometheus pipeline metrics | Addressed (§9 — metric definitions) |
| G-8 | Schema versioning docs | Addressed (§4.4 — schema strategy) |
| G-1 | SIEM/SOC consumer | Acknowledged (topic defined, consumer TBD) |
| G-6 | Impact scoring | Acknowledged (enrichment field defined, engine TBD) |
| G-9 | Circuit breaker pattern | Addressed (§3.3 — 3-state circuit breaker) |

Remaining gaps (G-4 ITSM connectors, G-5 ERP connectors, G-7 data quality
scorecard, G-10 DMS, G-11 cloud/VM flows) are deferred to subsequent PRs.

---

## 11. Known Limitations

1. **No live integration** — this document describes patterns only; all
   implementations in this repository use synthetic fixture-replay adapters.
2. **Single-broker dev** — the 3-node KRaft cluster described here is a
   reference target; Development uses a single-broker setup per ADR-0003.
3. **Validation processor** — rule engine described here is the design target;
   implementation may be incremental across multiple PRs.
4. **Enrichment** — CMDB/asset lookup interfaces are defined but the concrete
   CMDB implementation follows ADR-0007.
