# Multi-Source Data Ingestion Pipeline — Reference Architecture Pattern

Author: Imam Syauqi Achmad
Date: 2026-08-10
Status: Proposed
Source of truth:
  - Implementation: `DCIM_SRV_DATA_COLLECTION` (private, actual running code)
  - Architecture reference: `dcim-wiki` Block 2 Data Ingestion & Integration
  - Repo conventions only: `dcim-core-platform` ADR-0004, ADR-0023, ADR-0024

---

## 1. Purpose

This document describes the **generic architecture pattern** for a multi-source
data ingestion pipeline used to collect telemetry, health, and inventory data
from heterogeneous DCIM infrastructure sources.

Claims in this document are grounded in actual running implementation unless
explicitly labeled *(design target — not yet implemented)*. Where the running
implementation differs from the `dcim-wiki` reference design, both are noted.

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
│  │         Null/empty value filtering (current implementation)     │   │
│  └──────────────────────────┬─────────────────────────────────────┘   │
│                             │                                          │
│  ┌──────────────────────────┴─────────────────────────────────────┐   │
│  │           Validation Processor (design target — §5)             │   │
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

Each source class has a dedicated connector (Python poller) orchestrated by
NiFi (ExecuteProcess). All telemetry connectors are **read-only** — write,
control, power, reset, firmware, and configuration methods are unavailable.

### 3.1 Connector Classes (Telemetry)

| Source Class | Transport | Poller | Timeout | Poll Schedule |
|---|---|---|---|---|
| Server BMC | Redfish HTTPS | `redfish_poller.py` | 8 s | NiFi-scheduled |
| Server BMC (telemetry) | Redfish HTTPS | `redfish_telemetry_poller.py` | 2 s | NiFi-scheduled |
| Network Equipment | SNMPv3 UDP | `mikrotik_poller.py` | NiFi-controlled | NiFi-scheduled |
| Power (UPS/PDU) | SNMPv3 UDP | `snmp_ups_poller.py` | NiFi-controlled | NiFi-scheduled |
| Storage (NAS) | REST API HTTPS | `nas_poller.py` | NiFi-controlled | NiFi-scheduled |
| Surveillance (NVR/Camera) | ISAPI/ONVIF HTTPS | `hikvision_poller_daemon.py` | Implicit | 120 s (self-scheduled daemon) |
| Surveillance (Camera) | ISAPI HTTPS | `cctv_poller.py` | 4 s | NiFi-scheduled |
| Server (IPMI) | IPMI subprocess | `ipmi_poller.py` | 15 s | NiFi-scheduled |

Note: Inventory sync pollers (separate component, not telemetry connectors)
use `ThreadPoolExecutor` with bounded concurrency (6–30 workers).

### 3.2 Polling Controls — Current vs Target

| Control | Current Implementation | Design Target (dcim-wiki §9.5 / ADR-0023) |
|---|---|---|
| Poll interval | NiFi-scheduled (per poller), Hikvision 120 s self-scheduled | 30–300 s per source class |
| Timeouts | Per-poller: 2–15 s (see §3.1) | 3–10 s per source class |
| Concurrency limiting | **Not implemented** on telemetry connectors | Max 1–4 per source |
| Rate ceiling | **Not implemented** | Registered per authorization entry |
| Kill switch | Process stop via NiFi/systemd | 3-tier (config flag, stop file, SIGTERM) *(design target — not yet implemented)* |

### 3.3 Circuit Breaker (Actual Implementation)

The pipeline uses a 3-state circuit breaker (`CircuitBreaker` class) applied to
downstream service calls (iTop, Redis, Elasticsearch), **not** to source
connector polling.

```text
                    ┌─────────┐
         success    │         │  failure_count
      ┌────────────►│ CLOSED  ├──────────────┐
      │             │         │              │
      │             └─────────┘              ▼
      │                               ┌───────────┐
      │                               │           │
      │            recovery_timeout    │   OPEN    │
      │         ┌─────────────────────►│           │
      │         │                      └─────┬─────┘
      │         │                            │
      │   ┌─────┴──────┐      60s timer      │
      │   │            │◄────────────────────┘
      └───┤ HALF-OPEN  │
          │            │
          └────────────┘
```

**Actual parameters:**

| Parameter | Value | Notes |
|---|---|---|
| `failure_threshold` | 5 | Consecutive failures to trip OPEN |
| `recovery_timeout` | 60.0 s | Fixed, not variable by source class |
| `success_threshold` | 2 | Consecutive successes in HALF_OPEN to close |
| Error-rate / sliding window | **Not implemented** | Only consecutive count |
| HTTP 429 / resourceUnavailable detection | **Not implemented** | All errors treated equal |
| Alerting | Telegram on state change | OPEN → alert, CLOSED → recovery |

---

## 4. Message Broker Architecture

### 4.1 Cluster Configuration (Actual)

| Parameter | Actual Running | Notes |
|---|---|---|
| Cluster mode | KRaft (no ZooKeeper) | `PROCESS_ROLES: broker,controller` |
| Image | `apache/kafka:4.1.2` | |
| Broker count | **3** (`kafka1`, `kafka2`, `kafka3`) | Running, not just reference |
| Replication factor | 3 | `KAFKA_DEFAULT_REPLICATION_FACTOR: 3` |
| Min in-sync replicas | **Not explicitly set** (Kafka default = 1) | |
| Listeners | PLAINTEXT + SSL + CONTROLLER + INTERNAL | 4 listener types |
| Authentication | **SSL/TLS** (JKS keystore/truststore) | No SASL configured |
| Controller quorum | 3-voter | |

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
| Broker internal | **Avro** | Confluent Schema Registry (7.6.0) |
| Canonical envelope | JSON Schema `event-envelope.schema.json` | Repository |

The normalizer serializes normalized events using Avro via the Schema Registry
(`NormalizedEvent` schema, 18 fields). Enriched events use a separate
`EnrichedEvent` schema (26 fields).

Schema versioning follows semver. Breaking changes require:
1. New schema version
2. Dual-consumer support during migration window
3. ADR documenting migration path

---

## 5. Validation Processor

> **Status: design target — not yet implemented in production normalizer.**
> Current normalizer performs only null/empty value filtering. The 8-rule
> validation engine below is the target design per `dcim-wiki` Block 2 §5,
> to be implemented incrementally.

### 5.1 Validation Rules (Design Target)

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

### 5.2 Current Implementation (Normalizer)

The production normalizer currently performs:
- Null/empty/NaN value filtering on primary metric
- Field resolution via `metric_mapping.json`
- Device type resolution (topic-based and measurement-based)
- Serial number extraction with multi-source fallback
- Avro serialization via Schema Registry

### 5.3 Validation Result

Each event receives a `validation_status` in its `enrichment` envelope:

- `accepted` — all rules passed, proceed to enrichment
- `quarantined` — one or more rules failed, routed to DLQ
- `duplicate` — content-identical event already processed within dedup window

### 5.4 Quality Flags *(design target — not yet implemented)*

Non-blocking quality observations attached as `quality_flags` array:

- `near_range_boundary` — value within 10% of configured range limit
- `clock_skew_detected` — `occurred_at` differs from `observed_at` by >60 s
- `low_confidence_source` — source system not in high-confidence tier

---

## 6. Enrichment Service

### 6.1 Enrichment Flow (Actual)

The enrichment service is a FastAPI application with Redis cache. CMDB metadata
is populated by `itop_to_cache_sync.py` (iTop → Redis periodic sync), not by
direct database queries.

```text
Normalized Event
        │
        ▼
┌───────────────────┐     ┌──────────────────────────┐
│  Redis Cache       │◄───│  iTop → Redis Sync Job    │
│  (key: asset:sn:*) │    │  (itop_to_cache_sync.py)  │
└────────┬──────────┘     └──────────────────────────┘
         │ cache hit?
    ┌────┴────┐
    │ yes     │ no → return NOT_IN_CMDB
    ▼         ▼
┌────────────────────────┐
│  Enrichment Response:  │
│  14 fields (see §6.2)  │
└────────────────────────┘
```

### 6.2 Enrichment Fields (Actual — 14 fields)

| Field | Source | Description |
|---|---|---|
| `sn` | iTop CI | Serial number |
| `name` | iTop CI | Hostname |
| `location` | iTop CI (`location_name`) | Site/building location |
| `rack` | iTop CI (`rack_name`) | Rack identifier |
| `brand` | iTop CI (`brand_name`) | Manufacturer/brand |
| `model` | iTop CI (`model_name`) | Model designation |
| `status` | iTop CI | Operational status |
| `managementip` | iTop CI | Management interface (not exposed in public docs) |
| `ci_class` | iTop CI | Configuration Item class (Server, NetworkDevice, etc.) |
| `criticality` | iTop CI (`business_criticity`) | Business criticality level |
| `org` | iTop CI (`org_id_friendlyname`) | Owning organization |
| `ci_id` | iTop CI key → UUID | CI primary identifier (iTop integer → UUID) |
| `asset_id` | Ralph Asset Repository | Asset UUID from Ralph (lookup by SN/hostname) |
| `synced_at` | Sync timestamp | Last cache refresh time |

### 6.3 Enrichment Status

The enrichment API returns one of:
- `FULL` — all required fields present (location + rack + identity for non-peripheral)
- `PARTIAL` — some fields missing
- `NOT_IN_CMDB` — cache miss, serial number not found in iTop
- `NO_IDENTIFIER` — device has no usable serial number

---

## 7. Data Lineage Tracking

### 7.1 Lineage Stages (Actual — 4 stages)

| Stage | Method | Columns Updated |
|---|---|---|
| `ingested` | `create_lineage()` | `lineage_id`, `event_id`, `source_system`, `ingested_at` |
| `validated` | `update_validation()` | `validation_status`, `validated_at`, `validation_error`, `processing_ms_total` |
| `enriched` | `update_enrichment()` | `enrichment_status`, `enriched_at`, `enrichment_error`, `processing_ms_total` |
| `routed` | `update_routing()` | `routing_status`, `routed_at`, `target_store`, `target_id`, `processing_ms_total` |

Lineage writes are batched (up to 500 per flush) via a background worker thread
with a dedicated queue.

### 7.2 Persistent Lineage Table (Actual Schema)

```sql
-- Generic representation of actual schema (no live DB connection)
CREATE TABLE event_lineage (
    lineage_id          UUID PRIMARY KEY,
    event_id            TEXT NOT NULL,
    source_system       VARCHAR(100),

    -- Ingestion
    ingested_at         TIMESTAMPTZ,

    -- Validation
    validation_status   VARCHAR(20),
    validated_at        TIMESTAMPTZ,
    validation_error    TEXT,

    -- Enrichment
    enrichment_status   VARCHAR(20),
    enriched_at         TIMESTAMPTZ,
    enrichment_error    TEXT,

    -- Routing
    routing_status      VARCHAR(20),
    routed_at           TIMESTAMPTZ,
    target_store        VARCHAR(50),
    target_id           VARCHAR(100),

    -- Metrics
    processing_ms_total INTEGER
);
```

Indexes on `event_id`, `source_system`, `ingested_at`, and composite
`(validation_status, enrichment_status, routing_status)`.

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

Observability infrastructure (Prometheus, Grafana) runs on a **separate
monitoring host**, not on the pipeline host. The pipeline host exports metrics
via standard exporters and a custom textfile collector.

### 9.1 Custom Pipeline Metrics (Actual)

| Metric | Type | Source | Export Method |
|---|---|---|---|
| `dcim_circuit_breaker_state` | Gauge | `circuit_breaker_monitor.py` | Textfile collector (`/tmp/dcim_circuit_breaker.prom`) |
| `dcim_circuit_breaker_last_change_timestamp` | Gauge | `circuit_breaker_monitor.py` | Textfile collector |

### 9.2 Infrastructure Exporters (Actual)

| Exporter | Port | Metrics Scope |
|---|---|---|
| Node Exporter | 9100 | Host OS metrics (CPU, memory, disk, network) |
| Kafka Exporter | 9308 | Broker, topic, consumer group lag |
| PostgreSQL Exporter | 9187 | Database connections, queries, replication |
| Elasticsearch Exporter | 9114 | Cluster health, index stats, JVM |
| Redis Exporter | 9121 | Memory, connections, commands |

### 9.3 Pipeline Metrics (Proposed — not yet implemented)

The following metrics are defined in `dcim-wiki` Block 2 §14 as targets:

| Metric | Type | Description |
|---|---|---|
| `dii_events_ingested_total` | Counter | Events entering normalization |
| `dii_events_validated_total` | Counter | Events passing validation (by status) |
| `dii_events_enriched_total` | Counter | Events successfully enriched |
| `dii_events_routed_total` | Counter | Events written to target stores |
| `dii_validation_latency_seconds` | Histogram | Validation processing latency |
| `dii_enrichment_latency_seconds` | Histogram | Enrichment lookup latency |
| `dii_dlq_messages_total` | Gauge | Unprocessed DLQ messages |

---

## 10. Alignment with Reference Design

| Gap ID | Description | Coverage in This Document |
|---|---|---|
| G-2 | Formal validation processor | Design target documented (§5); current implementation is null-check only |
| G-3 | Prometheus pipeline metrics | Actual metrics documented (§9.1–9.2); target metrics proposed (§9.3) |
| G-8 | Schema versioning docs | Documented (§4.4 — Avro + Schema Registry) |
| G-1 | SIEM/SOC consumer | Acknowledged (topic position defined, consumer TBD) |
| G-6 | Impact scoring | Not yet implemented or designed |
| G-9 | Circuit breaker pattern | Actual implementation documented (§3.3 — consecutive-failure only) |

Remaining gaps (G-4 ITSM connectors, G-5 ERP connectors, G-7 data quality
scorecard, G-10 DMS, G-11 cloud/VM flows) are deferred to subsequent PRs.

---

## 11. Known Limitations

1. **No live integration** — this document describes patterns only; all
   implementations in this repository use synthetic fixture-replay adapters.
2. **Validation processor** — the 8-rule engine in §5 is a design target from
   `dcim-wiki` Block 2; the current production normalizer only performs
   null/empty value filtering.
3. **Circuit breaker** — applied to downstream service calls only, not to
   source connector polling; uses consecutive-failure count only (no sliding
   window or error-rate logic).
4. **Concurrency control** — telemetry connectors have no concurrency limiting;
   inventory sync pollers (separate component) use bounded ThreadPoolExecutor.
5. **Enrichment** — CMDB data sourced from iTop via Redis cache sync; Ralph
   provides asset_id lookup. No direct CMDB database queries.
6. **Observability** — only 2 custom pipeline metrics currently exported;
   `dii_*` metrics from `dcim-wiki` §14 are proposed targets.
