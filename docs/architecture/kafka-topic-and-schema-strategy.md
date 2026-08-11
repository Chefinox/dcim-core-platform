# Kafka Topic Naming and Schema Versioning Strategy

Author: Imam Syauqi Achmad
Date: 2026-08-11
Status: Proposed
Source of truth:
  - Implementation: `DCIM_SRV_DATA_COLLECTION` (private, actual running code)
  - Architecture reference: `dcim-wiki` Block 2 Data Ingestion & Integration

---

## 1. Purpose

This document outlines the design strategy for Kafka topic naming and schema evolution within the DCIM data ingestion pipeline. It translates the practices from the actual private implementation into a generic reference model suitable for the core platform.

This strategy ensures that events from diverse infrastructure sources (servers, networks, power, storage, surveillance) can be cleanly routed, validated, and enriched while maintaining strict schema compatibility.

---

## 2. Topic Naming Convention

Unlike a monolithic `dcim.events.raw` topic, the pipeline uses a granular, hierarchical topic structure. This enables granular ACLs, source-specific retention policies, and isolated consumer failures.

### 2.1 Pattern Definition

**Format:** `<namespace>.<stage>.<domain>.[<sub-domain>]`

- `namespace`: Fixed as `dcim`.
- `stage`: Processing stage (`raw`, `normalized`, `enriched`, `dlq`, `analytics`).
- `domain`: High-level equipment or process category (e.g., `hardware`, `network`, `power`).
- `sub-domain`: Specific equipment type (optional, e.g., `server`, `ups`).

### 2.2 Standard Topic Topology

| Topic Pattern | Description | Retention Strategy |
|---|---|---|
| `dcim.raw.hardware.server` | Raw telemetry from server BMCs (Redfish/IPMI). | 3 days (raw payloads are large) |
| `dcim.raw.network.switch` | Raw metrics/traps from network devices (SNMP). | 3 days |
| `dcim.raw.power.ups` | Raw power metrics from UPS/PDU (SNMP). | 3 days |
| `dcim.raw.storage.nas` | Raw volume/disk metrics from NAS (REST/SNMP). | 3 days |
| `dcim.raw.cctv` | Raw surveillance telemetry (ONVIF/ISAPI). | 3 days |
| `dcim.normalized.events` | Unified stream of parsed, typed metrics ready for validation. | 7 days |
| `dcim.enriched.events` | Fully validated events with CMDB/Asset context attached. | 30 days (source of truth for downstream) |
| `dcim.dlq.parse-failure` | Dead-letter queue for unparseable or unknown format payloads. | 30 days (for debugging and replay) |
| `dcim.dlq.enrichment-failure` | Dead-letter queue for events failing CMDB lookup. | 30 days |
| `dcim.dlq.delivery-failure` | Dead-letter queue for target store write failures. | 30 days |

---

## 3. Schema Strategy

The pipeline bridges external API contracts (JSON Schema) with internal messaging efficiency (Avro).

### 3.1 Serialization Formats

| Layer | Format | Purpose | Registry |
|---|---|---|---|
| Edge / External API | **JSON Schema** | Human-readable, strict contract for external producers (`event-envelope.schema.json`). | Code repository |
| Internal Broker | **Avro** | Binary, compact, fast serialization for high-throughput topics (`dcim.normalized.events`, `dcim.enriched.events`). | Schema Registry |
| Target Stores | **JSONB / Document** | Searchability and flexible indexing (PostgreSQL JSONB, Elasticsearch). | Native to target store |

### 3.2 Key Avro Schemas

The pipeline uses two core Avro schemas registered in the Confluent Schema Registry:

1. **`NormalizedEvent`**: Represents the parsed telemetry metric before business context is added. Core fields include `event_id`, `timestamp`, `source_topic`, `metric_name`, `metric_value`, and hardware identifiers (`hostname`, `serial_number`).
2. **`EnrichedEvent`**: Extends the normalized event by adding resolved CMDB metadata (e.g., `ci_id`, `asset_id`, `site_id`, `criticality`, `impact_score`).

### 3.3 Schema Evolution & Versioning

To ensure zero downtime and prevent consumer breakage, the Schema Registry enforces **BACKWARD_TRANSITIVE** compatibility.

**Evolution Rules:**
1. **Adding Fields:** New fields must be added with a default value (e.g., `null`).
2. **Removing Fields:** Only fields that previously had a default value can be removed (this is safe for consumers using the old schema).
3. **Modifying Types:** Prohibited unless it is a widening conversion supported by Avro (e.g., `int` to `long`), though avoiding type changes entirely is preferred.

**Breaking Changes (Requires ADR):**
If a breaking change is unavoidable (e.g., renaming a mandatory field):
1. A new schema subject/version is published.
2. A new Kafka topic (e.g., `dcim.normalized.events.v2`) is created.
3. The Normalizer implements a "dual-write" strategy (writing to both v1 and v2 topics) during the migration window.
4. Downstream consumers are gradually migrated to the v2 topic.

---

## 4. Alignment with Reference Design

This strategy addresses the following gaps identified in the `dcim-wiki` Block 2 alignment analysis:

- **Topic Architecture (G-11 partial):** Formalizes the per-source-type granular topic naming used in the actual implementation, differing from the single `dcim.events.raw` concept in the reference design.
- **Schema Versioning (G-8):** Documents the Avro + Schema Registry evolution strategy, providing concrete rules for field changes and major version migrations.
