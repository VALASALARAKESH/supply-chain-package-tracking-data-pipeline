# Supply Chain & Package Tracking Data Pipeline

![AWS](https://img.shields.io/badge/Cloud-AWS-232F3E) ![Architecture](https://img.shields.io/badge/Architecture-Event%20Driven-blue) ![Processing](https://img.shields.io/badge/Processing-Batch%20%26%20Streaming-teal) ![Status](https://img.shields.io/badge/Status-System%20Design-orange)

An AWS-based data engineering system design for a large-scale logistics network. The proposed pipeline ingests package scan events, reconstructs package state despite intermittent connectivity, predicts delivery windows, detects delays, and serves customer tracking and operational analytics independently.

> **Project status:** Architecture case study, not a deployed production system. Scale, latency and accuracy figures are requirements or sizing assumptions, not measured results. The scenario is inspired by a supplied logistics interview design exercise; it is not a claim about the internal architecture of Amazon, FedEx or Flipkart.

## Contents

- [Business problem](#business-problem)
- [Requirements](#requirements)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [End-to-end data flow](#end-to-end-data-flow)
- [Event contract and data model](#event-contract-and-data-model)
- [State management and late events](#state-management-and-late-events)
- [ETA prediction](#eta-prediction)
- [Delay detection and edge cases](#delay-detection-and-edge-cases)
- [Capacity planning](#capacity-planning)
- [Reliability and recovery](#reliability-and-recovery)
- [Analytics and observability](#analytics-and-observability)
- [Security and governance](#security-and-governance)
- [Trade-offs](#trade-offs)
- [Implementation roadmap](#implementation-roadmap)
- [References](#references)

## Business problem

A logistics company delivers more than 10 million packages per day. Each package travels through 5–15 scan points, from warehouse picking to truck loading, hub arrivals and final delivery. Customers need recent tracking information and credible estimated delivery times (ETAs), while operations teams need to identify congestion, delayed shipments and carrier performance.

Truck scanners can lose connectivity for hours, causing duplicate, delayed and out-of-order events. Directly overwriting a package's state with whichever scan arrives last can incorrectly move a delivered shipment back into transit. The architecture separates ingestion, state reconstruction, customer serving and analytics so that each workload scales independently.

## Requirements

| Requirement | Design target / assumption |
|---|---|
| Package volume | 10M+ packages/day |
| Event volume | 100M+ scan events/day (baseline: 10 scans/package) |
| Tracking freshness | Within 2 minutes of durable cloud ingestion for normal accepted events; connected devices also target scan-to-visible within 2 minutes |
| ETA | Recompute after each distinct relevant scan; target 85% coverage within a 4-hour predicted window (unvalidated assumption from exercise) |
| Read concurrency | 5M+ simultaneous customer sessions; request frequency must be specified separately |
| Offline connectivity | Durable local buffering; exercise assumes 95% of events arrive within 6 hours |
| Delay detection | Target within 30 minutes of a configured threshold breach |
| Streaming retention | 7 days, with longer-term replay from S3 |
| Archive retention | Proposed 7 years for eligible records, subject to policy and applicable law |

The two-minute target cannot include an arbitrary offline period: the backend cannot expose a scan that has not reached it. Track device upload lag separately and display last known location and freshness to customers.

## Architecture

### Reference architecture

![Supplied supply chain and package tracking architecture](assets/architecture.png)

*Reference image supplied with the design exercise. The diagram below clarifies the proposed data flow, including the durable state store, independent archive consumer and cache update path. Verify permission before republishing the supplied image in a public repository; the Mermaid diagram is an alternative.*

### Refined logical data flow

```mermaid
flowchart LR
    S[Warehouse / truck / hub / delivery scanners] --> E[Edge agent: durable local queue]
    E --> I[Authenticated ingestion API]
    I --> K[Kinesis: scan-events]
    K --> F[Flink: validate, deduplicate, reconstruct state]
    K --> A[S3: immutable raw events]
    F --> D[(DynamoDB: current state, history, outbox)]
    F --> X[Exception stream]
    D --> O[Outbox publisher / change consumer]
    O --> C[Kinesis: state-changes]
    C --> T[Flink: ETA calculator]
    T --> U[Kinesis: eta-updates]
    U --> W[Version-checked ETA writer]
    W --> D
    C --> L[Flink: delay detector]
    U --> L
    L --> N[Kinesis: delay-alerts]
    N --> V[Notification service]
    V --> M[Mobile / email / SMS]
    O --> R[(ElastiCache Redis)]
    P[Mobile app / web portal] --> Q[Tracking API]
    Q --> R
    Q -->|Cache miss| D
    F --> G[Flink: analytics aggregator]
    G --> H[Operational metrics / Grafana]
    G --> B[S3: curated metrics]
    A --> J[EMR Spark: batch transforms]
    J --> B
    B --> Z[(Redshift: analytics warehouse)]
    Z --> Y[BI reports]
    O --> OS[(OpenSearch: operations search)]
    Z -. historical features .-> T
    AF[Airflow: batch jobs / training / quality] -. orchestrates .-> J
    AF -. registers model .-> ML[MLflow: model registry]
    ML -. approved model .-> T
```

Solid arrows represent data flow or API access; dashed arrows represent orchestration, model distribution or historical feature dependencies. Historical features are materialized in an online lookup store before inference; the ETA job does not query Redshift for each scan. Order creation events should also enter the ingestion stream. Outbox publication distinguishes scan/state changes from ETA-only updates, preventing a feedback loop into the ETA calculator.

## Technology stack

| Layer | Proposed technology | Purpose |
|---|---|---|
| Generation | Barcode/QR scanners, order system | Capture physical scans and order creation |
| Edge | Local durable queue (e.g., SQLite) | Buffer during connectivity outages |
| Ingestion | API Gateway + ingestion service | Authenticate, validate schema, acknowledge durable ingestion |
| Streaming | Amazon Kinesis Data Streams | Partitioned event transport and replay |
| Stateful processing | Apache Flink / AWS Managed Service for Apache Flink | Deduplication, event-time processing, state transitions, timers |
| Operational storage | Amazon DynamoDB | Authoritative customer-facing state and scan history |
| Cache | Amazon ElastiCache for Redis OSS | Fast tracking lookups |
| Archive | Amazon S3 | Raw events, curated Parquet and historical replay |
| Batch processing | Apache Spark on Amazon EMR | Reconciliation, historical aggregations and feature preparation |
| Warehouse | Amazon Redshift | Network, hub and carrier analytics |
| Search | Amazon OpenSearch Service | Optional operational search and indexed exceptions |
| ETA models | MLflow + Flink inference | Model versioning and approved model inference |
| Orchestration | Apache Airflow | Batch processing, model retraining and data quality |
| Monitoring | Amazon CloudWatch + Grafana | Lag, health, freshness and operational metrics |
| Notifications | Notification service + SNS/SES or provider | Deduplicated customer alerts |
| Serving | REST tracking API, web/mobile clients | Customer-facing tracking |

Redshift is selected as the warehouse to match the supplied AWS diagram. Snowflake, mentioned in the supplied written solution, is an alternative rather than a second required warehouse. Kafka is another alternative to Kinesis when portability or existing infrastructure matters.

## End-to-end data flow

1. **Generate:** A worker scans a barcode. The device creates a unique event ID, package ID, scan type, location, device ID and original scan time.
2. **Buffer and ingest:** The edge agent commits events locally before upload. It retries transient failures with exponential backoff and jitter, removing only individually acknowledged events after Kinesis accepts them. Invalid records are retained for investigation; authentication failures are rejected.
3. **Stream:** The API publishes to `scan-events`, using `package_id` as the partition key. Independent consumers process and archive records.
4. **Transform:** Flink validates transitions, deduplicates event IDs and reconstructs package state using event time. Missing or contradictory evidence is routed to an exception workflow.
5. **Persist:** Conditional, versioned DynamoDB writes prevent stale updates. An outbox/change consumer publishes state changes and refreshes the cache reliably.
6. **Predict:** The ETA calculator consumes distinct scan/state updates, enriches them with route and transit-time features, and emits a versioned delivery window.
7. **Detect:** A delay job evaluates expected milestones using scan activity and ETA updates; notifications are sent only for eligible, new alerts.
8. **Serve:** The tracking API checks Redis first and falls back to DynamoDB. Scan history is retrieved via a paginated endpoint.
9. **Analyze:** Raw events land in S3; Flink produces live operational aggregates and Spark produces reconciled daily metrics and model features for Redshift.

## Event contract and data model

Example fictional scan event ([JSON file](examples/scan-event.json)):

```json
{
  "schema_version": 1,
  "event_id": "evt-9d3a-001",
  "package_id": "PKG-100245",
  "scan_type": "HUB_ARRIVAL",
  "location_id": "HYD-HUB-02",
  "device_id": "SCN-048",
  "device_sequence": 128,
  "event_time": "2026-12-10T08:30:00Z",
  "ingested_at": "2026-12-10T09:05:00Z",
  "carrier_id": "CARRIER-01"
}
```

`event_time` is when the physical scan occurred; `ingested_at` is assigned by the ingestion service. All timestamps use UTC. A device sequence assists gap detection and troubleshooting; it does not establish global order across devices. Validate timestamps and quarantine suspicious clock skew. Schema versions allow compatible evolution.

### Stream contracts

| Stream | Key | Data |
|---|---|---|
| `scan-events` | `package_id` | Original scan and order events |
| `state-changes` | `package_id` | Accepted scan/milestone changes with state version |
| `eta-updates` | `package_id` | Predicted window, input version, model version |
| `delay-alerts` | `package_id` | Alert ID, threshold, reason and status |
| `scan-exceptions` | `package_id` or event ID | Invalid or unresolved events |

### Storage model

| Store / entity | Key or grain | Selected fields |
|---|---|---|
| DynamoDB package state | PK: package_id | state, last_scan_time, location_id, state_version, ETA window, ETA input version, exception status |
| DynamoDB scan history | PK: package_id; SK: event_time#event_id | scan_type, device_id, location_id, ingest_time, validation result |
| DynamoDB outbox / idempotency | Unique change/event ID | payload, processing status, expiry policy |
| Redis tracking view | tracking:package_id | compact current state, version, ETA, freshness |
| S3 raw | ingestion_date/hour partitions | original append-only events including retries; curated data deduplicated |
| S3 curated | event_date / hour partitions | canonical scan facts and reconciled aggregates in Parquet |
| Redshift fact_scan | One canonical scan event | event_id, package_id, location_key, carrier_key, event_time |
| Redshift fact_delivery | One package delivery lifecycle | promised_at, delivered_at, transit_seconds, delay_flag |
| Redshift dimensions | location, carrier, date, route | descriptive attributes |

Avoid growing an unlimited scan-history array inside a DynamoDB item. Store history separately and paginate it; DynamoDB items have a 400 KB limit. Raw archives must preserve evidence while curated data has an explicit deduplication policy.

## State management and late events

```mermaid
stateDiagram-v2
    [*] --> ORDERED
    ORDERED --> PICKED
    PICKED --> SHIPPED
    SHIPPED --> IN_TRANSIT
    IN_TRANSIT --> IN_TRANSIT: hub scans
    IN_TRANSIT --> OUT_FOR_DELIVERY
    OUT_FOR_DELIVERY --> DELIVERED
    DELIVERED --> [*]
```

This is the simplified forward lifecycle. Production workflows should explicitly model returns, failed delivery attempts and corrections. `DELAYED`, `LOST_SUSPECTED`, and `DELIVERY_DISPUTED` are separate exception flags, not irreversible physical milestones.

### Example: truck reconnects late

Assume the last confirmed milestone is PICKED.

| Physical event time (UTC) | Scan | Cloud arrival (UTC) |
|---|---|---|
| 09:00 | SHIPPED | 10:15 |
| 09:30 | IN_TRANSIT | 09:31 |
| 10:00 | IN_TRANSIT (hub arrival) | 10:01 |

The in-transit evidence arrives first. Publish a provisional last-observed milestone with a missing-predecessor indicator, or hold only the confirmed milestone while displaying the scan evidence. When SHIPPED arrives, replay the affected history in event-time order, reconcile the gap and publish a higher revision without regressing the customer-facing progress merely because an older scan arrived later.

- Key Flink state by `package_id`; retain a bounded recent history and persist full history separately.
- Configure a watermark strategy (e.g., two-hour out-of-orderness for analytical finalization) with idle-source handling. Watermarks represent event-time progress, not guarantees of completeness.
- Do not delay all customer updates by two hours. Use immediate provisional results and reconcile late records; route records outside retained state to a durable repair workflow.
- Deduplicate retries using `event_id`. A same-location/type scan within five minutes is only a potential business duplicate, not automatically discarded.
- Kinesis partitioning helps group package events, but does not restore real-world scan order. Multi-producer uploads, retries and batch submission can reorder records.
- Conditional versions on the state store and downstream consumers protect against stale writes. Replay uses a controlled repair path and suppresses old notification side effects.

## ETA prediction

The ETA service estimates a delivery **window**, not an exact delivery promise. It recalculates after each distinct relevant scan, including new hub observations even if the high-level milestone is unchanged.

Inputs: latest valid location, remaining route segments, service level, historical segment transit times, day of week, current hub congestion, delivery operating hours and optional external weather signals.

Start with a baseline using historical segment durations and service constraints. Then evaluate a quantile regression or other probabilistic model using chronological train/validation splits to avoid future-data leakage. Historical features come from curated S3/Redshift data; current congestion comes from materialized streaming features. MLflow tracks model versions and evaluation metadata.

Example hypothetical result: `2026-12-12T10:00:00Z` to `2026-12-12T14:00:00Z`. Publish the interval with its model version, generation time and input state version. Reject stale predictions and rerun inference if a newer scan is accepted. Wider intervals may be preferable when uncertainty is high. Track the fraction of delivered packages inside predicted windows, interval width, median absolute error and calibration by route/service class. The 85% coverage target for a four-hour interval requires empirical validation and is not guaranteed.

## Delay detection and edge cases

| Situation | Proposed handling |
|---|---|
| Missed expected milestone | Compare with route-specific deadlines using processing-time timers; notify operations and eligible customers; recompute ETA |
| No scan for 72 hours | Flag for investigation; check expected milestone, device connectivity, customs and route before confirming loss |
| No scan 24 hours after delay escalation | Escalate to operations/customer service according to policy |
| Duplicate retry | Same event ID produces no additional state transition or notification |
| 5,000 scans in 10 minutes | Buffer, batch, use per-record acknowledgments, throttle retry traffic and preserve live ingestion priority |
| Impossible route / wrong barcode | Quarantine and investigate; keep raw evidence |
| Delivered but not received | Maintain DELIVERED evidence and separate dispute status; restrict proof-of-delivery access and route to human investigation |
| ETA service unavailable | Use a labeled service-level estimate or last valid ETA; show freshness |

Notifications use a stable idempotency key (package, alert type, deadline/version) and a durable delivery ledger. Providers may still deliver duplicates during ambiguous failures; design for retries and reconciliation rather than promising exactly-once SMS delivery.

## Capacity planning

All numbers below are illustrative, not benchmarks.

| Metric | Calculation | Estimate |
|---|---|---:|
| Average ingress | 100,000,000 / 86,400 | 1,157 events/s |
| Peak ingress (10× assumed) | average × 10 | 11,574 events/s |
| Raw event volume (1 KB/event) | 100M × 1,000 bytes | 100 GB/day |
| Raw annual volume | 100 GB × 365 | 36.5 TB/year |
| Raw seven-year volume | 36.5 TB × 7 | 255.5 TB |
| One truck burst | 5,000 / 600 seconds | 8.3 events/s |
| Customer read load (one poll/30 s) | 5,000,000 / 30 | 166,667 requests/s |
| Database read load (95% assumed cache hit) | read load × 5% | 8,333 reads/s |

### Kinesis sizing

At one event per record, a shard supports up to 1,000 records/s and approximately 1 MB/s sustained write capacity. At 1 KB per event, 12 shards are a theoretical minimum for the assumed peak. Operating at 70% target utilization implies roughly 17 shards under uniform distribution. **30 provisioned shards** are a reasonable initial design candidate, subject to skew, retry storms, consumer read bandwidth and load tests. They do not sustain 115,000 unaggregated records/s. Each derived stream needs separate sizing; consider enhanced fan-out for multiple heavy consumers and on-demand mode if traffic is unpredictable.

### Read path sizing

Five million simultaneous sessions are not five million requests per second. Poll frequency, history queries, item size and cache hit ratio determine the actual load. Under the assumptions above, 8,333 eventual-consistency reads/s for state items up to 4 KB require about 4,167 read capacity units (or 8,333 for strong reads), before history and other traffic. A cache failure can expose the database to the full request rate; use request coalescing, rate limits, fallback capacity and circuit breakers. Redis sizing must include active keys, serialized item sizes, memory overhead and replication, rather than an arbitrary cluster size.

### Latency budget (proposed p95)

| Stage | Budget |
|---|---:|
| Connected scan upload + durable acceptance | 20 s |
| Stream lag + processing | 30 s |
| State materialization + cache propagation | 30 s |
| Client refresh | 30 s |
| Headroom | 10 s |
| Total | 120 s |

Measure the complete end-to-end percentile directly; individual percentile budgets are planning targets, not a mathematical proof. Aim for tracking API p95 below 100 ms under the expected workload; validate by load testing. Use change-driven, version-checked cache updates and a short fallback TTL consistent with freshness targets, not a five-minute TTL alone.

## Reliability and recovery

| Failure | Recovery design |
|---|---|
| Device offline or restart | Persist local queue; retry after reconnect; monitor disk pressure and unacknowledged age |
| Ingestion throttled | Backoff with jitter, retry failed records only, scale stream capacity and maintain backpressure |
| Flink worker failure | Restart from durable checkpoints, replay retained source offsets, use idempotent sinks |
| DynamoDB throttling | Backoff, retain pending writes and alarm on backlog; serve labeled cached data when safe |
| Redis outage or stale value | Fall back to DynamoDB with limits; use version checks and repair cache |
| S3 archive writer failure | Monitor independent consumer lag, retry before retention expiry and reconcile event counts |
| Bug or very late data | Reprocess raw S3 events into isolated outputs, validate results, then publish corrected revisions |
| Regional outage | Define regional RPO/RTO, backups and recovery strategy according to business requirements; test failover |

Flink checkpoints restore consistent operator state and source positions when supported by the configured source. End-to-end correctness also depends on durable edge buffering, source retention, sink semantics and notification idempotency. No unconditional zero-data-loss or exactly-once claim is made. Recovery targets need failure-injection testing.

## Analytics and observability

| Consumer | Metric / output |
|---|---|
| Hub operations | Packages processed per hour (distinct packages by defined milestone), queueing/dwell time |
| Network operations | Segment transit-time percentiles, overdue packages, bottlenecks |
| Carrier management | On-time delivery rate, dispute/damage rates when supporting source data exists |
| Data science | Historical route features, delivery outcomes and ETA calibration |
| Platform team | Ingestion lag, event-time lag, duplicates, invalid transitions, checkpoint duration/failures, throttling, cache hit rate and notification errors |

Use Flink for low-latency provisional dashboards. Daily Spark reconciliation corrects late-data effects and writes canonical analytics tables to Redshift. Maintain explicit metric definitions: scan counts are not the same as unique package counts, and on-time delivery must use the promised deadline rather than a revised ETA. Monitor freshness and data completeness with alerts and compare raw/curated counts after accounting for duplicates and quarantined events.

## Security and governance

- Authenticate devices and delivery partners; use least-privilege IAM, private network access where feasible and encrypted transport/storage.
- Validate package access in customer APIs, rate-limit tracking lookups and avoid exposing recipient details through guessable identifiers.
- Store delivery photos and GPS evidence in a restricted evidence store, not general-purpose scan payloads or public tracking responses.
- Apply retention, deletion, data classification and audit rules. Seven-year retention is a scenario proposal, not a universal legal requirement.
- Manage schema evolution, lineage, data quality, infrastructure as code and CI/CD. Keep secrets out of Git.

## Trade-offs

| Choice | Benefit | Cost / risk |
|---|---|---|
| Kinesis vs direct database writes | Decoupling, independent consumers and replay | Stream limits, retention and operational cost |
| Flink vs simple functions | Stateful event-time processing and timers | Stateful jobs require tuning and operational expertise |
| Immediate provisional updates vs waiting | Customer freshness | Corrections and explicit uncertainty needed |
| DynamoDB + Redis vs one database | Read isolation and low-latency access | Cache consistency and duplicated storage |
| Batch + streaming | Timely insights and reconciled accuracy | Additional pipelines, metric consistency work |
| Narrow vs wide ETA windows | Useful estimates vs uncertainty coverage | Must calibrate and communicate confidence |

## Implementation roadmap

This repository currently contains architecture documentation and an illustrative event contract. It does **not** include deployed infrastructure, a working streaming application or performance test results.

- [ ] Build a synthetic scan generator with offline bursts, duplicates and late events.
- [ ] Implement durable ingestion with stable event IDs and validation.
- [ ] Implement keyed Flink state machine, deduplication and reconciliation tests.
- [ ] Implement DynamoDB conditional writes, cache invalidation and tracking API.
- [ ] Build historical ETA baseline and evaluate on synthetic or appropriately licensed data.
- [ ] Implement delay detection, notification idempotency and dispute workflow.
- [ ] Archive events to S3; build Spark reconciliation and Redshift analytical models.
- [ ] Add infrastructure as code, monitoring, security tests and CI.
- [ ] Measure throughput, p95/p99 latency, backlog recovery, cache hit ratio and ETA coverage with documented test conditions.

### Repository layout

```text
supply-chain-package-tracking-data-pipeline/
├── README.md
├── assets/
│   └── architecture.png
└── examples/
    └── scan-event.json
```

## References

- Supplied package tracking interview scenario, architecture image and written walkthrough (project inputs; independently reworked design and calculations).
- Joe Reis & Matt Housley, *Fundamentals of Data Engineering* (2022), chapters 2, 3, 7, 8 and 9: lifecycle, architecture, ingestion, transformation and serving.
- Martin Kleppmann, *Designing Data-Intensive Applications* (2017), chapters 1, 6, 8, 10 and 11: scalability, partitioning, unreliable networks, batch and streaming.
- Paul Crickard, *Data Engineering with Python* (2020), chapters 7, 9 and 13: idempotency, monitoring and streaming.
- [AWS Kinesis quotas and limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html)
- [AWS Kinesis PutRecords API](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecords.html)
- [Apache Flink: Timely Stream Processing](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/)
- [AWS DynamoDB constraints](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html)
- [AWS DynamoDB read and write operations](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html)

---

**Key design principle:** Separate event ingestion and state reconstruction from customer-facing reads. Preserve original events, derive versioned state and treat delayed or conflicting evidence as a normal operating condition rather than an exception to the architecture.
